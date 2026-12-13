/*
Copyright 2026. projectsveltos.io. All rights reserved.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

// Package fastdeployer provides an event-driven, O(1), zero-sleep implementation
// of libsveltos/lib/deployer.DeployerInterface.
//
// Compared to libsveltos/lib/deployer:
//   - Workers wake immediately via sync.Cond instead of sleeping 1s between jobs.
//   - dirty, inProgress, and queued lookups are O(1) map operations instead of O(N) slice scans.
//   - Fast features (Resources, Kustomize) are prioritized ahead of slow Helm jobs so
//     long-running Helm releases cannot head-of-line block fast deployments.
//   - An optional OnComplete callback notifies reconcilers immediately when a job
//     finishes, eliminating the 10-second polling delay.
package fastdeployer

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/go-logr/logr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	libsveltosv1beta1 "github.com/projectsveltos/libsveltos/api/v1beta1"
	"github.com/projectsveltos/libsveltos/lib/deployer"
	logs "github.com/projectsveltos/libsveltos/lib/logsettings"
)

// CompletionCallback is invoked after a worker finishes a request and stores its result
// (i.e., when the key is not dirty and re-queued).
type CompletionCallback func(
	clusterNamespace, clusterName, applicant, featureID string,
	clusterType libsveltosv1beta1.ClusterType,
	cleanup bool,
	err error,
)

type requestParams struct {
	key              string
	clusterNamespace string
	clusterName      string
	applicant        string
	featureID        string
	clusterType      libsveltosv1beta1.ClusterType
	cleanup          bool
	handler          deployer.RequestHandler
	metric           deployer.MetricHandler
	handlerOptions   deployer.Options
}

// FastDeployer implements deployer.DeployerInterface with O(1) queues,
// immediate condition-variable worker wakeup, priority fast-lane scheduling,
// and completion callbacks.
type FastDeployer struct {
	log    logr.Logger
	client client.Client

	mu   sync.Mutex
	cond *sync.Cond

	// O(1) state tracking
	dirty      map[string]struct{}
	inProgress map[string]struct{}
	queued     map[string]*requestParams
	results    map[string]error
	features   map[string]struct{}

	// Two FIFO queues: fastQueue for Resources/Kustomize, slowQueue for Helm.
	// Popped slots are zeroed to avoid retaining closures/options in backing arrays.
	fastQueue []*requestParams
	slowQueue []*requestParams

	onCompleteMu sync.RWMutex
	onComplete   CompletionCallback

	closed bool
}

// New creates and starts a FastDeployer with numWorkers worker goroutines.
func New(ctx context.Context, logger logr.Logger, c client.Client, numWorkers int) *FastDeployer {
	if numWorkers < 1 {
		numWorkers = 1
	}
	d := &FastDeployer{
		log:        logger,
		client:     c,
		dirty:      make(map[string]struct{}),
		inProgress: make(map[string]struct{}),
		queued:     make(map[string]*requestParams),
		results:    make(map[string]error),
		features:   make(map[string]struct{}),
	}
	d.cond = sync.NewCond(&d.mu)

	// Wake workers cleanly on context cancellation.
	go func() {
		<-ctx.Done()
		d.mu.Lock()
		d.closed = true
		d.cond.Broadcast()
		d.mu.Unlock()
	}()

	for i := 0; i < numWorkers; i++ {
		go d.workerLoop(ctx, i, logger.WithValues("worker", i))
	}

	return d
}

// SetOnComplete registers a callback fired whenever a request completes and
// its result becomes ready for GetResult().
func (d *FastDeployer) SetOnComplete(cb CompletionCallback) {
	d.onCompleteMu.Lock()
	d.onComplete = cb
	d.onCompleteMu.Unlock()
}

func (d *FastDeployer) fireOnComplete(req *requestParams, err error) {
	d.onCompleteMu.RLock()
	cb := d.onComplete
	d.onCompleteMu.RUnlock()
	if cb != nil {
		cb(req.clusterNamespace, req.clusterName, req.applicant, req.featureID, req.clusterType, req.cleanup, err)
	}
}

func (d *FastDeployer) RegisterFeatureID(featureID string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if _, ok := d.features[featureID]; ok {
		return fmt.Errorf("featureID %s is already registered", featureID)
	}
	d.features[featureID] = struct{}{}
	return nil
}

func isSlowFeature(featureID string) bool {
	return featureID == string(libsveltosv1beta1.FeatureHelm)
}

func (d *FastDeployer) enqueueLocked(req *requestParams) {
	d.queued[req.key] = req
	if isSlowFeature(req.featureID) {
		d.slowQueue = append(d.slowQueue, req)
	} else {
		d.fastQueue = append(d.fastQueue, req)
	}
	d.cond.Signal()
}

func (d *FastDeployer) popLocked() *requestParams {
	// Always prefer fastQueue so Helm jobs don't head-of-line block Resources/Kustomize.
	for len(d.fastQueue) > 0 {
		req := d.fastQueue[0]
		d.fastQueue[0] = nil
		d.fastQueue = d.fastQueue[1:]
		if len(d.fastQueue) == 0 {
			d.fastQueue = d.fastQueue[:0]
		}
		// Skip entries that were removed via CleanupEntries
		if cur, ok := d.queued[req.key]; ok && cur == req {
			delete(d.queued, req.key)
			return req
		}
	}
	for len(d.slowQueue) > 0 {
		req := d.slowQueue[0]
		d.slowQueue[0] = nil
		d.slowQueue = d.slowQueue[1:]
		if len(d.slowQueue) == 0 {
			d.slowQueue = d.slowQueue[:0]
		}
		if cur, ok := d.queued[req.key]; ok && cur == req {
			delete(d.queued, req.key)
			return req
		}
	}
	return nil
}

func (d *FastDeployer) Deploy(
	_ context.Context,
	clusterNamespace, clusterName, applicant, featureID string,
	clusterType libsveltosv1beta1.ClusterType,
	cleanup bool,
	f deployer.RequestHandler,
	m deployer.MetricHandler,
	o deployer.Options,
) error {
	key := deployer.GetKey(clusterNamespace, clusterName, applicant, featureID, clusterType, cleanup)

	d.mu.Lock()
	defer d.mu.Unlock()

	if _, ok := d.features[featureID]; !ok {
		return fmt.Errorf("featureID %s is not registered", featureID)
	}

	// If already queued, update handler/metric/options in-place in O(1).
	if existing, ok := d.queued[key]; ok {
		existing.handler = f
		existing.metric = m
		existing.handlerOptions = o
		return nil
	}

	// If already dirty (meaning it's currently inProgress and will be re-queued),
	// preserve the latest params in dirty via a pending update or drop duplicate.
	if _, ok := d.dirty[key]; ok {
		return nil
	}

	// Clear any previous result.
	delete(d.results, key)
	d.dirty[key] = struct{}{}

	// If currently in progress, leave in dirty so worker re-queues upon finish.
	if _, ok := d.inProgress[key]; ok {
		return nil
	}

	req := &requestParams{
		key:              key,
		clusterNamespace: clusterNamespace,
		clusterName:      clusterName,
		applicant:        applicant,
		featureID:        featureID,
		clusterType:      clusterType,
		cleanup:          cleanup,
		handler:          f,
		metric:           m,
		handlerOptions:   o,
	}
	d.enqueueLocked(req)
	return nil
}

func (d *FastDeployer) GetResult(
	_ context.Context,
	clusterNamespace, clusterName, applicant, featureID string,
	clusterType libsveltosv1beta1.ClusterType,
	cleanup bool,
) deployer.Result {
	key := deployer.GetKey(clusterNamespace, clusterName, applicant, featureID, clusterType, cleanup)

	d.mu.Lock()
	if err, ok := d.results[key]; ok {
		delete(d.results, key)
		d.mu.Unlock()
		if err != nil {
			return deployer.Result{ResultStatus: deployer.Failed, Err: err}
		}
		if cleanup {
			return deployer.Result{ResultStatus: deployer.Removed}
		}
		return deployer.Result{ResultStatus: deployer.Deployed}
	}

	if _, ok := d.inProgress[key]; ok {
		d.mu.Unlock()
		return deployer.Result{ResultStatus: deployer.InProgress}
	}
	if _, ok := d.queued[key]; ok {
		d.mu.Unlock()
		return deployer.Result{ResultStatus: deployer.InProgress}
	}
	d.mu.Unlock()

	return deployer.Result{ResultStatus: deployer.Unavailable}
}

func (d *FastDeployer) IsInProgress(
	clusterNamespace, clusterName, applicant, featureID string,
	clusterType libsveltosv1beta1.ClusterType,
	cleanup bool,
) bool {
	key := deployer.GetKey(clusterNamespace, clusterName, applicant, featureID, clusterType, cleanup)
	d.mu.Lock()
	_, ok := d.inProgress[key]
	d.mu.Unlock()
	return ok
}

func (d *FastDeployer) CleanupEntries(
	clusterNamespace, clusterName, applicant, featureID string,
	clusterType libsveltosv1beta1.ClusterType,
	cleanup bool,
) {
	key := deployer.GetKey(clusterNamespace, clusterName, applicant, featureID, clusterType, cleanup)
	d.mu.Lock()
	delete(d.dirty, key)
	delete(d.queued, key)
	delete(d.results, key)
	d.mu.Unlock()
}

func (d *FastDeployer) workerLoop(ctx context.Context, id int, logger logr.Logger) {
	logger.V(logs.LogDebug).Info("started fastdeployer worker", "worker", id)
	for {
		d.mu.Lock()
		var req *requestParams
		for {
			if d.closed {
				d.mu.Unlock()
				return
			}
			req = d.popLocked()
			if req != nil {
				d.inProgress[req.key] = struct{}{}
				delete(d.dirty, req.key)
				break
			}
			d.cond.Wait()
		}
		d.mu.Unlock()

		l := logger.WithValues("key", req.key)
		start := time.Now()
		err := req.handler(ctx, d.client,
			req.clusterNamespace, req.clusterName, req.applicant, req.featureID,
			req.clusterType, req.handlerOptions, l)
		elapsed := time.Since(start)

		shouldNotify := d.storeResult(req, err)
		if req.metric != nil {
			req.metric(elapsed, req.clusterNamespace, req.clusterName, req.featureID, req.clusterType, l)
		}
		if shouldNotify {
			d.fireOnComplete(req, err)
		}
	}
}

// storeResult updates inProgress/dirty/results and returns true if a final result
// was stored and completion callbacks should be invoked.
func (d *FastDeployer) storeResult(req *requestParams, err error) bool {
	d.mu.Lock()
	defer d.mu.Unlock()

	delete(d.inProgress, req.key)

	if _, isDirty := d.dirty[req.key]; isDirty {
		delete(d.dirty, req.key)
		delete(d.results, req.key)
		d.enqueueLocked(req)
		return false
	}

	d.results[req.key] = err
	return true
}
