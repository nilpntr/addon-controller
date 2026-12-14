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

package fastdeployer_test

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/projectsveltos/addon-controller/pkg/fastdeployer"
	libsveltosv1beta1 "github.com/projectsveltos/libsveltos/api/v1beta1"
	"github.com/projectsveltos/libsveltos/lib/deployer"
)

func TestFastDeployerInstantPickupAndCallback(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	d := fastdeployer.New(ctx, logr.Discard(), nil, 4)
	if err := d.RegisterFeatureID(string(libsveltosv1beta1.FeatureResources)); err != nil {
		t.Fatalf("RegisterFeatureID: %v", err)
	}

	doneCh := make(chan string, 1)
	d.SetOnComplete(func(ns, name, applicant, featureID string, _ libsveltosv1beta1.ClusterType, cleanup bool, err error) {
		if err == nil && !cleanup {
			doneCh <- applicant
		}
	})

	start := time.Now()
	err := d.Deploy(ctx, "ns1", "c1", "cs1", string(libsveltosv1beta1.FeatureResources),
		libsveltosv1beta1.ClusterTypeSveltos, false,
		func(_ context.Context, _ client.Client, _, _, _, _ string, _ libsveltosv1beta1.ClusterType, _ deployer.Options, _ logr.Logger) error {
			return nil
		}, nil, deployer.Options{})
	if err != nil {
		t.Fatalf("Deploy: %v", err)
	}

	select {
	case app := <-doneCh:
		if app != "cs1" {
			t.Fatalf("unexpected applicant %q", app)
		}
		elapsed := time.Since(start)
		if elapsed > 100*time.Millisecond {
			t.Fatalf("expected sub-100ms completion, took %v", elapsed)
		}
	case <-time.After(1 * time.Second):
		t.Fatal("timed out waiting for completion callback")
	}

	res := d.GetResult(ctx, "ns1", "c1", "cs1", string(libsveltosv1beta1.FeatureResources),
		libsveltosv1beta1.ClusterTypeSveltos, false)
	if res.ResultStatus != deployer.Deployed {
		t.Fatalf("expected Deployed, got %v", res.ResultStatus)
	}
}

func TestFastDeployerDirtyRequeueAndFailure(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	d := fastdeployer.New(ctx, logr.Discard(), nil, 2)
	_ = d.RegisterFeatureID(string(libsveltosv1beta1.FeatureResources))

	started := make(chan struct{}, 1)
	release := make(chan struct{})
	var runs atomic.Int32

	doneCh := make(chan error, 1)
	d.SetOnComplete(func(_, _, _, _ string, _ libsveltosv1beta1.ClusterType, _ bool, err error) {
		doneCh <- err
	})

	handler := func(_ context.Context, _ client.Client, _, _, _, _ string, _ libsveltosv1beta1.ClusterType, _ deployer.Options, _ logr.Logger) error {
		n := runs.Add(1)
		if n == 1 {
			started <- struct{}{}
			<-release
			return nil
		}
		return errors.New("second run failed")
	}

	if err := d.Deploy(ctx, "ns", "c", "cs", string(libsveltosv1beta1.FeatureResources),
		libsveltosv1beta1.ClusterTypeSveltos, false, handler, nil, deployer.Options{}); err != nil {
		t.Fatal(err)
	}

	<-started
	if !d.IsInProgress("ns", "c", "cs", string(libsveltosv1beta1.FeatureResources), libsveltosv1beta1.ClusterTypeSveltos, false) {
		t.Fatal("expected IsInProgress=true")
	}
	// Enqueue again while inProgress -> marks dirty, should re-run immediately after run 1 finishes
	if err := d.Deploy(ctx, "ns", "c", "cs", string(libsveltosv1beta1.FeatureResources),
		libsveltosv1beta1.ClusterTypeSveltos, false, handler, nil, deployer.Options{}); err != nil {
		t.Fatal(err)
	}
	close(release)

	select {
	case err := <-doneCh:
		if err == nil || err.Error() != "second run failed" {
			t.Fatalf("expected second run error, got %v", err)
		}
	case <-time.After(1 * time.Second):
		t.Fatal("timed out waiting for dirty re-run")
	}
	if runs.Load() != 2 {
		t.Fatalf("expected 2 runs, got %d", runs.Load())
	}
}

func BenchmarkFastDeployerThroughput(b *testing.B) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	d := fastdeployer.New(ctx, logr.Discard(), nil, 16)
	_ = d.RegisterFeatureID(string(libsveltosv1beta1.FeatureResources))

	doneCh := make(chan struct{}, 1024)
	d.SetOnComplete(func(_, _, _, _ string, _ libsveltosv1beta1.ClusterType, _ bool, _ error) {
		doneCh <- struct{}{}
	})

	noopHandler := func(_ context.Context, _ client.Client, _, _, _, _ string, _ libsveltosv1beta1.ClusterType, _ deployer.Options, _ logr.Logger) error {
		return nil
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		app := fmt.Sprintf("cs-%d", i)
		_ = d.Deploy(ctx, "ns", "c", app, string(libsveltosv1beta1.FeatureResources),
			libsveltosv1beta1.ClusterTypeSveltos, false, noopHandler, nil, deployer.Options{})
		<-doneCh
		_ = d.GetResult(ctx, "ns", "c", app, string(libsveltosv1beta1.FeatureResources),
			libsveltosv1beta1.ClusterTypeSveltos, false)
	}
}

func TestFastDeployerForceRedeployBypassesSameHashDedupe(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	d := fastdeployer.New(ctx, logr.Discard(), nil, 2)
	_ = d.RegisterFeatureID(string(libsveltosv1beta1.FeatureResources))

	hash := []byte{1, 2, 3, 4}

	// 1. Normal mode: same hash while in progress is deduplicated (1 run).
	started1 := make(chan struct{}, 1)
	release1 := make(chan struct{})
	done1 := make(chan struct{}, 2)
	var runs1 atomic.Int32
	d.SetOnComplete(func(_, _, _, _ string, _ libsveltosv1beta1.ClusterType, _ bool, _ error) {
		done1 <- struct{}{}
	})
	h1 := func(_ context.Context, _ client.Client, _, _, _, _ string, _ libsveltosv1beta1.ClusterType, _ deployer.Options, _ logr.Logger) error {
		if runs1.Add(1) == 1 {
			started1 <- struct{}{}
			<-release1
		}
		return nil
	}
	normalOpts := deployer.Options{HandlerOptions: map[string]any{"configurationHash": hash}}
	_ = d.Deploy(ctx, "ns", "c", "cs-dedupe", string(libsveltosv1beta1.FeatureResources),
		libsveltosv1beta1.ClusterTypeSveltos, false, h1, nil, normalOpts)
	<-started1
	_ = d.Deploy(ctx, "ns", "c", "cs-dedupe", string(libsveltosv1beta1.FeatureResources),
		libsveltosv1beta1.ClusterTypeSveltos, false, h1, nil, normalOpts)
	close(release1)
	select {
	case <-done1:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for dedupe run")
	}
	if runs1.Load() != 1 {
		t.Fatalf("expected same-hash normal deploy to dedupe to 1 run, got %d", runs1.Load())
	}

	// 2. ForceRedeployOption (e.g. DriftDetection): same hash while in progress MUST re-run (2 runs).
	started2 := make(chan struct{}, 1)
	release2 := make(chan struct{})
	done2 := make(chan struct{}, 2)
	var runs2 atomic.Int32
	d.SetOnComplete(func(_, _, _, _ string, _ libsveltosv1beta1.ClusterType, _ bool, _ error) {
		done2 <- struct{}{}
	})
	h2 := func(_ context.Context, _ client.Client, _, _, _, _ string, _ libsveltosv1beta1.ClusterType, _ deployer.Options, _ logr.Logger) error {
		if runs2.Add(1) == 1 {
			started2 <- struct{}{}
			<-release2
		}
		return nil
	}
	driftOpts := deployer.Options{HandlerOptions: map[string]any{
		"configurationHash":              hash,
		fastdeployer.ForceRedeployOption: true,
	}}
	_ = d.Deploy(ctx, "ns", "c", "cs-drift", string(libsveltosv1beta1.FeatureResources),
		libsveltosv1beta1.ClusterTypeSveltos, false, h2, nil, driftOpts)
	<-started2
	_ = d.Deploy(ctx, "ns", "c", "cs-drift", string(libsveltosv1beta1.FeatureResources),
		libsveltosv1beta1.ClusterTypeSveltos, false, h2, nil, driftOpts)
	close(release2)
	select {
	case <-done2:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for drift forced redeploy")
	}
	if runs2.Load() != 2 {
		t.Fatalf("expected ForceRedeployOption to execute 2 runs, got %d", runs2.Load())
	}
}
