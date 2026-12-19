/*
Copyright 2025. projectsveltos.io. All rights reserved.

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

package clusterops

import (
	"context"
	"hash/fnv"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"

	configv1beta1 "github.com/projectsveltos/addon-controller/api/v1beta1"
	libsveltosv1beta1 "github.com/projectsveltos/libsveltos/api/v1beta1"
)

const (
	ccLockShards           = 256
	maxCCCache             = 1024
	maxPendingCCBatches    = 1024
	ccTimestampFlushDelay  = 500 * time.Millisecond
	ccTimestampFlushTimout = 10 * time.Second
)

type ccProfileKey struct {
	profileKind string
	profileName string
}

type ccFeatureKey struct {
	profileKind string
	profileName string
	featureID   libsveltosv1beta1.FeatureID
}

type ccTimestampUpdate struct {
	policyDeployed []configv1beta1.DeployedResource
	chartDeployed  []configv1beta1.Chart
}

type ccPendingBatch struct {
	c              client.Client
	timer          *time.Timer
	updates        map[ccFeatureKey]ccTimestampUpdate
	ensureSections map[ccProfileKey]types.UID
}

var (
	ccLocks       [ccLockShards]sync.Mutex
	ccAPIReaderMu sync.RWMutex
	ccAPIReader   client.Reader
	ccMgmtClient  client.Client

	ccCacheMu sync.RWMutex
	ccCache   = make(map[types.NamespacedName]*configv1beta1.ClusterConfiguration)

	ccRefreshMu      sync.Mutex
	ccPendingBatches = make(map[types.NamespacedName]*ccPendingBatch)
)

// SetClusterConfigurationAPIReader registers an uncached API reader used on conflict
// retries inside UpdateClusterConfiguration when c matches mgmtClient, so retries never
// re-read a stale informer cache in production while isolated fake clients in tests stay unaffected.
func SetClusterConfigurationAPIReader(mgmtClient client.Client, r client.Reader) {
	ccAPIReaderMu.Lock()
	ccMgmtClient = mgmtClient
	ccAPIReader = r
	ccAPIReaderMu.Unlock()
	ccCacheMu.Lock()
	clear(ccCache)
	ccCacheMu.Unlock()
	ccRefreshMu.Lock()
	for _, b := range ccPendingBatches {
		if b.timer != nil {
			b.timer.Stop()
		}
	}
	clear(ccPendingBatches)
	ccRefreshMu.Unlock()
}

func sameClient(a, b client.Client) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	va, vb := reflect.ValueOf(a), reflect.ValueOf(b)
	if va.Type() != vb.Type() {
		return false
	}
	if va.Kind() == reflect.Pointer {
		return va.Pointer() == vb.Pointer()
	}
	if va.Type().Comparable() {
		return a == b
	}
	return false
}

func getCCAPIReaderFor(c client.Client) client.Reader {
	ccAPIReaderMu.RLock()
	r := ccAPIReader
	mc := ccMgmtClient
	ccAPIReaderMu.RUnlock()
	if r != nil && (mc == nil || sameClient(c, mc)) {
		return r
	}
	return nil
}

// HasClusterConfigurationAPIReader reports whether c is the production management client
// configured with a live API reader (false for isolated test/fake clients).
func HasClusterConfigurationAPIReader(c client.Client) bool {
	return getCCAPIReaderFor(c) != nil
}

// ResolveLatestClusterConfiguration returns a copy from the write-through cache when it
// holds an authoritative (>= informer) ResourceVersion for the same UID as current,
// along with whether the write-through cache satisfied the lookup.
func ResolveLatestClusterConfiguration(c client.Client,
	current *configv1beta1.ClusterConfiguration) (*configv1beta1.ClusterConfiguration, bool) {

	if current == nil {
		return nil, false
	}
	return resolveCachedClusterConfiguration(c,
		types.NamespacedName{Namespace: current.Namespace, Name: current.Name}, current)
}

func parseCCRV(rv string) uint64 {
	v, err := strconv.ParseUint(rv, 10, 64)
	if err != nil {
		return 0
	}
	return v
}

// RecordClusterConfiguration caches the latest successfully written ClusterConfiguration
// for the production management client so subsequent updates start from a fresh RV without
// hitting 409 conflicts against a lagging informer cache.
func RecordClusterConfiguration(c client.Client, cc *configv1beta1.ClusterConfiguration) {
	if cc == nil || getCCAPIReaderFor(c) == nil {
		return
	}
	key := types.NamespacedName{Namespace: cc.Namespace, Name: cc.Name}
	newRV := parseCCRV(cc.ResourceVersion)
	ccCacheMu.RLock()
	if existing, ok := ccCache[key]; ok && existing.UID == cc.UID &&
		parseCCRV(existing.ResourceVersion) >= newRV {
		ccCacheMu.RUnlock()
		return
	}
	ccCacheMu.RUnlock()

	cp := cc.DeepCopy()
	ccCacheMu.Lock()
	if existing, ok := ccCache[key]; ok && existing.UID == cp.UID &&
		parseCCRV(existing.ResourceVersion) >= newRV {
		ccCacheMu.Unlock()
		return
	}
	if len(ccCache) >= maxCCCache {
		clear(ccCache)
	}
	ccCache[key] = cp
	ccCacheMu.Unlock()
}

// InvalidateClusterConfigurationCache removes a ClusterConfiguration entry from the
// in-process write-through cache (e.g. on a 409 conflict retry) and drops pending
// timestamp updates without discarding other profiles' deferred ensureSections.
func InvalidateClusterConfigurationCache(namespace, name string) {
	key := types.NamespacedName{Namespace: namespace, Name: name}
	ccCacheMu.Lock()
	delete(ccCache, key)
	ccCacheMu.Unlock()
	ccRefreshMu.Lock()
	if batch, ok := ccPendingBatches[key]; ok {
		clear(batch.updates)
		if len(batch.ensureSections) == 0 {
			if batch.timer != nil {
				batch.timer.Stop()
			}
			delete(ccPendingBatches, key)
		}
	}
	ccRefreshMu.Unlock()
}

// DropClusterConfigurationPending removes both the write-through cache entry and all
// pending async batches (including deferred ensureSections) when a ClusterConfiguration
// is deleted or confirmed NotFound.
func DropClusterConfigurationPending(namespace, name string) {
	key := types.NamespacedName{Namespace: namespace, Name: name}
	ccCacheMu.Lock()
	delete(ccCache, key)
	ccCacheMu.Unlock()
	ccRefreshMu.Lock()
	if batch, ok := ccPendingBatches[key]; ok {
		if batch.timer != nil {
			batch.timer.Stop()
		}
		delete(ccPendingBatches, key)
	}
	ccRefreshMu.Unlock()
}

func resolveCachedClusterConfiguration(c client.Client, key types.NamespacedName,
	current *configv1beta1.ClusterConfiguration) (*configv1beta1.ClusterConfiguration, bool) {

	if getCCAPIReaderFor(c) == nil || current == nil {
		return current, false
	}
	curRV := parseCCRV(current.ResourceVersion)
	ccCacheMu.RLock()
	cached := ccCache[key]
	if cached != nil && cached.UID == current.UID {
		cachedRV := parseCCRV(cached.ResourceVersion)
		if cachedRV > curRV {
			out := cached.DeepCopy()
			ccCacheMu.RUnlock()
			return out, true
		}
		if cachedRV == curRV && cachedRV > 0 {
			ccCacheMu.RUnlock()
			return current, true
		}
	}
	ccCacheMu.RUnlock()
	return current, false
}

type deployedResIdentity struct {
	group          string
	version        string
	kind           string
	namespace      string
	name           string
	deploymentType configv1beta1.DeploymentType
}

func sameDeployedResourceIdentity(a, b []configv1beta1.DeployedResource) bool {
	if len(a) != len(b) {
		return false
	}
	if len(a) == 0 {
		return true
	}
	counts := make(map[deployedResIdentity]int, len(a))
	for i := range a {
		r := a[i]
		counts[deployedResIdentity{r.Group, r.Version, r.Kind, r.Namespace, r.Name, r.DeploymentType}]++
	}
	for i := range b {
		r := b[i]
		k := deployedResIdentity{r.Group, r.Version, r.Kind, r.Namespace, r.Name, r.DeploymentType}
		n, ok := counts[k]
		if !ok || n == 0 {
			return false
		}
		counts[k] = n - 1
	}
	return true
}

type deployedChartIdentity struct {
	repoURL      string
	releaseName  string
	namespace    string
	chartVersion string
	appVersion   string
	icon         string
}

func sameDeployedChartIdentity(a, b []configv1beta1.Chart) bool {
	if len(a) != len(b) {
		return false
	}
	if len(a) == 0 {
		return true
	}
	counts := make(map[deployedChartIdentity]int, len(a))
	for i := range a {
		ch := a[i]
		counts[deployedChartIdentity{ch.RepoURL, ch.ReleaseName, ch.Namespace, ch.ChartVersion, ch.AppVersion, ch.Icon}]++
	}
	for i := range b {
		ch := b[i]
		k := deployedChartIdentity{ch.RepoURL, ch.ReleaseName, ch.Namespace, ch.ChartVersion, ch.AppVersion, ch.Icon}
		n, ok := counts[k]
		if !ok || n == 0 {
			return false
		}
		counts[k] = n - 1
	}
	return true
}

func featureIdentityUnchanged(existing *configv1beta1.Feature,
	policyDeployed []configv1beta1.DeployedResource, chartDeployed []configv1beta1.Chart) bool {

	if policyDeployed != nil && !sameDeployedResourceIdentity(existing.Resources, policyDeployed) {
		return false
	}
	if chartDeployed != nil && !sameDeployedChartIdentity(existing.Charts, chartDeployed) {
		return false
	}
	return policyDeployed != nil || chartDeployed != nil
}

// tryReadOnlyCCFastPath checks under ccCacheMu.RLock whether the write-through cache
// holds an authoritative ClusterConfiguration whose feature section already has the
// same deployed resource/chart identity set, avoiding a full DeepCopy.
func tryReadOnlyCCFastPath(c client.Client, ccKey types.NamespacedName,
	current *configv1beta1.ClusterConfiguration,
	profileRef *corev1.ObjectReference, featureID libsveltosv1beta1.FeatureID,
	policyDeployed []configv1beta1.DeployedResource, chartDeployed []configv1beta1.Chart,
) (prevResources []configv1beta1.DeployedResource, matched bool) {

	if getCCAPIReaderFor(c) == nil || current == nil || (len(policyDeployed) == 0 && len(chartDeployed) == 0) {
		return nil, false
	}
	curRV := parseCCRV(current.ResourceVersion)
	if curRV == 0 {
		return nil, false
	}
	ccCacheMu.RLock()
	cached := ccCache[ccKey]
	if cached == nil || cached.UID != current.UID {
		ccCacheMu.RUnlock()
		return nil, false
	}
	cachedRV := parseCCRV(cached.ResourceVersion)
	if cachedRV == 0 || cachedRV < curRV {
		ccCacheMu.RUnlock()
		return nil, false
	}

	idx, err := configv1beta1.GetClusterConfigurationSectionIndex(cached, profileRef.Kind, profileRef.Name)
	if err != nil {
		ccCacheMu.RUnlock()
		return nil, false
	}
	var features []configv1beta1.Feature
	if profileRef.Kind == configv1beta1.ClusterProfileKind {
		features = cached.Status.ClusterProfileResources[idx].Features
	} else {
		features = cached.Status.ProfileResources[idx].Features
	}
	for i := range features {
		if features[i].FeatureID != featureID {
			continue
		}
		if !featureIdentityUnchanged(&features[i], policyDeployed, chartDeployed) {
			ccCacheMu.RUnlock()
			return nil, false
		}
		if len(features[i].Resources) > 0 {
			prevResources = make([]configv1beta1.DeployedResource, len(features[i].Resources))
			copy(prevResources, features[i].Resources)
		}
		ccCacheMu.RUnlock()
		return prevResources, true
	}
	ccCacheMu.RUnlock()
	return nil, false
}

func cancelPendingCCTimestampRefresh(ccKey types.NamespacedName, fKey ccFeatureKey) {
	ccRefreshMu.Lock()
	if batch, ok := ccPendingBatches[ccKey]; ok {
		delete(batch.updates, fKey)
		if len(batch.updates) == 0 && len(batch.ensureSections) == 0 {
			if batch.timer != nil {
				batch.timer.Stop()
			}
			delete(ccPendingBatches, ccKey)
		}
	}
	ccRefreshMu.Unlock()
}

// CancelPendingProfileSection removes any deferred empty-section registration for
// (profileKind, profileName) on ccKey (e.g. when the profile is deleted before flush).
func CancelPendingProfileSection(ccKey types.NamespacedName, profileKind, profileName string) {
	pKey := ccProfileKey{profileKind: profileKind, profileName: profileName}
	ccRefreshMu.Lock()
	if batch, ok := ccPendingBatches[ccKey]; ok {
		delete(batch.ensureSections, pKey)
		if len(batch.updates) == 0 && len(batch.ensureSections) == 0 {
			if batch.timer != nil {
				batch.timer.Stop()
			}
			delete(ccPendingBatches, ccKey)
		}
	}
	ccRefreshMu.Unlock()
}

func getOrCreatePendingBatchLocked(c client.Client, ccKey types.NamespacedName) (*ccPendingBatch, bool) {
	batch, ok := ccPendingBatches[ccKey]
	if !ok {
		if len(ccPendingBatches) >= maxPendingCCBatches {
			return nil, false
		}
		batch = &ccPendingBatch{
			c:              c,
			updates:        make(map[ccFeatureKey]ccTimestampUpdate),
			ensureSections: make(map[ccProfileKey]types.UID),
		}
		ccPendingBatches[ccKey] = batch
		scheduled := batch
		batch.timer = time.AfterFunc(ccTimestampFlushDelay, func() {
			flushCCTimestampRefresh(ccKey, scheduled)
		})
	}
	batch.c = c
	return batch, true
}

// ScheduleClusterConfigurationProfileSection defers appending an empty Status section for
// a newly matched profile into the per-cluster coalesced batch. If a worker finishes deploying
// first, UpdateClusterConfigurationReturningPrev writes the populated section and cancels this ensure.
func ScheduleClusterConfigurationProfileSection(c client.Client, ccKey types.NamespacedName,
	profileKind, profileName string, profileUID types.UID) bool {

	if getCCAPIReaderFor(c) == nil || profileUID == "" {
		return false
	}
	ccRefreshMu.Lock()
	defer ccRefreshMu.Unlock()
	batch, ok := getOrCreatePendingBatchLocked(c, ccKey)
	if !ok {
		return false
	}
	batch.ensureSections[ccProfileKey{profileKind: profileKind, profileName: profileName}] = profileUID
	return true
}

func scheduleCCTimestampRefresh(c client.Client, ccKey types.NamespacedName, fKey ccFeatureKey,
	policyDeployed []configv1beta1.DeployedResource, chartDeployed []configv1beta1.Chart) bool {

	var polCopy []configv1beta1.DeployedResource
	if policyDeployed != nil {
		polCopy = make([]configv1beta1.DeployedResource, len(policyDeployed))
		copy(polCopy, policyDeployed)
	}
	var chartCopy []configv1beta1.Chart
	if chartDeployed != nil {
		chartCopy = make([]configv1beta1.Chart, len(chartDeployed))
		copy(chartCopy, chartDeployed)
	}

	ccRefreshMu.Lock()
	defer ccRefreshMu.Unlock()
	batch, ok := getOrCreatePendingBatchLocked(c, ccKey)
	if !ok {
		return false
	}
	batch.updates[fKey] = ccTimestampUpdate{
		policyDeployed: polCopy,
		chartDeployed:  chartCopy,
	}
	return true
}

func flushCCTimestampRefresh(ccKey types.NamespacedName, expected *ccPendingBatch) {
	unlock := LockClusterConfiguration(ccKey.Namespace, ccKey.Name)
	defer unlock()

	ccRefreshMu.Lock()
	batch, ok := ccPendingBatches[ccKey]
	if !ok || batch != expected || (len(batch.updates) == 0 && len(batch.ensureSections) == 0) {
		ccRefreshMu.Unlock()
		return
	}
	if batch.timer != nil {
		batch.timer.Stop()
	}
	c := batch.c
	updates := batch.updates
	ensureSections := batch.ensureSections
	delete(ccPendingBatches, ccKey)
	ccRefreshMu.Unlock()

	if getCCAPIReaderFor(c) == nil {
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), ccTimestampFlushTimout)
	defer cancel()

	attempt := 0
	_ = retry.RetryOnConflict(retry.DefaultRetry, func() error {
		reader := client.Reader(c)
		fromLive := false
		if attempt > 0 {
			InvalidateClusterConfigurationCache(ccKey.Namespace, ccKey.Name)
			if live := getCCAPIReaderFor(c); live != nil {
				reader = live
				fromLive = true
			}
		}
		attempt++

		cc := &configv1beta1.ClusterConfiguration{}
		var getOpts []client.GetOption
		if !fromLive {
			getOpts = []client.GetOption{client.UnsafeDisableDeepCopy}
		}
		if err := reader.Get(ctx, ccKey, cc, getOpts...); err != nil {
			if apierrors.IsNotFound(err) {
				DropClusterConfigurationPending(ccKey.Namespace, ccKey.Name)
				return nil
			}
			return err
		}
		rawInformer := cc
		if attempt == 1 {
			cc, _ = resolveCachedClusterConfiguration(c, ccKey, cc)
		}
		// Never mutate an informer-shared object (even when resolveCachedClusterConfiguration
		// returns current unchanged on equal RV).
		if cc == rawInformer && !fromLive {
			cc = cc.DeepCopy()
		}

		changed := false
		for pKey, ownerUID := range ensureSections {
			// Guard against resurrecting a deleted profile's section: only append if the
			// profile is still recorded in OwnerReferences with matching UID.
			stillOwned := false
			for i := range cc.OwnerReferences {
				if cc.OwnerReferences[i].UID == ownerUID &&
					cc.OwnerReferences[i].Kind == pKey.profileKind &&
					cc.OwnerReferences[i].Name == pKey.profileName {
					stillOwned = true
					break
				}
			}
			if !stillOwned {
				continue
			}
			if _, idxErr := configv1beta1.GetClusterConfigurationSectionIndex(cc, pKey.profileKind, pKey.profileName); idxErr == nil {
				continue
			}
			if pKey.profileKind == configv1beta1.ClusterProfileKind {
				cc.Status.ClusterProfileResources = append(
					cc.Status.ClusterProfileResources,
					configv1beta1.ClusterProfileResource{ClusterProfileName: pKey.profileName},
				)
			} else {
				cc.Status.ProfileResources = append(
					cc.Status.ProfileResources,
					configv1beta1.ProfileResource{ProfileName: pKey.profileName},
				)
			}
			changed = true
		}
		for fKey, upd := range updates {
			idx, idxErr := configv1beta1.GetClusterConfigurationSectionIndex(cc, fKey.profileKind, fKey.profileName)
			if idxErr != nil {
				continue
			}
			var features *[]configv1beta1.Feature
			if fKey.profileKind == configv1beta1.ClusterProfileKind {
				features = &cc.Status.ClusterProfileResources[idx].Features
			} else {
				features = &cc.Status.ProfileResources[idx].Features
			}
			for i := range *features {
				if (*features)[i].FeatureID != fKey.featureID {
					continue
				}
				// Never overwrite a newer resource/chart set change with a stale timestamp refresh.
				if !featureIdentityUnchanged(&(*features)[i], upd.policyDeployed, upd.chartDeployed) {
					break
				}
				if upd.policyDeployed != nil {
					(*features)[i].Resources = upd.policyDeployed
				}
				if upd.chartDeployed != nil {
					(*features)[i].Charts = upd.chartDeployed
				}
				changed = true
				break
			}
		}
		if !changed {
			return nil
		}
		if err := c.Status().Update(ctx, cc); err != nil {
			return err
		}
		RecordClusterConfiguration(c, cc)
		return nil
	})
}

func mergeDeployedResources(prev, current []configv1beta1.DeployedResource) []configv1beta1.DeployedResource {
	if len(prev) == 0 {
		return current
	}
	type resKey struct {
		group          string
		version        string
		kind           string
		namespace      string
		name           string
		deploymentType configv1beta1.DeploymentType
	}
	seen := make(map[resKey]struct{}, len(current)+len(prev))
	merged := make([]configv1beta1.DeployedResource, 0, len(current)+len(prev))
	for i := range current {
		r := current[i]
		k := resKey{r.Group, r.Version, r.Kind, r.Namespace, r.Name, r.DeploymentType}
		seen[k] = struct{}{}
		merged = append(merged, r)
	}
	for i := range prev {
		r := prev[i]
		k := resKey{r.Group, r.Version, r.Kind, r.Namespace, r.Name, r.DeploymentType}
		if _, ok := seen[k]; !ok {
			seen[k] = struct{}{}
			merged = append(merged, r)
		}
	}
	return merged
}

// LockClusterConfiguration acquires an in-process per-ClusterConfiguration striped mutex
// to serialize concurrent profile reconcilers and deployer workers mutating the same
// ClusterConfiguration, eliminating 409 conflict storms.
func LockClusterConfiguration(namespace, name string) func() {
	h := fnv.New32a()
	_, _ = h.Write([]byte(namespace))
	_, _ = h.Write([]byte{'/'})
	_, _ = h.Write([]byte(name))
	idx := h.Sum32() % ccLockShards
	ccLocks[idx].Lock()
	return func() { ccLocks[idx].Unlock() }
}

// No action in DryRun mode.
func UpdateClusterConfiguration(ctx context.Context, c client.Client, isDryRun, clean bool,
	clusterNamespace, clusterName string, clusterType libsveltosv1beta1.ClusterType,
	profileRef *corev1.ObjectReference, featureID libsveltosv1beta1.FeatureID,
	policyDeployed []configv1beta1.DeployedResource, chartDeployed []configv1beta1.Chart) error {

	_, _, err := UpdateClusterConfigurationReturningPrev(ctx, c, isDryRun, clean, false,
		clusterNamespace, clusterName, clusterType, profileRef, featureID, policyDeployed, chartDeployed)
	return err
}

// UpdateClusterConfigurationReturningPrev updates ClusterConfiguration for featureID and
// atomically returns the previously recorded DeployedResources for that feature (and whether
// the feature section existed) from the same locked read-modify-write, avoiding a second
// live API GET before update. When mergeWithPrev is true (e.g. partial deploy after error),
// previously recorded resources are preserved alongside policyDeployed so uncleaned resources
// are never erased from ClusterConfiguration.
func UpdateClusterConfigurationReturningPrev(ctx context.Context, c client.Client, isDryRun, clean, mergeWithPrev bool,
	clusterNamespace, clusterName string, clusterType libsveltosv1beta1.ClusterType,
	profileRef *corev1.ObjectReference, featureID libsveltosv1beta1.FeatureID,
	policyDeployed []configv1beta1.DeployedResource, chartDeployed []configv1beta1.Chart,
) (prevResources []configv1beta1.DeployedResource, hasPrevSection bool, err error) {

	// No-op in DryRun mode
	if isDryRun {
		return nil, false, nil
	}

	ccName := getClusterConfigurationName(clusterName, clusterType)
	ccKey := types.NamespacedName{Namespace: clusterNamespace, Name: ccName}
	unlock := LockClusterConfiguration(clusterNamespace, ccName)
	defer unlock()

	attempt := 0
	err = retry.RetryOnConflict(retry.DefaultRetry, func() error {
		prevResources = nil
		hasPrevSection = false

		reader := client.Reader(c)
		fromLive := false
		if attempt > 0 {
			InvalidateClusterConfigurationCache(clusterNamespace, ccName)
			if live := getCCAPIReaderFor(c); live != nil {
				reader = live
				fromLive = true
			}
		}
		attempt++
		// Get ClusterConfiguration for managed Cluster. Use UnsafeDisableDeepCopy on
		// informer reads so tryReadOnlyCCFastPath avoids copying the entire Status;
		// any write path below DeepCopies before mutating.
		clusterConfiguration := &configv1beta1.ClusterConfiguration{}
		var getOpts []client.GetOption
		if !fromLive {
			getOpts = []client.GetOption{client.UnsafeDisableDeepCopy}
		}
		getErr := reader.Get(ctx, ccKey, clusterConfiguration, getOpts...)
		if getErr != nil {
			if apierrors.IsNotFound(getErr) && clean {
				return nil
			}
			return getErr
		}
		fKey := ccFeatureKey{
			profileKind: profileRef.Kind,
			profileName: profileRef.Name,
			featureID:   featureID,
		}
		// Zero-DeepCopy read-only fast path: check our write-through cache directly under
		// RLock before copying the full ClusterConfiguration.
		if attempt == 1 && !clean && !mergeWithPrev {
			if fastPrev, ok := tryReadOnlyCCFastPath(c, ccKey, clusterConfiguration,
				profileRef, featureID, policyDeployed, chartDeployed); ok {
				if scheduleCCTimestampRefresh(c, ccKey, fKey, policyDeployed, chartDeployed) {
					prevResources = fastPrev
					hasPrevSection = true
					return nil
				}
			}
		}

		rawInformer := clusterConfiguration
		fromWriteThroughCache := false
		if attempt == 1 {
			clusterConfiguration, fromWriteThroughCache = resolveCachedClusterConfiguration(c, ccKey, clusterConfiguration)
		}
		// Never mutate an informer-shared object (resolveCachedClusterConfiguration returns
		// current unchanged with fromWriteThroughCache=true when cachedRV == curRV).
		if clusterConfiguration == rawInformer && !fromLive {
			clusterConfiguration = clusterConfiguration.DeepCopy()
		}

		var index int
		index, getErr = configv1beta1.GetClusterConfigurationSectionIndex(clusterConfiguration, profileRef.Kind,
			profileRef.Name)
		if getErr != nil {
			if clean {
				return nil
			}
			// If section is missing on a cached read, re-read live into a fresh object before
			// upserting so we never merge JSON over stale fields or duplicate an entry.
			if live := getCCAPIReaderFor(c); live != nil && !fromLive {
				fresh := &configv1beta1.ClusterConfiguration{}
				if liveErr := live.Get(ctx, ccKey, fresh); liveErr == nil {
					clusterConfiguration = fresh
					fromWriteThroughCache = false
					index, getErr = configv1beta1.GetClusterConfigurationSectionIndex(clusterConfiguration, profileRef.Kind, profileRef.Name)
				}
			}
			if getErr != nil {
				// Restore OwnerReference too when self-healing a missing section so deleting
				// another owning profile cannot drop this ClusterConfiguration. Omit Status
				// on real apiservers where /status is a subresource.
				if profileRef.UID != "" {
					hasOwner := false
					for i := range clusterConfiguration.OwnerReferences {
						if clusterConfiguration.OwnerReferences[i].UID == profileRef.UID {
							hasOwner = true
							break
						}
					}
					if !hasOwner {
						newRef := metav1.OwnerReference{
							APIVersion: configv1beta1.GroupVersion.String(),
							Kind:       profileRef.Kind,
							Name:       profileRef.Name,
							UID:        profileRef.UID,
						}
						if getCCAPIReaderFor(c) != nil {
							metaOnly := &configv1beta1.ClusterConfiguration{
								TypeMeta:   clusterConfiguration.TypeMeta,
								ObjectMeta: *clusterConfiguration.ObjectMeta.DeepCopy(),
							}
							metaOnly.OwnerReferences = append(metaOnly.OwnerReferences, newRef)
							if updErr := c.Update(ctx, metaOnly); updErr != nil {
								return updErr
							}
							clusterConfiguration = metaOnly
						} else {
							clusterConfiguration.OwnerReferences = append(clusterConfiguration.OwnerReferences, newRef)
							if updErr := c.Update(ctx, clusterConfiguration); updErr != nil {
								return updErr
							}
						}
						// Cache the persisted OwnerReference update BEFORE mutating Status in memory.
						RecordClusterConfiguration(c, clusterConfiguration)
					}
				}
				if profileRef.Kind == configv1beta1.ClusterProfileKind {
					clusterConfiguration.Status.ClusterProfileResources = append(
						clusterConfiguration.Status.ClusterProfileResources,
						configv1beta1.ClusterProfileResource{ClusterProfileName: profileRef.Name},
					)
					index = len(clusterConfiguration.Status.ClusterProfileResources) - 1
				} else {
					clusterConfiguration.Status.ProfileResources = append(
						clusterConfiguration.Status.ProfileResources,
						configv1beta1.ProfileResource{ProfileName: profileRef.Name},
					)
					index = len(clusterConfiguration.Status.ProfileResources) - 1
				}
			}
		}

		var features *[]configv1beta1.Feature
		if profileRef.Kind == configv1beta1.ClusterProfileKind {
			features = &clusterConfiguration.Status.ClusterProfileResources[index].Features
		} else {
			features = &clusterConfiguration.Status.ProfileResources[index].Features
		}
		var existingFeature *configv1beta1.Feature
		for i := range *features {
			if (*features)[i].FeatureID == featureID {
				hasPrevSection = true
				existingFeature = &(*features)[i]
				if len((*features)[i].Resources) > 0 {
					prevResources = make([]configv1beta1.DeployedResource, len((*features)[i].Resources))
					copy(prevResources, (*features)[i].Resources)
				}
				break
			}
		}
		toWrite := policyDeployed
		if mergeWithPrev && len(prevResources) > 0 {
			toWrite = mergeDeployedResources(prevResources, policyDeployed)
		}
		if fromWriteThroughCache && !clean && !mergeWithPrev && existingFeature != nil &&
			(len(toWrite) > 0 || len(chartDeployed) > 0) &&
			featureIdentityUnchanged(existingFeature, toWrite, chartDeployed) {
			if scheduleCCTimestampRefresh(c, ccKey, fKey, toWrite, chartDeployed) {
				return nil
			}
		}

		cancelPendingCCTimestampRefresh(ccKey, fKey)
		updated, updErr := updateFeatureResources(ctx, c, clusterConfiguration, features, featureID, toWrite, chartDeployed)
		if updErr != nil {
			return updErr
		}
		if updated {
			CancelPendingProfileSection(ccKey, profileRef.Kind, profileRef.Name)
			RecordClusterConfiguration(c, clusterConfiguration)
		} else {
			// When the status write was skipped (both prev and new empty), prev came from an
			// unvalidated read; do not claim hasPrevSection so callers stay conservative.
			hasPrevSection = false
		}
		return nil
	})

	return prevResources, hasPrevSection, err
}

func getClusterConfigurationName(clusterName string, clusterType libsveltosv1beta1.ClusterType) string {
	// TODO: shorten this value
	return strings.ToLower(string(clusterType)) + nameSeparator + clusterName
}

func updateFeatureResources(ctx context.Context, c client.Client,
	clusterConfiguration *configv1beta1.ClusterConfiguration, features *[]configv1beta1.Feature,
	featureID libsveltosv1beta1.FeatureID, policyDeployed []configv1beta1.DeployedResource,
	chartDeployed []configv1beta1.Chart) (bool, error) {

	isPresent := false
	for i := range *features {
		if (*features)[i].FeatureID == featureID {
			if len(policyDeployed) == 0 && len(chartDeployed) == 0 &&
				len((*features)[i].Resources) == 0 &&
				len((*features)[i].Charts) == 0 {
				return false, nil
			}
			if policyDeployed != nil {
				(*features)[i].Resources = policyDeployed
			}
			if chartDeployed != nil {
				(*features)[i].Charts = chartDeployed
			}
			isPresent = true
			break
		}
	}

	if !isPresent {
		if len(policyDeployed) == 0 && len(chartDeployed) == 0 {
			return false, nil
		}
		if *features == nil {
			*features = make([]configv1beta1.Feature, 0)
		}
		*features = append(
			*features,
			configv1beta1.Feature{FeatureID: featureID, Resources: policyDeployed, Charts: chartDeployed},
		)
	}

	if err := c.Status().Update(ctx, clusterConfiguration); err != nil {
		return false, err
	}
	return true, nil
}
