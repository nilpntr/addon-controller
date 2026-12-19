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

package clusterops

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	configv1beta1 "github.com/projectsveltos/addon-controller/api/v1beta1"
	libsveltosv1beta1 "github.com/projectsveltos/libsveltos/api/v1beta1"
)

type comparableClient struct {
	client.Client
}

func TestUpdateClusterConfigurationAsyncTimestampFastPath(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := configv1beta1.AddToScheme(scheme); err != nil {
		t.Fatalf("AddToScheme: %v", err)
	}

	cc := &configv1beta1.ClusterConfiguration{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:       "default",
			Name:            "capi--cluster1",
			UID:             types.UID("cc-uid-1"),
			ResourceVersion: "1",
		},
		Status: configv1beta1.ClusterConfigurationStatus{
			ClusterProfileResources: []configv1beta1.ClusterProfileResource{
				{ClusterProfileName: "cp1"},
			},
		},
	}

	var statusWrites atomic.Int64
	raw := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(cc).
		WithObjects(cc).
		WithInterceptorFuncs(interceptor.Funcs{
			SubResourceUpdate: func(ctx context.Context, cl client.Client, subResourceName string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
				statusWrites.Add(1)
				return cl.SubResource(subResourceName).Update(ctx, obj, opts...)
			},
		}).
		Build()
	c := &comparableClient{Client: raw}

	// Ensure comparing an uncomparable interceptor client never panics.
	SetClusterConfigurationAPIReader(raw, raw)
	_ = getCCAPIReaderFor(raw)

	SetClusterConfigurationAPIReader(c, c)
	defer SetClusterConfigurationAPIReader(nil, nil)

	ctx := context.Background()
	profileRef := &corev1.ObjectReference{
		Kind: configv1beta1.ClusterProfileKind,
		Name: "cp1",
		UID:  types.UID("prof-uid-1"),
	}

	t1 := metav1.NewTime(time.Now().Add(-10 * time.Second).Truncate(time.Second))
	resA := configv1beta1.DeployedResource{Name: "cm1", Namespace: "default", Kind: "ConfigMap", Version: "v1", DeploymentType: configv1beta1.DeploymentTypeRemote, LastAppliedTime: &t1}
	resB := configv1beta1.DeployedResource{Name: "cm2", Namespace: "default", Kind: "ConfigMap", Version: "v1", DeploymentType: configv1beta1.DeploymentTypeRemote, LastAppliedTime: &t1}

	// 1. Cold first write: must write synchronously (ccCache is empty).
	_, hasPrev, err := UpdateClusterConfigurationReturningPrev(ctx, c, false, false, false,
		"default", "cluster1", libsveltosv1beta1.ClusterTypeCapi, profileRef,
		libsveltosv1beta1.FeatureResources, []configv1beta1.DeployedResource{resA, resB}, nil)
	if err != nil {
		t.Fatalf("first update failed: %v", err)
	}
	if hasPrev {
		t.Fatalf("expected hasPrev=false on first write")
	}
	if got := statusWrites.Load(); got != 1 {
		t.Fatalf("expected 1 sync status write on cold write, got %d", got)
	}

	// 2. Steady-state update with SAME resource set in reversed order and new LastAppliedTime:
	// must skip synchronous Status().Update and return prevResources + hasPrev=true immediately.
	t2 := metav1.NewTime(time.Now().Truncate(time.Second))
	resA2 := resA
	resA2.LastAppliedTime = &t2
	resB2 := resB
	resB2.LastAppliedTime = &t2
	prev, hasPrev, err := UpdateClusterConfigurationReturningPrev(ctx, c, false, false, false,
		"default", "cluster1", libsveltosv1beta1.ClusterTypeCapi, profileRef,
		libsveltosv1beta1.FeatureResources, []configv1beta1.DeployedResource{resB2, resA2}, nil)
	if err != nil {
		t.Fatalf("second update failed: %v", err)
	}
	if !hasPrev || len(prev) != 2 {
		t.Fatalf("expected hasPrev=true and 2 prev resources, got hasPrev=%v len=%d", hasPrev, len(prev))
	}
	if got := statusWrites.Load(); got != 1 {
		t.Fatalf("expected 0 additional sync status writes on identical resource set, got total %d", got)
	}

	// 3. Adding a new resource BEFORE async flush must write synchronously AND cancel the
	// pending timestamp refresh so the 3-resource set is never overwritten by the 2-resource batch.
	resC := configv1beta1.DeployedResource{Name: "cm3", Namespace: "default", Kind: "ConfigMap", Version: "v1", DeploymentType: configv1beta1.DeploymentTypeRemote, LastAppliedTime: &t2}
	_, hasPrev, err = UpdateClusterConfigurationReturningPrev(ctx, c, false, false, false,
		"default", "cluster1", libsveltosv1beta1.ClusterTypeCapi, profileRef,
		libsveltosv1beta1.FeatureResources, []configv1beta1.DeployedResource{resA2, resB2, resC}, nil)
	if err != nil {
		t.Fatalf("third update failed: %v", err)
	}
	if !hasPrev {
		t.Fatalf("expected hasPrev=true")
	}
	if got := statusWrites.Load(); got != 2 {
		t.Fatalf("expected 2 total sync writes after adding resC, got %d", got)
	}

	// Wait past ccTimestampFlushDelay and confirm 3 resources remain intact and no extra write fired.
	time.Sleep(ccTimestampFlushDelay + 150*time.Millisecond)
	if got := statusWrites.Load(); got != 2 {
		t.Fatalf("canceled timestamp refresh unexpectedly wrote: total=%d", got)
	}
	current := &configv1beta1.ClusterConfiguration{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "default", Name: "capi--cluster1"}, current); err != nil {
		t.Fatalf("get cc: %v", err)
	}
	if got := len(current.Status.ClusterProfileResources[0].Features[0].Resources); got != 3 {
		t.Fatalf("expected 3 resources preserved, got %d", got)
	}

	// 4. Another steady-state 3-resource update with t3: should flush asynchronously after delay.
	t3 := metav1.NewTime(time.Now().Add(5 * time.Second).Truncate(time.Second))
	resA3, resB3, resC3 := resA2, resB2, resC
	resA3.LastAppliedTime = &t3
	resB3.LastAppliedTime = &t3
	resC3.LastAppliedTime = &t3
	_, _, err = UpdateClusterConfigurationReturningPrev(ctx, c, false, false, false,
		"default", "cluster1", libsveltosv1beta1.ClusterTypeCapi, profileRef,
		libsveltosv1beta1.FeatureResources, []configv1beta1.DeployedResource{resC3, resA3, resB3}, nil)
	if err != nil {
		t.Fatalf("fourth update failed: %v", err)
	}
	if got := statusWrites.Load(); got != 2 {
		t.Fatalf("expected immediate skip before async flush, got %d", got)
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && statusWrites.Load() < 3 {
		time.Sleep(25 * time.Millisecond)
	}
	if got := statusWrites.Load(); got != 3 {
		t.Fatalf("expected async timestamp flush to write once (total=3), got %d", got)
	}
}

func TestScheduleClusterConfigurationProfileSectionCoalescingAndNonResurrection(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := configv1beta1.AddToScheme(scheme); err != nil {
		t.Fatalf("AddToScheme: %v", err)
	}

	cc := &configv1beta1.ClusterConfiguration{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:       "default",
			Name:            "capi--cluster2",
			UID:             types.UID("cc-uid-2"),
			ResourceVersion: "1",
			OwnerReferences: []metav1.OwnerReference{
				{
					APIVersion: configv1beta1.GroupVersion.String(),
					Kind:       configv1beta1.ClusterProfileKind,
					Name:       "cp-keep",
					UID:        types.UID("uid-keep"),
				},
			},
		},
	}

	var statusWrites atomic.Int64
	raw := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(cc).
		WithObjects(cc).
		WithInterceptorFuncs(interceptor.Funcs{
			SubResourceUpdate: func(ctx context.Context, cl client.Client, subResourceName string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
				statusWrites.Add(1)
				return cl.SubResource(subResourceName).Update(ctx, obj, opts...)
			},
		}).
		Build()
	c := &comparableClient{Client: raw}
	SetClusterConfigurationAPIReader(c, c)
	defer SetClusterConfigurationAPIReader(nil, nil)

	ccKey := types.NamespacedName{Namespace: "default", Name: "capi--cluster2"}
	// Schedule one owned profile (cp-keep) and one unowned/deleted profile (cp-deleted).
	if !ScheduleClusterConfigurationProfileSection(c, ccKey, configv1beta1.ClusterProfileKind, "cp-keep", types.UID("uid-keep")) {
		t.Fatalf("expected schedule to succeed for cp-keep")
	}
	if !ScheduleClusterConfigurationProfileSection(c, ccKey, configv1beta1.ClusterProfileKind, "cp-deleted", types.UID("uid-deleted")) {
		t.Fatalf("expected schedule to succeed for cp-deleted")
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && statusWrites.Load() < 1 {
		time.Sleep(25 * time.Millisecond)
	}
	if got := statusWrites.Load(); got != 1 {
		t.Fatalf("expected 1 coalesced flush write, got %d", got)
	}

	current := &configv1beta1.ClusterConfiguration{}
	if err := c.Get(context.Background(), ccKey, current); err != nil {
		t.Fatalf("get cc: %v", err)
	}
	if len(current.Status.ClusterProfileResources) != 1 ||
		current.Status.ClusterProfileResources[0].ClusterProfileName != "cp-keep" {
		t.Fatalf("expected only cp-keep in status (cp-deleted must not be resurrected), got %+v",
			current.Status.ClusterProfileResources)
	}
}

type shallowInformerClient struct {
	client.Client
	cached *configv1beta1.ClusterConfiguration
}

func (s *shallowInformerClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if cc, ok := obj.(*configv1beta1.ClusterConfiguration); ok && s.cached != nil &&
		key.Namespace == s.cached.Namespace && key.Name == s.cached.Name {
		// Emulate controller-runtime CacheReader with UnsafeDisableDeepCopy: shallow struct copy
		// sharing slices/maps with s.cached.
		*cc = *s.cached
		return nil
	}
	return s.Client.Get(ctx, key, obj, opts...)
}

func TestUnsafeDisableDeepCopyNoInPlaceMutationOnEqualRV(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := configv1beta1.AddToScheme(scheme); err != nil {
		t.Fatalf("add scheme: %v", err)
	}

	ccKey := types.NamespacedName{Namespace: "ns-shallow", Name: "capi--c1"}
	initial := &configv1beta1.ClusterConfiguration{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:       ccKey.Namespace,
			Name:            ccKey.Name,
			ResourceVersion: "42",
		},
		Status: configv1beta1.ClusterConfigurationStatus{
			ClusterProfileResources: []configv1beta1.ClusterProfileResource{
				{
					ClusterProfileName: "cp1",
					Features: []configv1beta1.Feature{
						{
							FeatureID: libsveltosv1beta1.FeatureResources,
							Resources: []configv1beta1.DeployedResource{
								{Name: "cm-orig", Namespace: "default", Kind: "ConfigMap", Version: "v1"},
							},
						},
					},
				},
			},
		},
	}

	baseClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&configv1beta1.ClusterConfiguration{}).
		WithObjects(initial.DeepCopy()).
		Build()

	cachedCopy := initial.DeepCopy()
	sc := &shallowInformerClient{Client: baseClient, cached: cachedCopy}

	// Pre-populate write-through cache at equal RV ("42") so resolveCachedClusterConfiguration
	// hits the cachedRV == curRV branch.
	RecordClusterConfiguration(sc, initial.DeepCopy())

	profileRef := &corev1.ObjectReference{
		Kind: configv1beta1.ClusterProfileKind,
		Name: "cp1",
		UID:  "uid-1",
	}
	newRes := []configv1beta1.DeployedResource{
		{Name: "cm-updated", Namespace: "default", Kind: "ConfigMap", Version: "v1"},
	}

	_, _, err := UpdateClusterConfigurationReturningPrev(
		context.Background(), sc, false, false, false,
		ccKey.Namespace, "c1", libsveltosv1beta1.ClusterTypeCapi,
		profileRef, libsveltosv1beta1.FeatureResources, newRes, nil,
	)
	if err != nil {
		t.Fatalf("UpdateClusterConfigurationReturningPrev: %v", err)
	}

	// The informer's cachedCopy must remain untouched!
	if got := cachedCopy.Status.ClusterProfileResources[0].Features[0].Resources[0].Name; got != "cm-orig" {
		t.Fatalf("informer-cached ClusterConfiguration was mutated in place: got %q, want cm-orig", got)
	}
}
