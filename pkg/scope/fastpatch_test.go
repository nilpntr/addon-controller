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

package scope

import (
	"context"
	"encoding/json"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	configv1beta1 "github.com/projectsveltos/addon-controller/api/v1beta1"
	libsveltosv1beta1 "github.com/projectsveltos/libsveltos/api/v1beta1"
)

func TestFastPatcherMainAndStatusPatchIsStatusOnlyAndPreservesConcurrentWorkerFields(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := configv1beta1.AddToScheme(scheme); err != nil {
		t.Fatalf("AddToScheme: %v", err)
	}

	initial := &configv1beta1.ClusterSummary{
		ObjectMeta: metav1.ObjectMeta{
			Name:            "cs-1",
			Namespace:       "default",
			ResourceVersion: "10",
		},
		Spec: configv1beta1.ClusterSummarySpec{
			ClusterNamespace: "default",
			ClusterName:      "c1",
			ClusterType:      libsveltosv1beta1.ClusterTypeSveltos,
		},
	}

	var capturedStatusPatch []byte
	statusPatchCount := 0

	baseClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&configv1beta1.ClusterSummary{}).
		WithObjects(initial.DeepCopy()).
		WithInterceptorFuncs(interceptor.Funcs{
			SubResourcePatch: func(ctx context.Context, cl client.Client, subResourceName string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
				if subResourceName == "status" {
					statusPatchCount++
					raw, err := patch.Data(obj)
					if err != nil {
						return err
					}
					capturedStatusPatch = append([]byte(nil), raw...)
				}
				return cl.SubResource(subResourceName).Patch(ctx, obj, patch, opts...)
			},
		}).
		Build()

	// Fetch live copy from fake client to get its initial RV.
	cs := &configv1beta1.ClusterSummary{}
	if err := baseClient.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "cs-1"}, cs); err != nil {
		t.Fatalf("Get: %v", err)
	}

	fp := newFastPatcher(cs, baseClient)

	// Simulate a concurrent worker writing DeployedGVKs to status on the server
	// before this reconciler calls Patch (changing both finalizers AND FeatureSummaries).
	serverCopy := &configv1beta1.ClusterSummary{}
	if err := baseClient.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "cs-1"}, serverCopy); err != nil {
		t.Fatalf("Get serverCopy: %v", err)
	}
	serverCopy.Status.DeployedGVKs = []libsveltosv1beta1.FeatureDeploymentInfo{
		{
			FeatureID: libsveltosv1beta1.FeatureResources,
			DeployedGroupVersionKind: []string{
				"ConfigMap.v1.",
			},
		},
	}
	if err := baseClient.Status().Update(context.Background(), serverCopy); err != nil {
		t.Fatalf("worker Status().Update: %v", err)
	}

	// Now reconciler mutates BOTH metadata (finalizer) AND status (FeatureSummaries).
	cs.Finalizers = []string{configv1beta1.ClusterSummaryFinalizer}
	cs.Status.FeatureSummaries = []configv1beta1.FeatureSummary{
		{
			FeatureID: libsveltosv1beta1.FeatureResources,
			Status:    libsveltosv1beta1.FeatureStatusProvisioned,
		},
	}

	// Refresh cs RV to simulate main patch succeeding (or main patch happens before worker RV bump);
	// here let's ensure main patch succeeds by matching server RV for the optimistic lock on main,
	// while still keeping DeployedGVKs absent from fp.before and cs.Status!
	fresh := &configv1beta1.ClusterSummary{}
	if err := baseClient.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "cs-1"}, fresh); err != nil {
		t.Fatalf("Get fresh: %v", err)
	}
	fp.before.SetResourceVersion(fresh.GetResourceVersion())
	cs.SetResourceVersion(fresh.GetResourceVersion())

	if err := fp.Patch(context.Background(), cs); err != nil {
		t.Fatalf("fp.Patch failed: %v", err)
	}

	if statusPatchCount != 1 {
		t.Fatalf("expected 1 status patch, got %d", statusPatchCount)
	}

	var patchDoc map[string]any
	if err := json.Unmarshal(capturedStatusPatch, &patchDoc); err != nil {
		t.Fatalf("unmarshal status patch %q: %v", string(capturedStatusPatch), err)
	}
	if _, hasMeta := patchDoc["metadata"]; hasMeta {
		t.Fatalf("status patch must not leak metadata (resourceVersion/finalizers): %s", string(capturedStatusPatch))
	}
	if _, hasSpec := patchDoc["spec"]; hasSpec {
		t.Fatalf("status patch must not leak spec: %s", string(capturedStatusPatch))
	}
	statusMap, ok := patchDoc["status"].(map[string]any)
	if !ok {
		t.Fatalf("status patch missing status object: %s", string(capturedStatusPatch))
	}
	if _, hasGVKs := statusMap["deployedGVKs"]; hasGVKs {
		t.Fatalf("status patch must not touch untouched worker field deployedGVKs: %s", string(capturedStatusPatch))
	}

	// Verify the server object preserved BOTH the worker's DeployedGVKs and the reconciler's FeatureSummaries + Finalizer.
	final := &configv1beta1.ClusterSummary{}
	if err := baseClient.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "cs-1"}, final); err != nil {
		t.Fatalf("Get final: %v", err)
	}
	if len(final.Finalizers) != 1 || final.Finalizers[0] != configv1beta1.ClusterSummaryFinalizer {
		t.Fatalf("expected finalizer persisted, got %v", final.Finalizers)
	}
	if len(final.Status.FeatureSummaries) != 1 || final.Status.FeatureSummaries[0].Status != libsveltosv1beta1.FeatureStatusProvisioned {
		t.Fatalf("expected FeatureSummaries persisted, got %+v", final.Status.FeatureSummaries)
	}
	if len(final.Status.DeployedGVKs) != 1 || len(final.Status.DeployedGVKs[0].DeployedGroupVersionKind) != 1 {
		t.Fatalf("expected worker DeployedGVKs preserved, got %+v", final.Status.DeployedGVKs)
	}
}
