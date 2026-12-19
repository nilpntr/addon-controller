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

package controllers

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/base64"
	"os"
	"reflect"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	"k8s.io/klog/v2/textlogger"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	configv1beta1 "github.com/projectsveltos/addon-controller/api/v1beta1"
	"github.com/projectsveltos/addon-controller/pkg/k8scache"
	libsveltosv1beta1 "github.com/projectsveltos/libsveltos/api/v1beta1"
	"github.com/projectsveltos/libsveltos/lib/deployer"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/rest"
	"net/http"
	"sync/atomic"
)

// TestOptimisticSSAResourceVersionGuard verifies against a real kube-apiserver that
// Server-Side Apply with metadata.resourceVersion set enforces optimistic locking on
// external modifications and delete+recreate takeovers while cleanly recreating an
// externally deleted object with a fresh UID.
func TestOptimisticSSAResourceVersionGuard(t *testing.T) {
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Skip("KUBEBUILDER_ASSETS not set")
	}

	env := &envtest.Environment{}
	cfg, err := env.Start()
	if err != nil {
		t.Fatalf("failed to start envtest: %v", err)
	}
	defer func() { _ = env.Stop() }()

	dyn, err := dynamic.NewForConfig(cfg)
	if err != nil {
		t.Fatalf("failed to create dynamic client: %v", err)
	}
	dr := dyn.Resource(schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}).Namespace("default")
	ctx := context.Background()
	force := true
	opts := metav1.PatchOptions{FieldManager: "application/apply-patch", Force: &force}

	makeCM := func(owner, val, rv string) []byte {
		u := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "v1",
			"kind":       "ConfigMap",
			"metadata": map[string]any{
				"name":      "ssa-rv-probe",
				"namespace": "default",
				"annotations": map[string]any{
					"owner": owner,
				},
			},
			"data": map[string]any{"k": val},
		}}
		if rv != "" {
			u.SetResourceVersion(rv)
		}
		b, encErr := runtime.Encode(unstructured.UnstructuredJSONScheme, u)
		if encErr != nil {
			t.Fatalf("encode failed: %v", encErr)
		}
		return b
	}

	// 1. Initial apply creates the ConfigMap and returns uid1/rv1.
	obj1, err := dr.Patch(ctx, "ssa-rv-probe", types.ApplyPatchType, makeCM("profile-a", "v1", ""), opts)
	if err != nil {
		t.Fatalf("initial SSA create failed: %v", err)
	}
	rv1 := obj1.GetResourceVersion()
	uid1 := obj1.GetUID()
	if rv1 == "" || uid1 == "" {
		t.Fatalf("expected non-empty RV and UID")
	}

	// 2. Apply with matching rv1 succeeds in 1 RTT, preserves UID, and advances to rv2.
	obj2, err := dr.Patch(ctx, "ssa-rv-probe", types.ApplyPatchType, makeCM("profile-a", "v2", rv1), opts)
	if err != nil {
		t.Fatalf("SSA with matching rv1 failed: %v", err)
	}
	rv2 := obj2.GetResourceVersion()
	if rv2 == "" || rv2 == rv1 || obj2.GetUID() != uid1 {
		t.Fatalf("expected updated RV with same UID, got rv1=%s rv2=%s uid1=%s uid2=%s", rv1, rv2, uid1, obj2.GetUID())
	}

	// 3. External actor modifies the ConfigMap (e.g. profile-b takes ownership).
	ext := obj2.DeepCopy()
	ext.SetAnnotations(map[string]string{"owner": "profile-b"})
	if _, err = dr.Update(ctx, ext, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("external update failed: %v", err)
	}

	// 4. Stale SSA carrying rv2 MUST fail with 409 Conflict and MUST NOT overwrite profile-b.
	_, err = dr.Patch(ctx, "ssa-rv-probe", types.ApplyPatchType, makeCM("profile-a", "v3", rv2), opts)
	if !apierrors.IsConflict(err) {
		t.Fatalf("expected 409 Conflict for stale RV on modified object, got: %v", err)
	}
	check, err := dr.Get(ctx, "ssa-rv-probe", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get failed: %v", err)
	}
	if got := check.GetAnnotations()["owner"]; got != "profile-b" {
		t.Fatalf("stale SSA clobbered external owner! got=%q want=profile-b", got)
	}

	// 5. External actor deletes and recreates the ConfigMap under profile-c; stale SSA carrying
	// previous rv MUST fail with 409 Conflict and MUST NOT overwrite profile-c.
	rv3 := check.GetResourceVersion()
	if err = dr.Delete(ctx, "ssa-rv-probe", metav1.DeleteOptions{}); err != nil {
		t.Fatalf("delete failed: %v", err)
	}
	if _, err = dr.Patch(ctx, "ssa-rv-probe", types.ApplyPatchType, makeCM("profile-c", "vc", ""), opts); err != nil {
		t.Fatalf("recreate by profile-c failed: %v", err)
	}
	_, err = dr.Patch(ctx, "ssa-rv-probe", types.ApplyPatchType, makeCM("profile-a", "v4", rv3), opts)
	if !apierrors.IsConflict(err) {
		t.Fatalf("expected 409 Conflict after delete+recreate by profile-c, got: %v", err)
	}
	check2, err := dr.Get(ctx, "ssa-rv-probe", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get after delete+recreate failed: %v", err)
	}
	if got := check2.GetAnnotations()["owner"]; got != "profile-c" {
		t.Fatalf("stale SSA clobbered profile-c! got=%q want=profile-c", got)
	}

	// 6. External delete with no replacement: SSA recreates with a brand-new UID.
	rv4 := check2.GetResourceVersion()
	uid4 := check2.GetUID()
	if err = dr.Delete(ctx, "ssa-rv-probe", metav1.DeleteOptions{}); err != nil {
		t.Fatalf("delete 2 failed: %v", err)
	}
	recreated, err := dr.Patch(ctx, "ssa-rv-probe", types.ApplyPatchType, makeCM("profile-a", "v5", rv4), opts)
	if err != nil {
		t.Fatalf("expected SSA to recreate deleted object cleanly, got: %v", err)
	}
	if recreated.GetUID() == uid4 {
		t.Fatalf("expected fresh UID on recreation, got same UID %s", uid4)
	}
}

func TestParseUnstructuredSectionParity(t *testing.T) {
	logger := textlogger.NewLogger(textlogger.NewConfig())
	cases := []struct {
		name    string
		section string
		wantErr bool
	}{
		{
			name:    "empty and comments",
			section: "# just a comment\n\n   # another comment\n",
		},
		{
			name: "single yaml configmap",
			section: `apiVersion: v1
kind: ConfigMap
metadata:
  name: cm1
  namespace: default
data:
  a: "1"
`,
		},
		{
			name: "multi-doc yaml with empty doc",
			section: `apiVersion: v1
kind: ConfigMap
metadata:
  name: cm1
  namespace: default
---
# empty doc
---
apiVersion: v1
kind: ConfigMap
metadata:
  name: cm2
  namespace: default
data:
  b: "2"
`,
		},
		{
			name:    "json document",
			section: `{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"json-cm","namespace":"default"},"data":{"k":"v"}}`,
		},
		{
			name: "yaml string array",
			section: `- |
  apiVersion: v1
  kind: ConfigMap
  metadata:
    name: arr-cm-1
    namespace: default
- |
  apiVersion: v1
  kind: ConfigMap
  metadata:
    name: arr-cm-2
    namespace: default
`,
		},
		{
			name:    "invalid yaml",
			section: ":\n  - : [invalid",
			wantErr: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, gotErr := parseUnstructuredSection(tc.section, logger)
			want, wantErr := deployer.GetUnstructured([]byte(tc.section), logger)
			if tc.wantErr {
				if gotErr == nil {
					t.Fatalf("expected error, got nil (parsed %d objects)", len(got))
				}
				return
			}
			if gotErr != nil || wantErr != nil {
				t.Fatalf("unexpected error: gotErr=%v wantErr=%v", gotErr, wantErr)
			}
			if len(got) != len(want) {
				t.Fatalf("len mismatch: got %d want %d", len(got), len(want))
			}
			for i := range want {
				if !reflect.DeepEqual(got[i].Object, want[i].Object) {
					t.Fatalf("doc %d mismatch:\ngot:  %#v\nwant: %#v", i, got[i].Object, want[i].Object)
				}
			}
		})
	}
}

func TestHelmReleaseInfoCacheIsolationAndEviction(t *testing.T) {
	resetHelmReleaseInfoCache()
	defer resetHelmReleaseInfoCache()

	var clusterA [32]byte
	clusterA[0] = 1
	key := helmReleaseCacheKey{ //nolint:gosec // test fixture name, not a credential
		clusterID:   clusterA,
		namespace:   "default",
		releaseName: "my-rel",
		secretName:  "sh.helm.release.v1.my-rel.v1",
		secretUID:   "uid-1",
		secretRV:    "100",
	}
	orig := &releaseInfo{
		ReleaseName:      "my-rel",
		ReleaseNamespace: "default",
		Revision:         "1",
		Status:           "deployed",
		ChartVersion:     "1.2.3",
		ReleaseLabels:    map[string]string{"owner": "helm"},
		Values: map[string]interface{}{
			"replicas": 3, // int scalar (non-JSON-float) must not panic
			"nested":   map[string]interface{}{"k": "v"},
			"list":     []interface{}{1, "two"},
		},
		FullValues: map[string]interface{}{"replicas": 3},
	}

	storeCachedHelmReleaseInfo(key, orig)
	// Mutating orig after store must not affect cached copy.
	orig.ReleaseLabels["owner"] = "mutated"
	orig.Values["nested"].(map[string]interface{})["k"] = "mutated"

	got, hit := lookupCachedHelmReleaseInfo(key)
	if !hit || got == nil {
		t.Fatalf("expected cache hit")
	}
	if got.ReleaseLabels["owner"] != "helm" {
		t.Fatalf("label leaked mutation: %q", got.ReleaseLabels["owner"])
	}
	if got.Values["nested"].(map[string]interface{})["k"] != "v" {
		t.Fatalf("nested map leaked mutation: %#v", got.Values)
	}

	// Bumped RV must miss, and storing the new RV must immediately evict the superseded RV.
	key2 := key
	key2.secretRV = "101"
	if _, hit2 := lookupCachedHelmReleaseInfo(key2); hit2 {
		t.Fatalf("expected cache miss on bumped RV")
	}
	storeCachedHelmReleaseInfo(key2, got)
	if _, hitOld := lookupCachedHelmReleaseInfo(key); hitOld {
		t.Fatalf("expected superseded RV to be evicted when newer RV is stored")
	}

	// Empty namespace or invalid release name must bypass metadata fast path.
	if _, _, ok, notFound := latestHelmReleaseSecretMeta(context.Background(), &k8scache.Entry{}, "", "my-rel"); ok || notFound {
		t.Fatalf("empty namespace must bypass metadata fast path")
	}
	if _, _, ok, notFound := latestHelmReleaseSecretMeta(context.Background(), &k8scache.Entry{}, "default", "Invalid_Name"); ok || notFound {
		t.Fatalf("invalid release name must bypass metadata fast path")
	}
}

type countingTransport struct {
	base    http.RoundTripper
	getCM   atomic.Int64
	patchCM atomic.Int64
}

func (t *countingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.URL.Path == "/api/v1/namespaces/default/configmaps/fast-ssa-cm" {
		switch req.Method {
		case http.MethodGet:
			t.getCM.Add(1)
		case http.MethodPatch:
			t.patchCM.Add(1)
		}
	}
	return t.base.RoundTrip(req)
}

// TestDeployUnstructuredOptimisticSSAFastPath exercises applyOne's 1-RTT optimistic SSA
// fast path end-to-end against a real kube-apiserver:
// 1. Cold deploy populates AppliedObjectState (1 GET + 1 PATCH).
// 2. Steady-state update for same owner+ref takes 1-RTT fast path (0 GETs + 1 PATCH).
// 3. DryRun never mutates or reads AppliedObjectState.
// 4. Different owner or ref bypasses fast path (calls CanDeployResource and detects conflict).
// 5. External edit triggers 409 -> clean fallback + cooldown (next deploy skips 1-RTT attempt).
func TestDeployUnstructuredOptimisticSSAFastPath(t *testing.T) {
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Skip("KUBEBUILDER_ASSETS not set")
	}

	env := &envtest.Environment{}
	baseCfg, err := env.Start()
	if err != nil {
		t.Fatalf("failed to start envtest: %v", err)
	}
	defer func() { _ = env.Stop() }()

	counter := &countingTransport{}
	cfg := rest.CopyConfig(baseCfg)
	cfg.WrapTransport = func(rt http.RoundTripper) http.RoundTripper {
		counter.base = rt
		return counter
	}
	k8scache.Default().Invalidate(cfg)
	defer k8scache.Default().Invalidate(cfg)

	entry, err := k8scache.Default().Get(cfg)
	if err != nil {
		t.Fatalf("k8scache.Get: %v", err)
	}
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = configv1beta1.AddToScheme(scheme)
	destClient, err := entry.GetControllerClient(scheme)
	if err != nil {
		t.Fatalf("GetControllerClient: %v", err)
	}

	logger := textlogger.NewLogger(textlogger.NewConfig())
	ctx := context.Background()

	profileA := &configv1beta1.ClusterProfile{
		TypeMeta:   metav1.TypeMeta{APIVersion: configv1beta1.GroupVersion.String(), Kind: configv1beta1.ClusterProfileKind},
		ObjectMeta: metav1.ObjectMeta{Name: "prof-a", UID: types.UID("uid-prof-a")},
		Spec:       configv1beta1.Spec{Tier: 100},
	}
	profileB := &configv1beta1.ClusterProfile{
		TypeMeta:   metav1.TypeMeta{APIVersion: configv1beta1.GroupVersion.String(), Kind: configv1beta1.ClusterProfileKind},
		ObjectMeta: metav1.ObjectMeta{Name: "prof-b", UID: types.UID("uid-prof-b")},
		Spec:       configv1beta1.Spec{Tier: 100},
	}
	origMgmtClient := managementClusterClient
	managementClusterClient = fake.NewClientBuilder().WithScheme(scheme).WithObjects(profileA, profileB).Build()
	defer func() { managementClusterClient = origMgmtClient }()

	ref1 := &corev1.ObjectReference{Kind: "ConfigMap", Namespace: "default", Name: "src-1"}
	ref2 := &corev1.ObjectReference{Kind: "ConfigMap", Namespace: "default", Name: "src-2"}
	csA := &configv1beta1.ClusterSummary{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "default",
			Name:      "cs-a",
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: configv1beta1.GroupVersion.String(),
				Kind:       configv1beta1.ClusterProfileKind,
				Name:       profileA.Name,
				UID:        profileA.UID,
			}},
		},
		Spec: configv1beta1.ClusterSummarySpec{
			ClusterNamespace: "default",
			ClusterName:      "c1",
			ClusterType:      libsveltosv1beta1.ClusterTypeCapi,
			ClusterProfileSpec: configv1beta1.Spec{
				SyncMode: configv1beta1.SyncModeContinuous,
			},
		},
	}
	csB := csA.DeepCopy()
	csB.Name = "cs-b"
	csB.OwnerReferences = []metav1.OwnerReference{{
		APIVersion: configv1beta1.GroupVersion.String(),
		Kind:       configv1beta1.ClusterProfileKind,
		Name:       profileB.Name,
		UID:        profileB.UID,
	}}

	makeObj := func(val string) []*unstructured.Unstructured {
		return []*unstructured.Unstructured{{Object: map[string]any{
			"apiVersion": "v1",
			"kind":       "ConfigMap",
			"metadata": map[string]any{
				"name":      "fast-ssa-cm",
				"namespace": "default",
			},
			"data": map[string]any{"v": val},
		}}}
	}

	// 1. Cold deploy: slow path (1 GET + 1 PATCH) populates appliedStates.
	reps, err := deployUnstructured(ctx, false, cfg, destClient, makeObj("v1"), ref1,
		100, false, false, libsveltosv1beta1.FeatureResources, csA, nil, logger)
	if err != nil || len(reps) != 1 {
		t.Fatalf("cold deploy failed: reps=%d err=%v", len(reps), err)
	}
	if counter.getCM.Load() != 1 || counter.patchCM.Load() != 1 {
		t.Fatalf("expected 1 GET + 1 PATCH on cold deploy, got GET=%d PATCH=%d", counter.getCM.Load(), counter.patchCM.Load())
	}

	// 2. Steady-state update by same owner+ref: 1-RTT fast path (0 additional GETs + 1 PATCH)!
	counter.getCM.Store(0)
	counter.patchCM.Store(0)
	reps, err = deployUnstructured(ctx, false, cfg, destClient, makeObj("v2"), ref1,
		100, false, false, libsveltosv1beta1.FeatureResources, csA, nil, logger)
	if err != nil || len(reps) != 1 || reps[0].Action != string(libsveltosv1beta1.UpdateResourceAction) {
		t.Fatalf("fast-path deploy failed: reps=%+v err=%v", reps, err)
	}
	if counter.getCM.Load() != 0 || counter.patchCM.Load() != 1 {
		t.Fatalf("expected 0 GET + 1 PATCH on optimistic SSA hit, got GET=%d PATCH=%d", counter.getCM.Load(), counter.patchCM.Load())
	}

	// 3. DryRun must bypass fast path and must not alter appliedStates.
	csDry := csA.DeepCopy()
	csDry.Spec.ClusterProfileSpec.SyncMode = configv1beta1.SyncModeDryRun
	counter.getCM.Store(0)
	_, err = deployUnstructured(ctx, false, cfg, destClient, makeObj("v-dry"), ref1,
		100, false, false, libsveltosv1beta1.FeatureResources, csDry, nil, logger)
	if err != nil {
		t.Fatalf("dryrun failed: %v", err)
	}
	if counter.getCM.Load() == 0 {
		t.Fatalf("expected DryRun to bypass fast path and issue GET")
	}

	// 4. Different ref or different owner must bypass fast path and report ConflictError.
	counter.getCM.Store(0)
	_, err = deployUnstructured(ctx, false, cfg, destClient, makeObj("v-ref2"), ref2,
		100, false, false, libsveltosv1beta1.FeatureResources, csA, nil, logger)
	if err == nil {
		t.Fatalf("expected conflict error for different ref2")
	}
	_, err = deployUnstructured(ctx, false, cfg, destClient, makeObj("v-profB"), ref1,
		100, false, false, libsveltosv1beta1.FeatureResources, csB, nil, logger)
	if err == nil {
		t.Fatalf("expected conflict error for different owner prof-b")
	}

	// 5. External modification bumps RV -> fast path gets 409, falls back cleanly, and sets cooldown.
	dr := entry.Dynamic.Resource(schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}).Namespace("default")
	liveObj, err := dr.Get(ctx, "fast-ssa-cm", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get live cm: %v", err)
	}
	liveObj.Object["data"] = map[string]any{"v": "external-edit"}
	if _, err = dr.Update(ctx, liveObj, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("external update: %v", err)
	}
	counter.getCM.Store(0)
	counter.patchCM.Store(0)
	reps, err = deployUnstructured(ctx, false, cfg, destClient, makeObj("v3"), ref1,
		100, false, false, libsveltosv1beta1.FeatureResources, csA, nil, logger)
	if err != nil || len(reps) != 1 {
		t.Fatalf("fallback after 409 failed: reps=%+v err=%v", reps, err)
	}
	if counter.getCM.Load() != 1 || counter.patchCM.Load() != 2 {
		t.Fatalf("expected 1 GET + 2 PATCH (1 stale 409 + 1 fallback) after external edit, got GET=%d PATCH=%d",
			counter.getCM.Load(), counter.patchCM.Load())
	}
	stateKey := k8scache.AppliedObjectKey{
		GVK:       schema.GroupVersionKind{Version: "v1", Kind: "ConfigMap"},
		Namespace: "default",
		Name:      "fast-ssa-cm",
	}
	if !entry.IsAppliedCoolingDown(stateKey) {
		t.Fatalf("expected optimistic SSA cooldown to be active after 409")
	}
}

func TestDecodeHelmReleaseSecretAndDriftCache(t *testing.T) {
	payloadJSON := `{"name":"demo","version":3,"namespace":"default","info":{"status":"deployed"},"config":{"replicas":3,"nested":{"b":"user"}},"chart":{"metadata":{"name":"demo-chart","version":"1.2.3","appVersion":"4.5.6","icon":"https://example.com/icon.png"},"values":{"replicas":1,"nested":{"a":"chart"}},"templates":[{"name":"templates/cm.yaml","data":"Ymln"}]},"manifest":"apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: cm1\n"}`

	// 1. Gzipped + base64 (standard Helm v3/v4 storage format).
	var gzBuf bytes.Buffer
	zw := gzip.NewWriter(&gzBuf)
	if _, err := zw.Write([]byte(payloadJSON)); err != nil {
		t.Fatalf("gzip write: %v", err)
	}
	if err := zw.Close(); err != nil {
		t.Fatalf("gzip close: %v", err)
	}
	gzSecret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "sh.helm.release.v1.demo.v3",
			Labels: map[string]string{"owner": "helm", "name": "demo", "version": "3", "app": "demo-user"},
		},
		Data: map[string][]byte{
			"release": []byte(base64.StdEncoding.EncodeToString(gzBuf.Bytes())),
		},
	}
	rel, err := decodeHelmReleaseSecret(gzSecret)
	if err != nil {
		t.Fatalf("decode gzipped secret: %v", err)
	}
	if rel.Name != "demo" || rel.Version != 3 || rel.Labels["app"] != "demo-user" {
		t.Fatalf("unexpected decoded gzip release: %+v", rel)
	}
	if _, hasSys := rel.Labels["owner"]; hasSys {
		t.Fatalf("expected Helm system label 'owner' to be stripped, got %+v", rel.Labels)
	}

	// 1b. Streaming summary decoder must match releaseToReleaseInfo identically while skipping Manifest/Templates/Files.
	wantInfo := releaseToReleaseInfo(rel)
	gotInfo, gotName, gotVer, sumErr := decodeHelmReleaseSummary(gzSecret)
	if sumErr != nil {
		t.Fatalf("decodeHelmReleaseSummary(gz): %v", sumErr)
	}
	if gotName != "demo" || gotVer != 3 ||
		gotInfo.ReleaseName != wantInfo.ReleaseName ||
		gotInfo.ReleaseNamespace != wantInfo.ReleaseNamespace ||
		gotInfo.Revision != wantInfo.Revision ||
		gotInfo.Status != wantInfo.Status ||
		gotInfo.Chart != wantInfo.Chart ||
		gotInfo.ChartVersion != wantInfo.ChartVersion ||
		gotInfo.AppVersion != wantInfo.AppVersion ||
		gotInfo.Icon != wantInfo.Icon ||
		gotInfo.FullValues["replicas"] != wantInfo.FullValues["replicas"] ||
		gotInfo.ReleaseLabels["app"] != "demo-user" {
		t.Fatalf("summary mismatch: got=%+v want=%+v", gotInfo, wantInfo)
	}
	if _, hasSys := gotInfo.ReleaseLabels["owner"]; hasSys {
		t.Fatalf("expected summary to strip Helm system label 'owner', got %+v", gotInfo.ReleaseLabels)
	}

	// 2. Uncompressed base64 (legacy Helm storage format).
	plainSecret := &corev1.Secret{
		Data: map[string][]byte{
			"release": []byte(base64.StdEncoding.EncodeToString([]byte(payloadJSON))),
		},
	}
	rel2, err := decodeHelmReleaseSecret(plainSecret)
	if err != nil || rel2.Version != 3 {
		t.Fatalf("decode uncompressed secret failed: rel=%+v err=%v", rel2, err)
	}
	if sumPlain, _, plainVer, pErr := decodeHelmReleaseSummary(plainSecret); pErr != nil || plainVer != 3 || sumPlain.Chart != "demo-chart" {
		t.Fatalf("decodeHelmReleaseSummary(plain) failed: info=%+v ver=%d err=%v", sumPlain, plainVer, pErr)
	}

	// 3. Corrupt payload or missing info section must return an error so callers fall back cleanly.
	if _, err := decodeHelmReleaseSecret(&corev1.Secret{Data: map[string][]byte{"release": []byte("!!!not-b64!!!")}}); err == nil {
		t.Fatalf("expected error on corrupt release secret")
	}
	noInfoSecret := &corev1.Secret{
		Data: map[string][]byte{"release": []byte(base64.StdEncoding.EncodeToString([]byte(`{"name":"demo","version":3}`)))},
	}
	if _, err := decodeHelmReleaseSecret(noInfoSecret); err == nil {
		t.Fatalf("expected error on release secret missing info section")
	}
	if _, _, _, err := decodeHelmReleaseSummary(noInfoSecret); err == nil {
		t.Fatalf("expected summary error on release secret missing info section")
	}
	trailingSecret := &corev1.Secret{
		Data: map[string][]byte{"release": []byte(base64.StdEncoding.EncodeToString([]byte(payloadJSON + `{"extra":1}`)))},
	}
	if _, err := decodeHelmReleaseSecret(trailingSecret); err == nil {
		t.Fatalf("expected error on trailing JSON value in release payload")
	}
	if _, _, _, err := decodeHelmReleaseSummary(trailingSecret); err == nil {
		t.Fatalf("expected summary error on trailing JSON value in release payload")
	}

	// 3b. Oversized gzip payload must fail closed with errHelmReleaseTooLarge.
	var bombBuf bytes.Buffer
	bw := gzip.NewWriter(&bombBuf)
	zeros := make([]byte, 1<<20)
	for i := 0; i < 33; i++ {
		if _, err := bw.Write(zeros); err != nil {
			t.Fatalf("bomb write: %v", err)
		}
	}
	if err := bw.Close(); err != nil {
		t.Fatalf("bomb close: %v", err)
	}
	bombSecret := &corev1.Secret{
		Data: map[string][]byte{"release": []byte(base64.StdEncoding.EncodeToString(bombBuf.Bytes()))},
	}
	if _, err := decodeHelmReleaseSecret(bombSecret); err != errHelmReleaseTooLarge {
		t.Fatalf("expected errHelmReleaseTooLarge for >32MiB gzip payload, got: %v", err)
	}
	if _, _, _, err := decodeHelmReleaseSummary(bombSecret); err != errHelmReleaseTooLarge {
		t.Fatalf("expected summary errHelmReleaseTooLarge for >32MiB gzip payload, got: %v", err)
	}

	// 3c. Oversized valid-JSON gzip payload must also fail closed with errHelmReleaseTooLarge.
	var jsonBombBuf bytes.Buffer
	jbw := gzip.NewWriter(&jsonBombBuf)
	_, _ = jbw.Write([]byte(`{"name":"demo","version":3,"info":{"status":"deployed"},"manifest":"`))
	as := bytes.Repeat([]byte("a"), 1<<20)
	for i := 0; i < 33; i++ {
		_, _ = jbw.Write(as)
	}
	_, _ = jbw.Write([]byte(`"}`))
	if err := jbw.Close(); err != nil {
		t.Fatalf("json bomb close: %v", err)
	}
	jsonBombSecret := &corev1.Secret{
		Data: map[string][]byte{"release": []byte(base64.StdEncoding.EncodeToString(jsonBombBuf.Bytes()))},
	}
	if _, _, _, err := decodeHelmReleaseSummary(jsonBombSecret); err != errHelmReleaseTooLarge {
		t.Fatalf("expected summary errHelmReleaseTooLarge for >32MiB valid-JSON gzip payload, got: %v", err)
	}

	// 4. Drift resources LRU cache isolation & superseded-RV eviction.
	var cid [32]byte
	cid[0] = 7
	k1 := helmDriftCacheKey{ //nolint:gosec // test fixture name
		clusterID: cid, namespace: "default", releaseName: "demo",
		secretName: "sh.helm.release.v1.demo.v3", secretUID: "u1", secretRV: "10",
	}
	storeCachedHelmDriftResources(k1, []libsveltosv1beta1.ResourceSummaryResource{{Kind: "ConfigMap", Name: "cm1"}})
	got, hit := lookupCachedHelmDriftResources(k1)
	if !hit || len(got) != 1 || got[0].Name != "cm1" {
		t.Fatalf("expected drift cache hit, got hit=%v res=%+v", hit, got)
	}
	k2 := k1
	k2.secretRV = "11"
	storeCachedHelmDriftResources(k2, []libsveltosv1beta1.ResourceSummaryResource{{Kind: "ConfigMap", Name: "cm2"}})
	if _, oldHit := lookupCachedHelmDriftResources(k1); oldHit {
		t.Fatalf("expected superseded drift cache RV to be evicted")
	}
}
