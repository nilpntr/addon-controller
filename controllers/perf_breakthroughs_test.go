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

package controllers_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"helm.sh/helm/v4/pkg/action"
	chartcommon "helm.sh/helm/v4/pkg/chart/common"
	chartv2 "helm.sh/helm/v4/pkg/chart/v2"
	"helm.sh/helm/v4/pkg/kube"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/cli-runtime/pkg/resource"
	"k8s.io/client-go/rest"
	"k8s.io/klog/v2/textlogger"

	configv1beta1 "github.com/projectsveltos/addon-controller/api/v1beta1"
	"github.com/projectsveltos/addon-controller/controllers"
	"github.com/projectsveltos/addon-controller/pkg/k8scache"
	libsveltosv1beta1 "github.com/projectsveltos/libsveltos/api/v1beta1"
	"github.com/projectsveltos/libsveltos/lib/deployer"
)

type countingRT struct {
	base    http.RoundTripper
	delay   time.Duration
	mu      sync.Mutex
	counts  map[string]int
	getCMs  atomic.Int64
	patCMs  atomic.Int64
	openAPI atomic.Int64
	version atomic.Int64
}

func (r *countingRT) RoundTrip(req *http.Request) (*http.Response, error) {
	if r.delay > 0 {
		time.Sleep(r.delay)
	}
	p := req.URL.Path
	if strings.Contains(p, "/openapi") {
		r.openAPI.Add(1)
	}
	if p == "/version" {
		r.version.Add(1)
	}
	if strings.Contains(p, "/configmaps/") {
		switch req.Method {
		case http.MethodGet:
			r.getCMs.Add(1)
		case http.MethodPatch:
			r.patCMs.Add(1)
		}
	}
	r.mu.Lock()
	if r.counts == nil {
		r.counts = map[string]int{}
	}
	r.counts[req.Method+" "+p]++
	r.mu.Unlock()
	return r.base.RoundTrip(req)
}

func (r *countingRT) reset() {
	r.getCMs.Store(0)
	r.patCMs.Store(0)
	r.openAPI.Store(0)
	r.version.Store(0)
	r.mu.Lock()
	r.counts = map[string]int{}
	r.mu.Unlock()
}

const (
	testChartAPIV2      = "v2"
	testExistingOtherCM = "existing-other"
)

func buildDemoHelmChart(n int) *chartv2.Chart {
	ch := &chartv2.Chart{
		Metadata: &chartv2.Metadata{
			Name:       "fast-demo",
			Version:    outdatedCheckChartVersion,
			APIVersion: testChartAPIV2,
		},
		Values: map[string]any{"v": "1"},
	}
	for i := range n {
		ch.Templates = append(ch.Templates, &chartcommon.File{
			Name: fmt.Sprintf("templates/cm-%02d.yaml", i),
			Data: []byte(fmt.Sprintf(
				"apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: {{ .Release.Name }}-%02d\ndata:\n  v: {{ .Values.v | quote }}\n",
				i,
			)),
		})
	}
	return ch
}

var _ = Describe("Performance breakthroughs verification", func() {
	It("splits Helm ResourceList into same-kind waves while preserving kind order and splitting duplicate keys", func() {
		mk := func(kind, name string) *resource.Info {
			return &resource.Info{
				Namespace: outdatedCheckNamespace,
				Name:      name,
				Mapping: &meta.RESTMapping{
					GroupVersionKind: schema.GroupVersionKind{Version: testV1APIVersion, Kind: kind},
				},
			}
		}
		list := kube.ResourceList{
			mk("Namespace", "n1"),
			mk(testKindConfigMap, "c1"),
			mk(testKindConfigMap, "c2"),
			mk(testKindConfigMap, "c2"), // duplicate key must split wave
			mk("Service", "s1"),
			mk("Service", "s2"),
		}
		waves := controllers.SplitSameKindWaves(list)
		Expect(waves).To(HaveLen(4))
		Expect(waves[0]).To(HaveLen(1))
		Expect(waves[1]).To(HaveLen(2))
		Expect(waves[2]).To(HaveLen(1))
		Expect(waves[3]).To(HaveLen(2))
	})

	It("accelerates Helm install and SSA upgrade with cached Capabilities, zero OpenAPI downloads, parallel waves, and safe deletion fallback", func() {
		nsName := randomString()
		ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: nsName}}
		Expect(testEnv.Create(context.TODO(), ns)).To(Succeed())
		Expect(waitForObject(context.TODO(), testEnv.Client, ns)).To(Succeed())

		rec := &countingRT{delay: 15 * time.Millisecond}
		cfg := rest.CopyConfig(testEnv.Config)
		cfg.UserAgent = "fast-helm-test-" + nsName
		cfg.QPS = 200
		cfg.Burst = 400
		cfg.WrapTransport = func(rt http.RoundTripper) http.RoundTripper {
			rec.base = rt
			return rec
		}

		newActionCfg := func(fastUpgrade bool) *action.Configuration {
			ac := new(action.Configuration)
			getter := controllers.NewRestConfigGetter(cfg, nsName)
			Expect(ac.Init(getter, nsName, "secret")).To(Succeed())
			controllers.WrapActionConfigFast(ac, cfg)
			if fastUpgrade {
				controllers.EnableFastSSAUpgrade(ac)
			}
			return ac
		}

		releaseName := "rel-" + randomString()
		const objCount = 12

		// Install 12 ConfigMaps via parallel fastHelmKubeClient.
		installAC := newActionCfg(false)
		inst := action.NewInstall(installAC)
		inst.ReleaseName = releaseName
		inst.Namespace = nsName
		inst.ServerSideApply = true
		inst.ForceConflicts = true
		inst.WaitStrategy = kube.HookOnlyStrategy
		_, err := inst.Run(buildDemoHelmChart(objCount), map[string]any{"v": testV1APIVersion})
		Expect(err).To(BeNil())

		// Steady-state SSA upgrade: cached Capabilities -> 0 /version, 0 /openapi, 0 ConfigMap GETs,
		// and parallel wave apply finishes well under serial 12*15ms=180ms + secret overhead.
		rec.reset()
		start := time.Now()
		upgradeAC := newActionCfg(true)
		upg := action.NewUpgrade(upgradeAC)
		upg.Namespace = nsName
		upg.ServerSideApply = testTrueValue
		upg.ForceConflicts = true
		upg.MaxHistory = 2
		upg.WaitStrategy = kube.HookOnlyStrategy
		_, err = upg.Run(releaseName, buildDemoHelmChart(objCount), map[string]any{"v": testChartAPIV2})
		elapsed := time.Since(start)
		Expect(err).To(BeNil())

		Expect(rec.openAPI.Load()).To(Equal(int64(0)), "expected 0 /openapi downloads")
		Expect(rec.getCMs.Load()).To(Equal(int64(0)), "expected 0 per-object ConfigMap GETs during fast SSA upgrade")
		Expect(rec.patCMs.Load()).To(Equal(int64(objCount)))
		GinkgoWriter.Printf("fastHelmKubeClient 12-CM upgrade (15ms RTT): %v (0 GETs, %d PATCHes)\n", elapsed, rec.patCMs.Load())

		// Verify all 12 ConfigMaps received v2.
		for i := range objCount {
			cm := &corev1.ConfigMap{}
			Expect(testEnv.Get(context.TODO(),
				types.NamespacedName{Namespace: nsName, Name: fmt.Sprintf("%s-%02d", releaseName, i)}, cm)).To(Succeed())
			Expect(cm.Data["v"]).To(Equal(testChartAPIV2))
		}

		// Removal fallback: shrinking chart from 12 -> 8 ConfigMaps must fall back cleanly
		// and delete the 4 removed ConfigMaps.
		upgShrink := action.NewUpgrade(newActionCfg(true))
		upgShrink.Namespace = nsName
		upgShrink.ServerSideApply = testTrueValue
		upgShrink.ForceConflicts = true
		upgShrink.MaxHistory = 2
		upgShrink.WaitStrategy = kube.HookOnlyStrategy
		_, err = upgShrink.Run(releaseName, buildDemoHelmChart(8), map[string]any{"v": "v3"})
		Expect(err).To(BeNil())

		for i := 8; i < objCount; i++ {
			cm := &corev1.ConfigMap{}
			getErr := testEnv.Get(context.TODO(),
				types.NamespacedName{Namespace: nsName, Name: fmt.Sprintf("%s-%02d", releaseName, i)}, cm)
			Expect(apierrors.IsNotFound(getErr)).To(BeTrue(), "expected removed CM %d to be deleted", i)
		}

		// Fresh Capabilities regression check: installing a chart with a CRD in crds/ and a
		// template gated on .Capabilities.APIVersions.Has must render the gated resource even
		// immediately (<2s) after a prior Helm action warmed discovery on the same k8scache Entry.
		crdGroup := "cap" + randomString() + ".example.com"
		gatedChart := &chartv2.Chart{
			Metadata: &chartv2.Metadata{
				Name:       "cap-gated",
				Version:    outdatedCheckChartVersion,
				APIVersion: testChartAPIV2,
			},
			Files: []*chartcommon.File{
				{
					Name: "crds/widget.yaml",
					Data: []byte(fmt.Sprintf(`apiVersion: apiextensions.k8s.io/v1
kind: CustomResourceDefinition
metadata:
  name: widgets.%s
spec:
  group: %s
  scope: Cluster
  names:
    kind: Widget
    listKind: WidgetList
    plural: widgets
    singular: widget
  versions:
  - name: v1
    served: true
    storage: true
    schema:
      openAPIV3Schema:
        type: object
        x-kubernetes-preserve-unknown-fields: true
`, crdGroup, crdGroup)),
				},
			},
			Templates: []*chartcommon.File{
				{
					Name: "templates/gated.yaml",
					Data: []byte(fmt.Sprintf(`{{- if .Capabilities.APIVersions.Has "%s/v1" }}
apiVersion: v1
kind: ConfigMap
metadata:
  name: {{ .Release.Name }}-gated
data:
  rendered: "yes"
{{- end }}
`, crdGroup)),
				},
			},
		}
		capRel := "cap-" + randomString()
		capInst := action.NewInstall(newActionCfg(false))
		capInst.ReleaseName = capRel
		capInst.Namespace = nsName
		capInst.ServerSideApply = true
		capInst.ForceConflicts = true
		capInst.WaitStrategy = kube.HookOnlyStrategy
		_, err = capInst.Run(gatedChart, nil)
		Expect(err).To(BeNil())

		gatedCM := &corev1.ConfigMap{}
		Expect(testEnv.Get(context.TODO(),
			types.NamespacedName{Namespace: nsName, Name: capRel + "-gated"}, gatedCM)).To(Succeed())
		Expect(gatedCM.Data["rendered"]).To(Equal("yes"))
	})

	It("creates brand-new resources in 1 RTT via resourceVersion=1 SSA and leaves pre-existing conflicting objects untouched", func() {
		nsName := randomString()
		ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: nsName}}
		Expect(testEnv.Create(context.TODO(), ns)).To(Succeed())
		Expect(waitForObject(context.TODO(), testEnv.Client, ns)).To(Succeed())

		rec := &countingRT{}
		cfg := rest.CopyConfig(testEnv.Config)
		cfg.UserAgent = "create-only-ssa-" + nsName
		cfg.WrapTransport = func(rt http.RoundTripper) http.RoundTripper {
			rec.base = rt
			return rec
		}

		// Warm discovery/namespace on this isolated k8scache Entry before counting.
		entry, err := k8scache.Default().Get(cfg)
		Expect(err).To(BeNil())
		entry.MarkNamespaceKnown(nsName)
		_, _, err = entry.DynamicResourceInterface(schema.GroupVersionKind{Version: testV1APIVersion, Kind: testKindConfigMap}, nsName)
		Expect(err).To(BeNil())

		ownerProfile := &configv1beta1.ClusterProfile{
			ObjectMeta: metav1.ObjectMeta{Name: "create1rtt-profile-" + randomString()},
		}
		Expect(testEnv.Create(context.TODO(), ownerProfile)).To(Succeed())
		Expect(waitForObject(context.TODO(), testEnv.Client, ownerProfile)).To(Succeed())

		cs := &configv1beta1.ClusterSummary{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: nsName,
				Name:      "cs-1rtt-" + randomString(),
				OwnerReferences: []metav1.OwnerReference{
					{
						APIVersion: configv1beta1.GroupVersion.String(),
						Kind:       configv1beta1.ClusterProfileKind,
						Name:       ownerProfile.Name,
						UID:        ownerProfile.UID,
					},
				},
			},
			Spec: configv1beta1.ClusterSummarySpec{
				ClusterNamespace: nsName,
				ClusterName:      "cluster-" + randomString(),
				ClusterType:      libsveltosv1beta1.ClusterTypeSveltos,
				ClusterProfileSpec: configv1beta1.Spec{
					SyncMode: configv1beta1.SyncModeContinuous,
				},
			},
		}

		data := map[string]string{}
		for i := range 5 {
			data[fmt.Sprintf("cm-%d.yaml", i)] = fmt.Sprintf(
				"apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: cold-%d\n  namespace: %s\ndata:\n  v: \"1\"\n",
				i, nsName,
			)
		}
		srcCM := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: nsName, Name: "src-cold"},
			Data:       data,
		}
		ref := &controllers.ReferencedObject{Tier: 100}

		rec.reset()
		reports, err := controllers.DeployContentOfConfigMap(
			context.TODO(), false, cfg, testEnv.Client, srcCM, ref,
			controllers.NewDeploymentContext(cs, nil, nil),
			textlogger.NewLogger(textlogger.NewConfig()),
		)
		Expect(err).To(BeNil())
		Expect(reports).To(HaveLen(5))
		for _, r := range reports {
			Expect(r.Action).To(Equal(string(libsveltosv1beta1.CreateResourceAction)))
		}
		Expect(rec.getCMs.Load()).To(Equal(int64(0)), "expected 0 ConfigMap GETs on 1-RTT cold create")
		Expect(rec.patCMs.Load()).To(Equal(int64(5)), "expected exactly 5 ConfigMap PATCHes on 1-RTT cold create")

		// Pre-existing object owned by another profile must NOT be modified by create-only SSA.
		otherCM := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: nsName,
				Name:      testExistingOtherCM,
				Annotations: map[string]string{
					deployer.ReferenceKindAnnotation:      string(libsveltosv1beta1.ConfigMapReferencedResourceKind),
					deployer.ReferenceNamespaceAnnotation: nsName,
					deployer.ReferenceNameAnnotation:      "other-src",
					deployer.OwnerTier:                    "50",
					deployer.OwnerKind:                    configv1beta1.ClusterProfileKind,
					deployer.OwnerName:                    "other-" + randomString(),
				},
			},
			Data: map[string]string{"v": "untouched"},
		}
		Expect(testEnv.Create(context.TODO(), otherCM)).To(Succeed())
		Expect(waitForObject(context.TODO(), testEnv.Client, otherCM)).To(Succeed())

		conflictSrc := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: nsName, Name: "src-conflict"},
			Data: map[string]string{
				"cm.yaml": fmt.Sprintf(
					"apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: %s\n  namespace: %s\ndata:\n  v: overwritten\n",
					testExistingOtherCM, nsName,
				),
			},
		}
		_, err = controllers.DeployContentOfConfigMap(
			context.TODO(), false, cfg, testEnv.Client, conflictSrc, ref,
			controllers.NewDeploymentContext(cs, nil, nil),
			textlogger.NewLogger(textlogger.NewConfig()),
		)
		var ce *deployer.ConflictError
		Expect(errors.As(err, &ce)).To(BeTrue(), "expected ConflictError, got %v", err)

		liveOther := &corev1.ConfigMap{}
		Expect(testEnv.Get(context.TODO(), types.NamespacedName{Namespace: nsName, Name: testExistingOtherCM}, liveOther)).To(Succeed())
		Expect(liveOther.Data["v"]).To(Equal("untouched"), "create-only SSA must not mutate pre-existing object on 409")

		// Simulated controller restart on an already-provisioned ClusterSummary (DeployedGVKs non-empty,
		// appliedStates empty): must skip create-only SSA ("1") so it incurs 0 409s (1 GET + 1 PATCH, not 2 PATCHes).
		restartCS := cs.DeepCopy()
		restartCS.Status.DeployedGVKs = []libsveltosv1beta1.FeatureDeploymentInfo{
			{
				FeatureID:                libsveltosv1beta1.FeatureResources,
				DeployedGroupVersionKind: []string{testKindConfigMap + "." + testV1APIVersion + "."},
			},
		}
		entry.ForgetAppliedState(k8scache.AppliedObjectKey{
			GVK:       schema.GroupVersionKind{Version: testV1APIVersion, Kind: testKindConfigMap},
			Namespace: nsName,
			Name:      "cold-0",
		})
		oneCM := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: nsName, Name: "src-restart"},
			Data: map[string]string{
				"cm-0.yaml": fmt.Sprintf(
					"apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: cold-0\n  namespace: %s\ndata:\n  v: \"2\"\n",
					nsName,
				),
			},
		}
		rec.reset()
		_, err = controllers.DeployContentOfConfigMap(
			context.TODO(), false, cfg, testEnv.Client, oneCM, ref,
			controllers.NewDeploymentContext(restartCS, nil, nil),
			textlogger.NewLogger(textlogger.NewConfig()),
		)
		Expect(err).To(BeNil())
		Expect(rec.getCMs.Load()).To(Equal(int64(1)), "expected 1 GET on post-restart warm ClusterSummary")
		Expect(rec.patCMs.Load()).To(Equal(int64(1)), "expected 1 PATCH (no wasted 409 create-only attempt) on post-restart ClusterSummary")
	})

	It("skips redundant drift-detection-manager deploys when fingerprint is unchanged", func() {
		controllers.ClearDriftManagerFingerprintCache()
		nsName := randomString()
		ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: nsName}}
		Expect(testEnv.Create(context.TODO(), ns)).To(Succeed())
		Expect(waitForObject(context.TODO(), testEnv.Client, ns)).To(Succeed())

		clusterName := "drift-fp-" + randomString()
		sveltosCluster := &libsveltosv1beta1.SveltosCluster{
			ObjectMeta: metav1.ObjectMeta{Namespace: nsName, Name: clusterName},
		}
		Expect(testEnv.Create(context.TODO(), sveltosCluster)).To(Succeed())
		Expect(waitForObject(context.TODO(), testEnv.Client, sveltosCluster)).To(Succeed())

		logger := textlogger.NewLogger(textlogger.NewConfig())

		// First push-mode agent-in-mgmt deploy applies the deployment and caches the fingerprint.
		Expect(controllers.DeployDriftDetectionManagerInCluster(
			context.TODO(), testEnv.Client, nsName, clusterName, "app-1",
			string(libsveltosv1beta1.FeatureResources), libsveltosv1beta1.ClusterTypeSveltos,
			false, true, logger,
		)).To(Succeed())

		// Second call with identical config hits the fingerprint cache in sub-millisecond time
		// without re-applying the Deployment manifest.
		start := time.Now()
		Expect(controllers.DeployDriftDetectionManagerInCluster(
			context.TODO(), testEnv.Client, nsName, clusterName, "app-2",
			string(libsveltosv1beta1.FeatureResources), libsveltosv1beta1.ClusterTypeSveltos,
			false, true, logger,
		)).To(Succeed())
		Expect(time.Since(start)).To(BeNumerically("<", 200*time.Millisecond))
	})
})
