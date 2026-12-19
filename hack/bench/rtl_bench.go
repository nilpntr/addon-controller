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

package main

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	configv1beta1 "github.com/projectsveltos/addon-controller/api/v1beta1"
	libsveltosv1beta1 "github.com/projectsveltos/libsveltos/api/v1beta1"
)

// runRTLBenchmarks runs opt-in workloads modeled directly on RTL's mothership fleet
// (50 ConfigMaps updated across 10 clusters, TemplateResourceRefs + DependsOn chains,
// and mixed Helm + PolicyRef bursts) when requested via -only=rtl_...
func runRTLBenchmarks(
	ctx context.Context,
	c client.Client,
	ns, helmRepoURL string,
	clusters int,
	allowed map[string]bool,
	run func(name string, items int, fn func(context.Context) error),
) {
	if len(allowed) == 0 {
		return
	}

	fleetSize := min(clusters, 10)

	// RTL-1: 50 ConfigMaps updated in-place across 10 clusters (exact sveltos-bench workload,
	// timed from after the ConfigMap Update returns without kubectl/kubelogin startup noise).
	if allowed["rtl_50cm_10cluster_update"] {
		profileName := "bench-rtl-50cm"
		cmName := profileName + "-src"
		cm := buildTemplated50CM(ns, cmName, "rtl50", "v1")
		must(upsert(ctx, c, cm, func(existing client.Object) {
			cur := existing.(*corev1.ConfigMap)
			cur.Annotations = cm.Annotations
			cur.Data = cm.Data
		}))
		cp := &configv1beta1.ClusterProfile{
			ObjectMeta: metav1.ObjectMeta{Name: profileName},
			Spec: configv1beta1.Spec{
				ClusterSelector: libsveltosv1beta1.Selector{
					LabelSelector: metav1.LabelSelector{
						MatchLabels: map[string]string{"wave-group": "yes"},
					},
				},
				SyncMode: configv1beta1.SyncModeContinuous,
				PolicyRefs: []configv1beta1.PolicyRef{
					{Kind: string(libsveltosv1beta1.ConfigMapReferencedResourceKind), Namespace: ns, Name: cmName},
				},
			},
		}
		must(c.Create(ctx, cp))
		must(waitClusterSummariesProvisioned(ctx, c, ns, profileName, fleetSize, libsveltosv1beta1.FeatureResources, nil))

		prevHashes := snapshotFeatureHashes(ctx, c, ns, profileName, libsveltosv1beta1.FeatureResources)
		run("rtl_50cm_10cluster_update", fleetSize*50, func(bCtx context.Context) error {
			updated := buildTemplated50CM(ns, cmName, "rtl50", "v2")
			if err := upsert(bCtx, c, updated, func(existing client.Object) {
				existing.(*corev1.ConfigMap).Data = updated.Data
			}); err != nil {
				return err
			}
			return waitAllClusterSummariesNewHash(bCtx, c, ns, profileName, fleetSize, libsveltosv1beta1.FeatureResources, prevHashes)
		})
		must(deleteProfileAndWait(ctx, c, profileName, ns))
	}

	// RTL-2: TemplateResourceRefs (3 refs) + 3-level DependsOn chain across 10 clusters
	// (models RTL's 310 templateResourceRefs + 220 dependsOn ClusterProfiles).
	if allowed["rtl_templates_dependson"] {
		run("rtl_templates_dependson", fleetSize*3, func(bCtx context.Context) error {
			return benchRTLTemplatesDependsOn(bCtx, c, ns, fleetSize)
		})
		for _, p := range []string{"bench-rtl-dep-l3", "bench-rtl-dep-l2", "bench-rtl-dep-l1"} {
			_ = deleteProfileAndWait(ctx, c, p, ns)
		}
	}

	// RTL-3: Mixed Helm (3 charts) + fast PolicyRef update concurrently, exercising
	// FastDeployer fast-lane reservation and Helm action.NewGet release checks.
	if allowed["rtl_helm_mixed_burst"] {
		run("rtl_helm_mixed_burst", fleetSize+3, func(bCtx context.Context) error {
			return benchRTLHelmMixedBurst(bCtx, c, ns, helmRepoURL, fleetSize)
		})
		for i := 0; i < 3; i++ {
			_ = deleteProfileAndWait(ctx, c, fmt.Sprintf("bench-rtl-helm-%d", i), ns)
		}
		_ = deleteProfileAndWait(ctx, c, "bench-rtl-fast-cm", ns)
	}
}

func buildTemplated50CM(ns, cmName, prefix, val string) *corev1.ConfigMap {
	var sb strings.Builder
	for i := 0; i < 50; i++ {
		if i > 0 {
			sb.WriteString("---\n")
		}
		fmt.Fprintf(&sb, `apiVersion: v1
kind: ConfigMap
metadata:
  name: %s-%02d
  namespace: {{ index .Cluster.metadata.labels "target-ns" }}
data:
  run: %q
`, prefix, i, val)
	}
	return &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:        cmName,
			Namespace:   ns,
			Annotations: map[string]string{"projectsveltos.io/template": "true"},
		},
		Data: map[string]string{"manifests.yaml": sb.String()},
	}
}

func snapshotFeatureHashes(ctx context.Context, c client.Client, ns, profileName string, feature libsveltosv1beta1.FeatureID) map[string][]byte {
	out := map[string][]byte{}
	list := &configv1beta1.ClusterSummaryList{}
	if err := c.List(ctx, list, client.InNamespace(ns)); err != nil {
		return out
	}
	for i := range list.Items {
		cs := &list.Items[i]
		if !ownedByProfile(cs, profileName) {
			continue
		}
		for _, fs := range cs.Status.FeatureSummaries {
			if fs.FeatureID == feature {
				out[cs.Name] = append([]byte(nil), fs.Hash...)
			}
		}
	}
	return out
}

func waitAllClusterSummariesNewHash(ctx context.Context, c client.Client, ns, profileName string, expectedCount int, feature libsveltosv1beta1.FeatureID, prevHashes map[string][]byte) error {
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		list := &configv1beta1.ClusterSummaryList{}
		if err := c.List(ctx, list, client.InNamespace(ns)); err == nil {
			done := 0
			for i := range list.Items {
				cs := &list.Items[i]
				if !ownedByProfile(cs, profileName) {
					continue
				}
				for _, fs := range cs.Status.FeatureSummaries {
					if fs.FeatureID == feature && fs.Status == libsveltosv1beta1.FeatureStatusProvisioned {
						if prev, ok := prevHashes[cs.Name]; !ok || !bytes.Equal(fs.Hash, prev) {
							done++
						}
					}
				}
			}
			if done >= expectedCount {
				return nil
			}
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("timed out waiting for %d ClusterSummaries of %s to reach Provisioned with new hash", expectedCount, profileName)
		case <-ticker.C:
		}
	}
}

func benchRTLTemplatesDependsOn(ctx context.Context, c client.Client, ns string, fleetSize int) error {
	for i := 0; i < 3; i++ {
		refCM := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("bench-rtl-ref-%d", i), Namespace: ns},
			Data:       map[string]string{"env": fmt.Sprintf("val-%d", i)},
		}
		if err := upsert(ctx, c, refCM, func(existing client.Object) {
			existing.(*corev1.ConfigMap).Data = refCM.Data
		}); err != nil {
			return err
		}
	}

	levels := []struct {
		name      string
		dependsOn []string
	}{
		{name: "bench-rtl-dep-l1"},
		{name: "bench-rtl-dep-l2", dependsOn: []string{"bench-rtl-dep-l1"}},
		{name: "bench-rtl-dep-l3", dependsOn: []string{"bench-rtl-dep-l2"}},
	}

	for _, lvl := range levels {
		cmName := lvl.name + "-src"
		cm := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Name:        cmName,
				Namespace:   ns,
				Annotations: map[string]string{"projectsveltos.io/template": "true"},
			},
			Data: map[string]string{
				"cm.yaml": fmt.Sprintf(`apiVersion: v1
kind: ConfigMap
metadata:
  name: %s-cm
  namespace: {{ index .Cluster.metadata.labels "target-ns" }}
data:
  r0: {{ (getResource "Ref0").data.env }}
  r1: {{ (getResource "Ref1").data.env }}
  r2: {{ (getResource "Ref2").data.env }}
`, lvl.name),
			},
		}
		if err := upsert(ctx, c, cm, func(existing client.Object) {
			cur := existing.(*corev1.ConfigMap)
			cur.Annotations = cm.Annotations
			cur.Data = cm.Data
		}); err != nil {
			return err
		}

		cp := &configv1beta1.ClusterProfile{
			ObjectMeta: metav1.ObjectMeta{Name: lvl.name},
			Spec: configv1beta1.Spec{
				ClusterSelector: libsveltosv1beta1.Selector{
					LabelSelector: metav1.LabelSelector{
						MatchLabels: map[string]string{"wave-group": "yes"},
					},
				},
				SyncMode:  configv1beta1.SyncModeContinuous,
				DependsOn: lvl.dependsOn,
				TemplateResourceRefs: []configv1beta1.TemplateResourceRef{
					{Identifier: "Ref0", Resource: corev1.ObjectReference{APIVersion: "v1", Kind: "ConfigMap", Namespace: ns, Name: "bench-rtl-ref-0"}},
					{Identifier: "Ref1", Resource: corev1.ObjectReference{APIVersion: "v1", Kind: "ConfigMap", Namespace: ns, Name: "bench-rtl-ref-1"}},
					{Identifier: "Ref2", Resource: corev1.ObjectReference{APIVersion: "v1", Kind: "ConfigMap", Namespace: ns, Name: "bench-rtl-ref-2"}},
				},
				PolicyRefs: []configv1beta1.PolicyRef{
					{Kind: string(libsveltosv1beta1.ConfigMapReferencedResourceKind), Namespace: ns, Name: cmName},
				},
			},
		}
		if err := c.Create(ctx, cp); err != nil {
			return err
		}
	}

	return waitClusterSummariesProvisioned(ctx, c, ns, "bench-rtl-dep-l3", fleetSize, libsveltosv1beta1.FeatureResources, nil)
}

func benchRTLHelmMixedBurst(ctx context.Context, c client.Client, ns, helmRepoURL string, fleetSize int) error {
	for i := 0; i < 3; i++ {
		clusterName := fmt.Sprintf("cluster-%d", i)
		profileName := fmt.Sprintf("bench-rtl-helm-%d", i)
		targetNS := fmt.Sprintf("%s-t-%d", ns, i)
		cp := &configv1beta1.ClusterProfile{
			ObjectMeta: metav1.ObjectMeta{Name: profileName},
			Spec: configv1beta1.Spec{
				ClusterSelector: libsveltosv1beta1.Selector{
					LabelSelector: metav1.LabelSelector{
						MatchLabels: map[string]string{"cluster-id": clusterName},
					},
				},
				SyncMode: configv1beta1.SyncModeContinuous,
				HelmCharts: []configv1beta1.HelmChart{
					{
						RepositoryURL:    helmRepoURL,
						RepositoryName:   "bench-repo",
						ChartName:        "bench-repo/bench-chart",
						ChartVersion:     "1.0.0",
						ReleaseName:      fmt.Sprintf("rtl-rel-%d", i),
						ReleaseNamespace: targetNS,
						HelmChartAction:  configv1beta1.HelmChartActionInstall,
						Values:           fmt.Sprintf("message: rtl-%d\n", i),
					},
				},
			},
		}
		if err := c.Create(ctx, cp); err != nil {
			return err
		}
	}

	cmName := "bench-rtl-fast-cm-src"
	cm := buildTemplated50CM(ns, cmName, "rtlfast", "v1")
	if err := upsert(ctx, c, cm, func(existing client.Object) {
		cur := existing.(*corev1.ConfigMap)
		cur.Annotations = cm.Annotations
		cur.Data = cm.Data
	}); err != nil {
		return err
	}
	fastCP := &configv1beta1.ClusterProfile{
		ObjectMeta: metav1.ObjectMeta{Name: "bench-rtl-fast-cm"},
		Spec: configv1beta1.Spec{
			ClusterSelector: libsveltosv1beta1.Selector{
				LabelSelector: metav1.LabelSelector{
					MatchLabels: map[string]string{"wave-group": "yes"},
				},
			},
			SyncMode: configv1beta1.SyncModeContinuous,
			PolicyRefs: []configv1beta1.PolicyRef{
				{Kind: string(libsveltosv1beta1.ConfigMapReferencedResourceKind), Namespace: ns, Name: cmName},
			},
		},
	}
	if err := c.Create(ctx, fastCP); err != nil {
		return err
	}

	if err := waitClusterSummariesProvisioned(ctx, c, ns, "bench-rtl-fast-cm", fleetSize, libsveltosv1beta1.FeatureResources, nil); err != nil {
		return err
	}
	for i := 0; i < 3; i++ {
		profileName := fmt.Sprintf("bench-rtl-helm-%d", i)
		if err := waitClusterSummariesProvisioned(ctx, c, ns, profileName, 1, libsveltosv1beta1.FeatureHelm, nil); err != nil {
			return err
		}
		// Trigger an upgrade to exercise getCurrentRelease (action.NewGet) + actionConfig reuse
		cp := &configv1beta1.ClusterProfile{}
		if err := c.Get(ctx, types.NamespacedName{Name: profileName}, cp); err != nil {
			return err
		}
		cs, err := findClusterSummary(ctx, c, ns, profileName, fmt.Sprintf("cluster-%d", i))
		if err != nil {
			return err
		}
		var prevHash []byte
		for _, fs := range cs.Status.FeatureSummaries {
			if fs.FeatureID == libsveltosv1beta1.FeatureHelm {
				prevHash = fs.Hash
			}
		}
		cp.Spec.HelmCharts[0].Values = fmt.Sprintf("message: rtl-%d-v2\n", i)
		if err := c.Update(ctx, cp); err != nil {
			return err
		}
		if err := waitClusterSummariesProvisioned(ctx, c, ns, profileName, 1, libsveltosv1beta1.FeatureHelm, prevHash); err != nil {
			return err
		}
	}
	return nil
}
