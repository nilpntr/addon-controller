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

// Command bench runs end-to-end Sveltos addon-controller performance benchmarks
// against a real Kubernetes cluster and analyzes OpenTelemetry trace output.
package main

import (
	"archive/tar"
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"net"
	"net/http"
	"os"
	"sort"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/clientcmd"
	"sigs.k8s.io/controller-runtime/pkg/client"

	configv1beta1 "github.com/projectsveltos/addon-controller/api/v1beta1"
	libsveltosv1beta1 "github.com/projectsveltos/libsveltos/api/v1beta1"
)

type BenchResult struct {
	Name       string  `json:"name"`
	DurationMs float64 `json:"durationMs"`
	Items      int     `json:"items,omitempty"`
	Throughput float64 `json:"throughputPerSec,omitempty"`
	Passed     bool    `json:"passed"`
	Error      string  `json:"error,omitempty"`
}

type SpanSummary struct {
	Name       string  `json:"name"`
	Count      int     `json:"count"`
	TotalMs    float64 `json:"totalMs"`
	AvgMs      float64 `json:"avgMs"`
	P50Ms      float64 `json:"p50Ms"`
	P95Ms      float64 `json:"p95Ms"`
	P99Ms      float64 `json:"p99Ms"`
	MaxMs      float64 `json:"maxMs"`
	ErrorCount int     `json:"errorCount"`
}

type BenchReport struct {
	Label             string                  `json:"label"`
	Timestamp         string                  `json:"timestamp"`
	Results           []BenchResult           `json:"results"`
	TotalDurationMs   float64                 `json:"totalDurationMs"`
	OtelSpansTotal    int                     `json:"otelSpansTotal"`
	K8sAPICalls       int                     `json:"k8sApiCalls"`
	K8sDiscoveryCalls int                     `json:"k8sDiscoveryCalls"`
	K8s409Conflicts   int                     `json:"k8s409Conflicts"`
	SpanSummaries     map[string]*SpanSummary `json:"spanSummaries"`
}

var (
	kubeconfigPath = flag.String("kubeconfig-path", "/etc/rancher/k3s/k3s.yaml", "path to kubeconfig")
	benchNS        = flag.String("namespace", "sveltos-bench", "isolated namespace for benchmark objects")
	label          = flag.String("label", "baseline", "benchmark run label")
	traceFile      = flag.String("trace-file", "", "path to OTel NDJSON trace file produced by addon-controller")
	reportFile     = flag.String("report-file", "", "path to write JSON benchmark report")
	numClusters    = flag.Int("clusters", 20, "number of SveltosClusters for fan-out benchmarks")
	timeout        = flag.Duration("timeout", 180*time.Second, "per-benchmark timeout")
	onlyFilter     = flag.String("only", "", "optional comma-separated list of benchmark names to run")
	soakDuration   = flag.Duration("soak-duration", 0, "if >0, run mother-cluster chaos/soak test for this duration instead of the 16-op suite")
	pprofAddr      = flag.String("pprof-addr", "", "optional controller pprof address (e.g. 127.0.0.1:6060) sampled during soak")
)

func main() {
	flag.Parse()

	ctx := context.Background()
	cfg, err := clientcmd.BuildConfigFromFlags("", *kubeconfigPath)
	if err != nil {
		fatal("load kubeconfig: %v", err)
	}
	cfg.QPS = 200
	cfg.Burst = 400

	scheme := runtime.NewScheme()
	must(clientgoscheme.AddToScheme(scheme))
	must(configv1beta1.AddToScheme(scheme))
	must(libsveltosv1beta1.AddToScheme(scheme))

	c, err := client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		fatal("create k8s client: %v", err)
	}

	rawKubeconfig, err := os.ReadFile(*kubeconfigPath)
	if err != nil {
		fatal("read kubeconfig bytes: %v", err)
	}

	// Start local HTTP Helm repo server
	helmRepoURL, stopHelmServer := startLocalHelmRepo()
	defer stopHelmServer()
	fmt.Printf("[%s] Local Helm repo running at %s\n", *label, helmRepoURL)

	// Setup namespace & SveltosClusters
	fmt.Printf("[%s] Setting up namespace %s and %d SveltosClusters...\n", *label, *benchNS, *numClusters)
	must(ensureNamespace(ctx, c, *benchNS))
	must(setupClusters(ctx, c, *benchNS, rawKubeconfig, *numClusters))

	// Cleanup any leftover profiles from earlier runs
	must(cleanupBenchProfiles(ctx, c))

	// Wait a moment for controller informers to settle on clusters
	time.Sleep(1 * time.Second)

	if *soakDuration > 0 {
		runMotherClusterSoak(ctx, c, *benchNS, helmRepoURL, *numClusters, *soakDuration, *pprofAddr, *reportFile, *label)
		return
	}

	suiteStart := time.Now()
	report := &BenchReport{
		Label:     *label,
		Timestamp: time.Now().UTC().Format(time.RFC3339),
	}

	allowed := map[string]bool{}
	if *onlyFilter != "" {
		for _, part := range strings.Split(*onlyFilter, ",") {
			part = strings.TrimSpace(part)
			if part != "" {
				allowed[part] = true
			}
		}
	}
	shouldRun := func(name string) bool {
		return len(allowed) == 0 || allowed[name]
	}

	run := func(name string, items int, fn func(context.Context) error) {
		if !shouldRun(name) {
			return
		}
		fmt.Printf("\n=== [%s] Running benchmark: %s ===\n", *label, name)
		bCtx, cancel := context.WithTimeout(ctx, *timeout)
		defer cancel()
		start := time.Now()
		err := fn(bCtx)
		dur := time.Since(start)
		res := BenchResult{
			Name:       name,
			DurationMs: float64(dur.Nanoseconds()) / 1e6,
			Items:      items,
			Passed:     err == nil,
		}
		if items > 0 && dur > 0 {
			res.Throughput = float64(items) / dur.Seconds()
		}
		if err != nil {
			res.Error = err.Error()
			fmt.Printf("  FAIL (%s): %.1f ms — %v\n", name, res.DurationMs, err)
		} else {
			fmt.Printf("  PASS (%s): %.1f ms (items=%d, %.1f items/s)\n", name, res.DurationMs, items, res.Throughput)
		}
		report.Results = append(report.Results, res)
	}

	// 1. PolicyRef 10 ConfigMaps deploy
	run("policyref_10_deploy", 10, func(bCtx context.Context) error {
		return benchPolicyRefDeploy(bCtx, c, *benchNS, "bench-p10", "cluster-0", 10)
	})

	// 2. PolicyRef update (modify ConfigMap content -> updated in target)
	run("policyref_10_update", 10, func(bCtx context.Context) error {
		return benchPolicyRefUpdate(bCtx, c, *benchNS, "bench-p10", "cluster-0")
	})

	// 3. PolicyRef delete (delete ClusterProfile -> ClusterSummary & target CMs gone)
	run("policyref_10_delete", 10, func(bCtx context.Context) error {
		return benchProfileDelete(bCtx, c, "bench-p10", *benchNS, "cluster-0")
	})

	// 4. PolicyRef 50 ConfigMaps deploy + delete
	run("policyref_50_deploy", 50, func(bCtx context.Context) error {
		return benchPolicyRefDeploy(bCtx, c, *benchNS, "bench-p50", "cluster-0", 50)
	})
	run("policyref_50_delete", 50, func(bCtx context.Context) error {
		return benchProfileDelete(bCtx, c, "bench-p50", *benchNS, "cluster-0")
	})

	// 5. Fan-out across N clusters (5 ConfigMaps per cluster = 5*N resources)
	run(fmt.Sprintf("fanout_%d_clusters", *numClusters), *numClusters*5, func(bCtx context.Context) error {
		return benchFanout(bCtx, c, *benchNS, "bench-fanout", *numClusters, 5)
	})
	run(fmt.Sprintf("fanout_%d_delete", *numClusters), *numClusters*5, func(bCtx context.Context) error {
		return benchFanoutDelete(bCtx, c, "bench-fanout", *benchNS, *numClusters)
	})

	// 6. MaxUpdate rolling wave (MaxUpdate=2 across 10 clusters = 5 waves)
	waveClusters := min(*numClusters, 10)
	run("maxupdate_wave_10_clusters", waveClusters, func(bCtx context.Context) error {
		return benchMaxUpdateWave(bCtx, c, *benchNS, "bench-wave", waveClusters, 2)
	})
	if shouldRun("maxupdate_wave_10_clusters") {
		must(deleteProfileAndWait(ctx, c, "bench-wave", *benchNS))
	}

	// 7. DependsOn 3-tier chain (C -> B -> A with AutoDeployDependencies)
	run("dependson_3_tier_chain", 3, func(bCtx context.Context) error {
		return benchDependsOnChain(bCtx, c, *benchNS, "cluster-0")
	})
	if shouldRun("dependson_3_tier_chain") {
		must(deleteProfileAndWait(ctx, c, "bench-chain-c", *benchNS))
		must(deleteProfileAndWait(ctx, c, "bench-chain-b", *benchNS))
		must(deleteProfileAndWait(ctx, c, "bench-chain-a", *benchNS))
	}

	// 8. Lua + TemplateResourceRefs + Go template across 10 clusters
	luaClusters := min(*numClusters, 10)
	run("lua_and_templates_10_clusters", luaClusters*5, func(bCtx context.Context) error {
		return benchLuaAndTemplates(bCtx, c, *benchNS, "bench-lua", luaClusters)
	})
	if shouldRun("lua_and_templates_10_clusters") {
		must(deleteProfileAndWait(ctx, c, "bench-lua", *benchNS))
	}

	// 9. Kustomize overlay across 10 clusters
	kustClusters := min(*numClusters, 10)
	run("kustomize_10_clusters", kustClusters*3, func(bCtx context.Context) error {
		return benchKustomize(bCtx, c, *benchNS, "bench-kust", kustClusters)
	})
	if shouldRun("kustomize_10_clusters") {
		must(deleteProfileAndWait(ctx, c, "bench-kust", *benchNS))
	}

	// 10. Real Helm chart install -> upgrade -> uninstall
	run("helm_install", 1, func(bCtx context.Context) error {
		return benchHelmInstall(bCtx, c, *benchNS, "bench-helm", "cluster-0", helmRepoURL)
	})
	run("helm_upgrade", 1, func(bCtx context.Context) error {
		return benchHelmUpgrade(bCtx, c, *benchNS, "bench-helm", "cluster-0")
	})
	run("helm_uninstall", 1, func(bCtx context.Context) error {
		return benchProfileDelete(bCtx, c, "bench-helm", *benchNS, "cluster-0")
	})

	// 11. ValidateHealths Lua check over 30 resources
	run("health_check_lua_30_resources", 30, func(bCtx context.Context) error {
		return benchLuaHealthCheck(bCtx, c, *benchNS, "bench-health", "cluster-0", 30)
	})
	if shouldRun("health_check_lua_30_resources") {
		must(deleteProfileAndWait(ctx, c, "bench-health", *benchNS))
	}

	// 12. Multi-profile fleet churn (10 profiles across clusters)
	run("multi_profile_10x5", 50, func(bCtx context.Context) error {
		return benchMultiProfileChurn(bCtx, c, *benchNS, 10, min(*numClusters, 5))
	})
	if shouldRun("multi_profile_10x5") {
		for i := 0; i < 10; i++ {
			_ = deleteProfileAndWait(ctx, c, fmt.Sprintf("bench-mp-%d", i), *benchNS)
		}
	}

	// Opt-in RTL mothership-shaped benchmarks (run only when explicitly named in -only).
	runRTLBenchmarks(ctx, c, *benchNS, helmRepoURL, *numClusters, allowed, run)

	report.TotalDurationMs = float64(time.Since(suiteStart).Nanoseconds()) / 1e6

	// Give OTel batcher a moment to flush spans
	time.Sleep(1 * time.Second)
	if *traceFile != "" {
		if err := analyzeTraceFile(*traceFile, report); err != nil {
			fmt.Printf("Warning: trace analysis failed: %v\n", err)
		}
	}

	printSummary(report)

	if *reportFile != "" {
		data, err := json.MarshalIndent(report, "", "  ")
		must(err)
		must(os.WriteFile(*reportFile, data, 0o600))
		fmt.Printf("\nWrote report to %s\n", *reportFile)
	}
}

func ensureNamespace(ctx context.Context, c client.Client, name string) error {
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name}}
	err := c.Create(ctx, ns)
	if apierrors.IsAlreadyExists(err) {
		return nil
	}
	return err
}

func setupClusters(ctx context.Context, c client.Client, ns string, rawKubeconfig []byte, count int) error {
	// Remove any leftover SveltosClusters beyond count from larger runs (e.g. 50-cluster stress test).
	var existingList libsveltosv1beta1.SveltosClusterList
	if err := c.List(ctx, &existingList, client.InNamespace(ns)); err != nil {
		return err
	}
	wantNames := make(map[string]struct{}, count)
	for i := 0; i < count; i++ {
		wantNames[fmt.Sprintf("cluster-%d", i)] = struct{}{}
	}
	for i := range existingList.Items {
		sc := &existingList.Items[i]
		if _, ok := wantNames[sc.Name]; !ok {
			if err := c.Delete(ctx, sc); err != nil && !apierrors.IsNotFound(err) {
				return err
			}
		}
	}

	for i := 0; i < count; i++ {
		name := fmt.Sprintf("cluster-%d", i)
		targetNS := fmt.Sprintf("%s-t-%d", ns, i)
		if err := ensureNamespace(ctx, c, targetNS); err != nil {
			return err
		}

		secretName := name + "-sveltos-kubeconfig"
		sec := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: secretName, Namespace: ns},
			Data:       map[string][]byte{"data": rawKubeconfig},
		}
		if err := upsert(ctx, c, sec, func(existing client.Object) {
			existing.(*corev1.Secret).Data = sec.Data
		}); err != nil {
			return err
		}

		wave := "no"
		if i < 10 {
			wave = "yes"
		}
		mpGroup := fmt.Sprintf("g%d", i%5)

		sc := &libsveltosv1beta1.SveltosCluster{
			ObjectMeta: metav1.ObjectMeta{
				Name:      name,
				Namespace: ns,
				Labels: map[string]string{
					"bench":       "true",
					"cluster-id":  name,
					"wave-group":  wave,
					"mp-group":    mpGroup,
					"target-ns":   targetNS,
					"bench-index": fmt.Sprintf("%d", i),
				},
			},
			Spec: libsveltosv1beta1.SveltosClusterSpec{
				KubeconfigName: secretName,
			},
		}
		if err := upsert(ctx, c, sc, func(existing client.Object) {
			cur := existing.(*libsveltosv1beta1.SveltosCluster)
			cur.Labels = sc.Labels
			cur.Spec = sc.Spec
		}); err != nil {
			return err
		}

		// Set Status.Ready = true & ConnectionStatus = Healthy
		cur := &libsveltosv1beta1.SveltosCluster{}
		if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, cur); err != nil {
			return err
		}
		if !cur.Status.Ready || cur.Status.ConnectionStatus != libsveltosv1beta1.ConnectionHealthy {
			cur.Status.Ready = true
			cur.Status.ConnectionStatus = libsveltosv1beta1.ConnectionHealthy
			cur.Status.Version = "v1.36.7+k3s1"
			if err := c.Status().Update(ctx, cur); err != nil {
				return err
			}
		}
	}
	return nil
}

func upsert(ctx context.Context, c client.Client, obj client.Object, mutate func(existing client.Object)) error {
	key := client.ObjectKeyFromObject(obj)
	existing := obj.DeepCopyObject().(client.Object)
	err := c.Get(ctx, key, existing)
	if apierrors.IsNotFound(err) {
		return c.Create(ctx, obj)
	}
	if err != nil {
		return err
	}
	mutate(existing)
	return c.Update(ctx, existing)
}

func cleanupBenchProfiles(ctx context.Context, c client.Client) error {
	list := &configv1beta1.ClusterProfileList{}
	if err := c.List(ctx, list); err != nil {
		return err
	}
	for i := range list.Items {
		if strings.HasPrefix(list.Items[i].Name, "bench-") {
			_ = c.Delete(ctx, &list.Items[i])
		}
	}
	// Wait until all bench ClusterSummaries are gone
	deadline := time.Now().Add(60 * time.Second)
	for time.Now().Before(deadline) {
		csList := &configv1beta1.ClusterSummaryList{}
		if err := c.List(ctx, csList, client.InNamespace(*benchNS)); err != nil {
			return err
		}
		if len(csList.Items) == 0 {
			return nil
		}
		time.Sleep(100 * time.Millisecond)
	}
	return nil
}

func buildPolicyConfigMap(ns, cmName, targetNS, prefix string, count int, value string) *corev1.ConfigMap {
	data := make(map[string]string, count)
	for i := 0; i < count; i++ {
		data[fmt.Sprintf("cm-%03d.yaml", i)] = fmt.Sprintf(`apiVersion: v1
kind: ConfigMap
metadata:
  name: %s-%03d
  namespace: %s
data:
  val: %q
  idx: "%d"
`, prefix, i, targetNS, value, i)
	}
	return &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: cmName, Namespace: ns},
		Data:       data,
	}
}

func benchPolicyRefDeploy(ctx context.Context, c client.Client, ns, profileName, clusterName string, count int) error {
	targetNS := ns + "-t-0"
	cm := buildPolicyConfigMap(ns, profileName+"-src", targetNS, profileName, count, "v1")
	if err := upsert(ctx, c, cm, func(existing client.Object) {
		existing.(*corev1.ConfigMap).Data = cm.Data
	}); err != nil {
		return err
	}

	cp := &configv1beta1.ClusterProfile{
		ObjectMeta: metav1.ObjectMeta{Name: profileName},
		Spec: configv1beta1.Spec{
			ClusterSelector: libsveltosv1beta1.Selector{
				LabelSelector: metav1.LabelSelector{
					MatchLabels: map[string]string{"cluster-id": clusterName},
				},
			},
			SyncMode: configv1beta1.SyncModeContinuous,
			PolicyRefs: []configv1beta1.PolicyRef{
				{
					Kind:      string(libsveltosv1beta1.ConfigMapReferencedResourceKind),
					Namespace: ns,
					Name:      cm.Name,
				},
			},
		},
	}
	if err := c.Create(ctx, cp); err != nil {
		return err
	}

	if err := waitClusterSummariesProvisioned(ctx, c, ns, profileName, 1, libsveltosv1beta1.FeatureResources, nil); err != nil {
		return err
	}
	// Verify last ConfigMap actually exists in k8s
	lastCM := &corev1.ConfigMap{}
	return c.Get(ctx, types.NamespacedName{Namespace: targetNS, Name: fmt.Sprintf("%s-%03d", profileName, count-1)}, lastCM)
}

func benchPolicyRefUpdate(ctx context.Context, c client.Client, ns, profileName, clusterName string) error {
	targetNS := ns + "-t-0"
	// Capture current hash before updating
	cs, err := findClusterSummary(ctx, c, ns, profileName, clusterName)
	if err != nil {
		return err
	}
	var prevHash []byte
	for _, fs := range cs.Status.FeatureSummaries {
		if fs.FeatureID == libsveltosv1beta1.FeatureResources {
			prevHash = append([]byte(nil), fs.Hash...)
		}
	}

	cm := &corev1.ConfigMap{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: profileName + "-src"}, cm); err != nil {
		return err
	}
	updated := buildPolicyConfigMap(ns, cm.Name, targetNS, profileName, len(cm.Data), "v2-updated")
	cm.Data = updated.Data
	if err := c.Update(ctx, cm); err != nil {
		return err
	}

	if err := waitClusterSummariesProvisioned(ctx, c, ns, profileName, 1, libsveltosv1beta1.FeatureResources, prevHash); err != nil {
		return err
	}
	checkCM := &corev1.ConfigMap{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: targetNS, Name: fmt.Sprintf("%s-000", profileName)}, checkCM); err != nil {
		return err
	}
	if checkCM.Data["val"] != "v2-updated" {
		return fmt.Errorf("expected val=v2-updated, got %q", checkCM.Data["val"])
	}
	return nil
}

func benchProfileDelete(ctx context.Context, c client.Client, profileName, ns, clusterName string) error {
	cp := &configv1beta1.ClusterProfile{ObjectMeta: metav1.ObjectMeta{Name: profileName}}
	if err := c.Delete(ctx, cp); err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	return waitProfileDeleted(ctx, c, profileName, ns)
}

func benchFanout(ctx context.Context, c client.Client, ns, profileName string, count, resPerCluster int) error {
	data := make(map[string]string, resPerCluster)
	// Note: labels key has hyphen "target-ns", so use index function
	for i := 0; i < resPerCluster; i++ {
		data[fmt.Sprintf("cm-%02d.yaml", i)] = fmt.Sprintf(`apiVersion: v1
kind: ConfigMap
metadata:
  name: %s-%02d
  namespace: {{ index .Cluster.metadata.labels "target-ns" }}
data:
  cluster: "{{ .Cluster.metadata.name }}"
  idx: "%d"
`, profileName, i, i)
	}

	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:        profileName + "-src",
			Namespace:   ns,
			Annotations: map[string]string{"projectsveltos.io/template": "true"},
		},
		Data: data,
	}
	if err := upsert(ctx, c, cm, func(existing client.Object) {
		cur := existing.(*corev1.ConfigMap)
		cur.Annotations = cm.Annotations
		cur.Data = cm.Data
	}); err != nil {
		return err
	}

	cp := &configv1beta1.ClusterProfile{
		ObjectMeta: metav1.ObjectMeta{Name: profileName},
		Spec: configv1beta1.Spec{
			ClusterSelector: libsveltosv1beta1.Selector{
				LabelSelector: metav1.LabelSelector{
					MatchLabels: map[string]string{"bench": "true"},
				},
			},
			SyncMode: configv1beta1.SyncModeContinuous,
			PolicyRefs: []configv1beta1.PolicyRef{
				{
					Kind:      string(libsveltosv1beta1.ConfigMapReferencedResourceKind),
					Namespace: ns,
					Name:      cm.Name,
				},
			},
		},
	}
	if err := c.Create(ctx, cp); err != nil {
		return err
	}
	return waitClusterSummariesProvisioned(ctx, c, ns, profileName, count, libsveltosv1beta1.FeatureResources, nil)
}

func benchFanoutDelete(ctx context.Context, c client.Client, profileName, ns string, _ int) error {
	cp := &configv1beta1.ClusterProfile{ObjectMeta: metav1.ObjectMeta{Name: profileName}}
	if err := c.Delete(ctx, cp); err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	return waitProfileDeleted(ctx, c, profileName, ns)
}

func benchMaxUpdateWave(ctx context.Context, c client.Client, ns, profileName string, count, maxUpdate int) error {
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:        profileName + "-src",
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
  wave: "1"
`, profileName),
		},
	}
	if err := upsert(ctx, c, cm, func(existing client.Object) {
		cur := existing.(*corev1.ConfigMap)
		cur.Annotations = cm.Annotations
		cur.Data = cm.Data
	}); err != nil {
		return err
	}

	mu := intstr.FromInt(maxUpdate)
	cp := &configv1beta1.ClusterProfile{
		ObjectMeta: metav1.ObjectMeta{Name: profileName},
		Spec: configv1beta1.Spec{
			ClusterSelector: libsveltosv1beta1.Selector{
				LabelSelector: metav1.LabelSelector{
					MatchLabels: map[string]string{"wave-group": "yes"},
				},
			},
			MaxUpdate: &mu,
			SyncMode:  configv1beta1.SyncModeContinuous,
			PolicyRefs: []configv1beta1.PolicyRef{
				{
					Kind:      string(libsveltosv1beta1.ConfigMapReferencedResourceKind),
					Namespace: ns,
					Name:      cm.Name,
				},
			},
		},
	}
	if err := c.Create(ctx, cp); err != nil {
		return err
	}
	return waitClusterSummariesProvisioned(ctx, c, ns, profileName, count, libsveltosv1beta1.FeatureResources, nil)
}

func benchDependsOnChain(ctx context.Context, c client.Client, ns, clusterName string) error {
	targetNS := ns + "-t-0"
	for _, stage := range []string{"a", "b", "c"} {
		cm := buildPolicyConfigMap(ns, "bench-chain-"+stage+"-src", targetNS, "bench-chain-"+stage, 2, stage)
		if err := upsert(ctx, c, cm, func(existing client.Object) {
			existing.(*corev1.ConfigMap).Data = cm.Data
		}); err != nil {
			return err
		}
	}

	// Chain A & B have NO cluster selector — they are auto-deployed via DependsOn by DependencyManager!
	cpA := &configv1beta1.ClusterProfile{
		ObjectMeta: metav1.ObjectMeta{Name: "bench-chain-a"},
		Spec: configv1beta1.Spec{
			SyncMode: configv1beta1.SyncModeContinuous,
			PolicyRefs: []configv1beta1.PolicyRef{
				{Kind: string(libsveltosv1beta1.ConfigMapReferencedResourceKind), Namespace: ns, Name: "bench-chain-a-src"},
			},
		},
	}
	cpB := &configv1beta1.ClusterProfile{
		ObjectMeta: metav1.ObjectMeta{Name: "bench-chain-b"},
		Spec: configv1beta1.Spec{
			DependsOn: []string{"bench-chain-a"},
			SyncMode:  configv1beta1.SyncModeContinuous,
			PolicyRefs: []configv1beta1.PolicyRef{
				{Kind: string(libsveltosv1beta1.ConfigMapReferencedResourceKind), Namespace: ns, Name: "bench-chain-b-src"},
			},
		},
	}
	cpC := &configv1beta1.ClusterProfile{
		ObjectMeta: metav1.ObjectMeta{Name: "bench-chain-c"},
		Spec: configv1beta1.Spec{
			ClusterSelector: libsveltosv1beta1.Selector{
				LabelSelector: metav1.LabelSelector{
					MatchLabels: map[string]string{"cluster-id": clusterName},
				},
			},
			DependsOn: []string{"bench-chain-b"},
			SyncMode:  configv1beta1.SyncModeContinuous,
			PolicyRefs: []configv1beta1.PolicyRef{
				{Kind: string(libsveltosv1beta1.ConfigMapReferencedResourceKind), Namespace: ns, Name: "bench-chain-c-src"},
			},
		},
	}

	for _, cp := range []*configv1beta1.ClusterProfile{cpA, cpB, cpC} {
		if err := c.Create(ctx, cp); err != nil {
			return err
		}
	}

	for _, name := range []string{"bench-chain-a", "bench-chain-b", "bench-chain-c"} {
		if err := waitClusterSummariesProvisioned(ctx, c, ns, name, 1, libsveltosv1beta1.FeatureResources, nil); err != nil {
			return fmt.Errorf("chain %s: %w", name, err)
		}
	}
	return nil
}

func benchLuaAndTemplates(ctx context.Context, c client.Client, ns, profileName string, count int) error {
	// Reference ConfigMap for TemplateResourceRefs
	refCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: profileName + "-ref", Namespace: ns},
		Data:       map[string]string{"env": "prod", "tier": "fast"},
	}
	if err := upsert(ctx, c, refCM, func(existing client.Object) {
		existing.(*corev1.ConfigMap).Data = refCM.Data
	}); err != nil {
		return err
	}

	luaScript := `function evaluate()
  local res = {}
  local env = resources.RefCfg.data.env
  local tns = resources.ClusterObj.metadata.labels["target-ns"]
  local out = ""
  for i = 1, 5 do
    if i > 1 then out = out .. "---\n" end
    out = out .. "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: bench-lua-cm-" .. i .. "\n  namespace: " .. tns .. "\ndata:\n  env: " .. env .. "\n  idx: \"" .. i .. "\"\n"
  end
  res.resources = out
  return res
end`

	luaCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:        profileName + "-lua",
			Namespace:   ns,
			Annotations: map[string]string{"projectsveltos.io/lua": "true"},
		},
		Data: map[string]string{"gen.lua": luaScript},
	}
	if err := upsert(ctx, c, luaCM, func(existing client.Object) {
		cur := existing.(*corev1.ConfigMap)
		cur.Annotations = luaCM.Annotations
		cur.Data = luaCM.Data
	}); err != nil {
		return err
	}

	cp := &configv1beta1.ClusterProfile{
		ObjectMeta: metav1.ObjectMeta{Name: profileName},
		Spec: configv1beta1.Spec{
			ClusterSelector: libsveltosv1beta1.Selector{
				LabelSelector: metav1.LabelSelector{
					MatchLabels: map[string]string{"wave-group": "yes"},
				},
			},
			SyncMode: configv1beta1.SyncModeContinuous,
			TemplateResourceRefs: []configv1beta1.TemplateResourceRef{
				{
					Identifier: "RefCfg",
					Resource: corev1.ObjectReference{
						APIVersion: "v1",
						Kind:       "ConfigMap",
						Namespace:  ns,
						Name:       refCM.Name,
					},
				},
				{
					Identifier: "ClusterObj",
					Resource: corev1.ObjectReference{
						APIVersion: "lib.projectsveltos.io/v1beta1",
						Kind:       "SveltosCluster",
						Namespace:  "{{ .Cluster.metadata.namespace }}",
						Name:       "{{ .Cluster.metadata.name }}",
					},
				},
			},
			PolicyRefs: []configv1beta1.PolicyRef{
				{
					Kind:      string(libsveltosv1beta1.ConfigMapReferencedResourceKind),
					Namespace: ns,
					Name:      luaCM.Name,
				},
			},
		},
	}
	if err := c.Create(ctx, cp); err != nil {
		return err
	}
	return waitClusterSummariesProvisioned(ctx, c, ns, profileName, count, libsveltosv1beta1.FeatureResources, nil)
}

func benchKustomize(ctx context.Context, c client.Client, ns, profileName string, count int) error {
	tarBytes, err := buildTarGz(map[string]string{
		"kustomization.yaml": `apiVersion: kustomize.config.k8s.io/v1beta1
kind: Kustomization
resources:
- cm1.yaml
- cm2.yaml
- cm3.yaml
`,
		"cm1.yaml": "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: kust-cm-1\n  namespace: \"{{ .TARGET_NS }}\"\ndata:\n  val: \"one\"\n",
		"cm2.yaml": "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: kust-cm-2\n  namespace: \"{{ .TARGET_NS }}\"\ndata:\n  val: \"two\"\n",
		"cm3.yaml": "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: kust-cm-3\n  namespace: \"{{ .TARGET_NS }}\"\ndata:\n  val: \"three\"\n",
	})
	if err != nil {
		return err
	}

	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: profileName + "-src", Namespace: ns},
		BinaryData: map[string][]byte{"kustomize.tar.gz": tarBytes},
	}
	if err := upsert(ctx, c, cm, func(existing client.Object) {
		existing.(*corev1.ConfigMap).BinaryData = cm.BinaryData
	}); err != nil {
		return err
	}

	cp := &configv1beta1.ClusterProfile{
		ObjectMeta: metav1.ObjectMeta{Name: profileName},
		Spec: configv1beta1.Spec{
			ClusterSelector: libsveltosv1beta1.Selector{
				LabelSelector: metav1.LabelSelector{
					MatchLabels: map[string]string{"wave-group": "yes"},
				},
			},
			SyncMode: configv1beta1.SyncModeContinuous,
			KustomizationRefs: []configv1beta1.KustomizationRef{
				{
					Kind:      string(libsveltosv1beta1.ConfigMapReferencedResourceKind),
					Namespace: ns,
					Name:      cm.Name,
					Path:      ".",
					Values: map[string]string{
						"TARGET_NS": `{{ index .Cluster.metadata.labels "target-ns" }}`,
					},
				},
			},
		},
	}
	if err := c.Create(ctx, cp); err != nil {
		return err
	}
	return waitClusterSummariesProvisioned(ctx, c, ns, profileName, count, libsveltosv1beta1.FeatureKustomize, nil)
}

func benchHelmInstall(ctx context.Context, c client.Client, ns, profileName, clusterName, repoURL string) error {
	targetNS := ns + "-t-0"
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
					RepositoryURL:    repoURL,
					RepositoryName:   "bench-local",
					ChartName:        "bench-local/bench-chart",
					ChartVersion:     "1.0.0",
					ReleaseName:      "bench-rel",
					ReleaseNamespace: targetNS,
					HelmChartAction:  configv1beta1.HelmChartActionInstall,
					Values:           "message: hello-v1\nreplicas: 3\n",
				},
			},
		},
	}
	if err := c.Create(ctx, cp); err != nil {
		return err
	}
	return waitClusterSummariesProvisioned(ctx, c, ns, profileName, 1, libsveltosv1beta1.FeatureHelm, nil)
}

func benchHelmUpgrade(ctx context.Context, c client.Client, ns, profileName, clusterName string) error {
	cs, err := findClusterSummary(ctx, c, ns, profileName, clusterName)
	if err != nil {
		return err
	}
	var prevHash []byte
	for _, fs := range cs.Status.FeatureSummaries {
		if fs.FeatureID == libsveltosv1beta1.FeatureHelm {
			prevHash = append([]byte(nil), fs.Hash...)
		}
	}

	cp := &configv1beta1.ClusterProfile{}
	if err := c.Get(ctx, types.NamespacedName{Name: profileName}, cp); err != nil {
		return err
	}
	cp.Spec.HelmCharts[0].Values = "message: hello-v2-upgraded\nreplicas: 5\n"
	if err := c.Update(ctx, cp); err != nil {
		return err
	}
	return waitClusterSummariesProvisioned(ctx, c, ns, profileName, 1, libsveltosv1beta1.FeatureHelm, prevHash)
}

func benchLuaHealthCheck(ctx context.Context, c client.Client, ns, profileName, clusterName string, count int) error {
	targetNS := ns + "-t-0"
	data := make(map[string]string, count)
	for i := 0; i < count; i++ {
		data[fmt.Sprintf("cm-%03d.yaml", i)] = fmt.Sprintf(`apiVersion: v1
kind: ConfigMap
metadata:
  name: %s-%03d
  namespace: %s
  labels:
    bench-health: "true"
data:
  val: "healthy"
  idx: "%d"
`, profileName, i, targetNS, i)
	}
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: profileName + "-src", Namespace: ns},
		Data:       data,
	}
	if err := upsert(ctx, c, cm, func(existing client.Object) {
		existing.(*corev1.ConfigMap).Data = cm.Data
	}); err != nil {
		return err
	}

	healthScript := `function evaluate()
  local hs = {}
  hs.status = "Healthy"
  if obj.data ~= nil and obj.data.val == "healthy" then
    hs.healthy = true
    hs.message = "ok"
  else
    hs.healthy = false
    hs.message = "not healthy"
  end
  return hs
end`

	cp := &configv1beta1.ClusterProfile{
		ObjectMeta: metav1.ObjectMeta{Name: profileName},
		Spec: configv1beta1.Spec{
			ClusterSelector: libsveltosv1beta1.Selector{
				LabelSelector: metav1.LabelSelector{
					MatchLabels: map[string]string{"cluster-id": clusterName},
				},
			},
			SyncMode: configv1beta1.SyncModeContinuous,
			PolicyRefs: []configv1beta1.PolicyRef{
				{
					Kind:      string(libsveltosv1beta1.ConfigMapReferencedResourceKind),
					Namespace: ns,
					Name:      cm.Name,
				},
			},
			ValidateHealths: []libsveltosv1beta1.ValidateHealth{
				{
					Name:      "check-bench-cms",
					FeatureID: libsveltosv1beta1.FeatureResources,
					Group:     "",
					Version:   "v1",
					Kind:      "ConfigMap",
					Namespace: targetNS,
					LabelFilters: []libsveltosv1beta1.LabelFilter{
						{Key: "bench-health", Operation: libsveltosv1beta1.OperationEqual, Value: "true"},
					},
					Script: healthScript,
				},
			},
		},
	}
	if err := c.Create(ctx, cp); err != nil {
		return err
	}
	return waitClusterSummariesProvisioned(ctx, c, ns, profileName, 1, libsveltosv1beta1.FeatureResources, nil)
}

func benchMultiProfileChurn(ctx context.Context, c client.Client, ns string, numProfiles, clustersPerGroup int) error {
	for i := 0; i < numProfiles; i++ {
		name := fmt.Sprintf("bench-mp-%d", i)
		group := fmt.Sprintf("g%d", i%5)
		cm := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Name:        name + "-src",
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
  profile: %q
`, name, name),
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
			ObjectMeta: metav1.ObjectMeta{Name: name},
			Spec: configv1beta1.Spec{
				ClusterSelector: libsveltosv1beta1.Selector{
					LabelSelector: metav1.LabelSelector{
						MatchLabels: map[string]string{"mp-group": group},
					},
				},
				SyncMode: configv1beta1.SyncModeContinuous,
				PolicyRefs: []configv1beta1.PolicyRef{
					{Kind: string(libsveltosv1beta1.ConfigMapReferencedResourceKind), Namespace: ns, Name: cm.Name},
				},
			},
		}
		if err := c.Create(ctx, cp); err != nil {
			return err
		}
	}

	// Count how many clusters match each group
	scList := &libsveltosv1beta1.SveltosClusterList{}
	if err := c.List(ctx, scList, client.InNamespace(ns)); err != nil {
		return err
	}
	groupCounts := map[string]int{}
	for _, sc := range scList.Items {
		if g, ok := sc.Labels["mp-group"]; ok {
			groupCounts[g]++
		}
	}

	for i := 0; i < numProfiles; i++ {
		name := fmt.Sprintf("bench-mp-%d", i)
		group := fmt.Sprintf("g%d", i%5)
		expected := groupCounts[group]
		if expected == 0 {
			expected = clustersPerGroup
		}
		if err := waitClusterSummariesProvisioned(ctx, c, ns, name, expected, libsveltosv1beta1.FeatureResources, nil); err != nil {
			return fmt.Errorf("profile %s: %w", name, err)
		}
	}
	return nil
}

func findClusterSummary(ctx context.Context, c client.Client, ns, profileName, clusterName string) (*configv1beta1.ClusterSummary, error) {
	list := &configv1beta1.ClusterSummaryList{}
	if err := c.List(ctx, list, client.InNamespace(ns)); err != nil {
		return nil, err
	}
	for i := range list.Items {
		cs := &list.Items[i]
		if cs.Spec.ClusterName == clusterName && ownedByProfile(cs, profileName) {
			return cs, nil
		}
	}
	return nil, fmt.Errorf("ClusterSummary not found for profile=%s cluster=%s", profileName, clusterName)
}

func ownedByProfile(cs *configv1beta1.ClusterSummary, profileName string) bool {
	for _, ref := range cs.OwnerReferences {
		if ref.Kind == configv1beta1.ClusterProfileKind && ref.Name == profileName {
			return true
		}
	}
	return false
}

func waitClusterSummariesProvisioned(ctx context.Context, c client.Client, ns, profileName string, expectedCount int, feature libsveltosv1beta1.FeatureID, notHash []byte) error {
	ticker := time.NewTicker(15 * time.Millisecond)
	defer ticker.Stop()
	for {
		list := &configv1beta1.ClusterSummaryList{}
		if err := c.List(ctx, list, client.InNamespace(ns)); err == nil {
			provisioned := 0
			for i := range list.Items {
				cs := &list.Items[i]
				if !ownedByProfile(cs, profileName) {
					continue
				}
				for _, fs := range cs.Status.FeatureSummaries {
					if fs.FeatureID == feature && fs.Status == libsveltosv1beta1.FeatureStatusProvisioned {
						if notHash == nil || !bytes.Equal(fs.Hash, notHash) {
							provisioned++
						}
					}
				}
			}
			if provisioned >= expectedCount {
				return nil
			}
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("timed out waiting for %d ClusterSummaries of %s (%s) to be Provisioned", expectedCount, profileName, feature)
		case <-ticker.C:
		}
	}
}

func deleteProfileAndWait(ctx context.Context, c client.Client, profileName, ns string) error {
	cp := &configv1beta1.ClusterProfile{ObjectMeta: metav1.ObjectMeta{Name: profileName}}
	if err := c.Delete(ctx, cp); err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	return waitProfileDeleted(ctx, c, profileName, ns)
}

func waitProfileDeleted(ctx context.Context, c client.Client, profileName, ns string) error {
	ticker := time.NewTicker(15 * time.Millisecond)
	defer ticker.Stop()
	for {
		cp := &configv1beta1.ClusterProfile{}
		err := c.Get(ctx, types.NamespacedName{Name: profileName}, cp)
		if apierrors.IsNotFound(err) {
			// Also verify all ClusterSummaries for this profile are gone
			list := &configv1beta1.ClusterSummaryList{}
			if lerr := c.List(ctx, list, client.InNamespace(ns)); lerr == nil {
				remaining := 0
				for i := range list.Items {
					if ownedByProfile(&list.Items[i], profileName) {
						remaining++
					}
				}
				if remaining == 0 {
					return nil
				}
			}
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("timed out waiting for ClusterProfile %s deletion", profileName)
		case <-ticker.C:
		}
	}
}

func buildTarGz(files map[string]string) ([]byte, error) {
	var buf bytes.Buffer
	gw := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gw)
	keys := make([]string, 0, len(files))
	for k := range files {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		content := []byte(files[k])
		hdr := &tar.Header{
			Name: k,
			Mode: 0o644,
			Size: int64(len(content)),
		}
		if err := tw.WriteHeader(hdr); err != nil {
			return nil, err
		}
		if _, err := tw.Write(content); err != nil {
			return nil, err
		}
	}
	if err := tw.Close(); err != nil {
		return nil, err
	}
	if err := gw.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func startLocalHelmRepo() (string, func()) {
	chartBytes, err := buildTarGz(map[string]string{
		"bench-chart/Chart.yaml": `apiVersion: v2
name: bench-chart
description: Sveltos benchmark chart
type: application
version: 1.0.0
appVersion: "1.0.0"
`,
		"bench-chart/values.yaml": `message: default
replicas: 1
`,
		"bench-chart/templates/configmap.yaml": `apiVersion: v1
kind: ConfigMap
metadata:
  name: {{ .Release.Name }}-cm
  namespace: {{ .Release.Namespace }}
data:
  message: {{ .Values.message | quote }}
  replicas: {{ .Values.replicas | quote }}
`,
	})
	must(err)

	sum := sha256.Sum256(chartBytes)
	digest := hex.EncodeToString(sum[:])

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	must(err)
	baseURL := fmt.Sprintf("http://%s", ln.Addr().String())

	indexYAML := fmt.Sprintf(`apiVersion: v1
entries:
  bench-chart:
  - apiVersion: v2
    appVersion: "1.0.0"
    created: "2026-01-01T00:00:00Z"
    description: Sveltos benchmark chart
    digest: %s
    name: bench-chart
    type: application
    urls:
    - %s/bench-chart-1.0.0.tgz
    version: 1.0.0
generated: "2026-01-01T00:00:00Z"
`, digest, baseURL)

	mux := http.NewServeMux()
	mux.HandleFunc("/index.yaml", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/x-yaml")
		_, _ = w.Write([]byte(indexYAML))
	})
	mux.HandleFunc("/bench-chart-1.0.0.tgz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/gzip")
		_, _ = w.Write(chartBytes)
	})

	srv := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() { _ = srv.Serve(ln) }()

	return baseURL, func() { _ = srv.Close() }
}

func analyzeTraceFile(path string, report *BenchReport) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()

	byName := map[string][]float64{}
	errCounts := map[string]int{}
	report.SpanSummaries = map[string]*SpanSummary{}

	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 1024*1024), 10*1024*1024)
	for scanner.Scan() {
		var rec struct {
			Name       string         `json:"name"`
			DurationMs float64        `json:"durationMs"`
			Status     string         `json:"status"`
			Attributes map[string]any `json:"attributes,omitempty"`
		}
		if err := json.Unmarshal(scanner.Bytes(), &rec); err != nil {
			continue
		}
		report.OtelSpansTotal++
		byName[rec.Name] = append(byName[rec.Name], rec.DurationMs)
		if rec.Status == "Error" {
			errCounts[rec.Name]++
		}
		if rec.Name == "k8s.api" || rec.Name == "k8s.discovery" {
			report.K8sAPICalls++
			if rec.Name == "k8s.discovery" {
				report.K8sDiscoveryCalls++
			}
			if code, ok := rec.Attributes["http.status_code"].(float64); ok && int(code) == 409 {
				report.K8s409Conflicts++
			}
		}
	}
	if err := scanner.Err(); err != nil {
		return err
	}

	for name, vals := range byName {
		sort.Float64s(vals)
		total := 0.0
		for _, v := range vals {
			total += v
		}
		n := len(vals)
		report.SpanSummaries[name] = &SpanSummary{
			Name:       name,
			Count:      n,
			TotalMs:    total,
			AvgMs:      total / float64(n),
			P50Ms:      percentile(vals, 0.50),
			P95Ms:      percentile(vals, 0.95),
			P99Ms:      percentile(vals, 0.99),
			MaxMs:      vals[n-1],
			ErrorCount: errCounts[name],
		}
	}
	return nil
}

func percentile(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(float64(len(sorted)-1) * p)
	return sorted[idx]
}

func printSummary(report *BenchReport) {
	fmt.Printf("\n================================================================================\n")
	fmt.Printf("BENCHMARK SUMMARY [%s] (Total Suite: %.1f ms)\n", report.Label, report.TotalDurationMs)
	fmt.Printf("================================================================================\n")
	fmt.Printf("%-32s %10s %8s %12s %s\n", "BENCHMARK", "TIME (ms)", "ITEMS", "ITEMS/SEC", "STATUS")
	for _, r := range report.Results {
		st := "PASS"
		if !r.Passed {
			st = "FAIL: " + r.Error
		}
		fmt.Printf("%-32s %10.1f %8d %12.1f %s\n", r.Name, r.DurationMs, r.Items, r.Throughput, st)
	}
	if len(report.SpanSummaries) > 0 {
		fmt.Printf("\n--- OpenTelemetry Span Breakdown (Total Spans: %d | K8s API: %d | Discovery: %d | 409s: %d) ---\n",
			report.OtelSpansTotal, report.K8sAPICalls, report.K8sDiscoveryCalls, report.K8s409Conflicts)
		names := make([]string, 0, len(report.SpanSummaries))
		for k := range report.SpanSummaries {
			names = append(names, k)
		}
		sort.Slice(names, func(i, j int) bool {
			return report.SpanSummaries[names[i]].TotalMs > report.SpanSummaries[names[j]].TotalMs
		})
		fmt.Printf("%-32s %7s %10s %8s %8s %8s %8s %5s\n", "SPAN", "COUNT", "TOTAL(ms)", "AVG", "P50", "P95", "MAX", "ERRS")
		for _, k := range names {
			s := report.SpanSummaries[k]
			fmt.Printf("%-32s %7d %10.1f %8.1f %8.1f %8.1f %8.1f %5d\n",
				s.Name, s.Count, s.TotalMs, s.AvgMs, s.P50Ms, s.P95Ms, s.MaxMs, s.ErrorCount)
		}
	}
}

func must(err error) {
	if err != nil {
		fatal("%v", err)
	}
}

func fatal(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "FATAL: "+format+"\n", args...)
	os.Exit(1)
}
