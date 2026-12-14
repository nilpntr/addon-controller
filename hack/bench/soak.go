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
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	configv1beta1 "github.com/projectsveltos/addon-controller/api/v1beta1"
	libsveltosv1beta1 "github.com/projectsveltos/libsveltos/api/v1beta1"
)

type PprofSample struct {
	ElapsedSec  float64 `json:"elapsedSec"`
	Goroutines  int     `json:"goroutines"`
	HeapAllocMB float64 `json:"heapAllocMB"`
	HeapInuseMB float64 `json:"heapInuseMB"`
	HeapObjects uint64  `json:"heapObjects"`
	NumGC       uint64  `json:"numGC"`
}

type SoakReport struct {
	Label             string         `json:"label"`
	DurationSec       float64        `json:"durationSec"`
	Clusters          int            `json:"clusters"`
	FanoutCycles      int64          `json:"fanoutCycles"`
	RaceDeleteCycles  int64          `json:"raceDeleteCycles"`
	RaceDeleteMaxMs   float64        `json:"raceDeleteMaxMs"`
	WorkloadCycles    int64          `json:"workloadCycles"`
	MultiTenantCycles int64          `json:"multiTenantCycles"`
	SecretTouchCycles int64          `json:"secretTouchCycles"`
	Errors            []string       `json:"errors"`
	LeakedSummaries   int            `json:"leakedSummaries"`
	LeakedConfigMaps  int            `json:"leakedConfigMaps"`
	BaselineSample    *PprofSample   `json:"baselineSample,omitempty"`
	PeakGoroutines    int            `json:"peakGoroutines"`
	PeakHeapAllocMB   float64        `json:"peakHeapAllocMB"`
	FinalSample       *PprofSample   `json:"finalSample,omitempty"`
	Samples           []PprofSample  `json:"samples"`
	Passed            bool           `json:"passed"`
}

var (
	reGoroutineHdr = regexp.MustCompile(`goroutine profile: total (\d+)`)
	reMemStatLine  = regexp.MustCompile(`^#\s+([A-Za-z0-9_]+)\s*=\s*(\d+)`)
)

func samplePprof(pprofAddr string, elapsed time.Duration, forceGC bool) (*PprofSample, error) {
	if pprofAddr == "" {
		return nil, nil
	}
	base := pprofAddr
	if !strings.HasPrefix(base, "http://") && !strings.HasPrefix(base, "https://") {
		base = "http://" + base
	}
	hc := &http.Client{Timeout: 5 * time.Second}

	s := &PprofSample{ElapsedSec: elapsed.Seconds()}

	resp, err := hc.Get(base + "/debug/pprof/goroutine?debug=1")
	if err != nil {
		return nil, err
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if m := reGoroutineHdr.FindSubmatch(body); len(m) == 2 {
		s.Goroutines, _ = strconv.Atoi(string(m[1]))
	}

	heapURL := base + "/debug/pprof/heap?debug=1"
	if forceGC {
		heapURL += "&gc=1"
	}
	hResp, err := hc.Get(heapURL)
	if err != nil {
		return s, err
	}
	hBody, _ := io.ReadAll(hResp.Body)
	hResp.Body.Close()
	for _, line := range strings.Split(string(hBody), "\n") {
		m := reMemStatLine.FindStringSubmatch(strings.TrimSpace(line))
		if len(m) != 3 {
			continue
		}
		v, _ := strconv.ParseUint(m[2], 10, 64)
		switch m[1] {
		case "Alloc":
			s.HeapAllocMB = float64(v) / (1024 * 1024)
		case "HeapInuse":
			s.HeapInuseMB = float64(v) / (1024 * 1024)
		case "HeapObjects":
			s.HeapObjects = v
		case "NumGC":
			s.NumGC = v
		}
	}
	return s, nil
}

func runMotherClusterSoak(ctx context.Context, c client.Client, ns, helmRepoURL string,
	clusters int, dur time.Duration, pprofAddr, reportPath, runLabel string) {

	fmt.Printf("\n================================================================================\n")
	fmt.Printf("[%s] STARTING MOTHER-CLUSTER CHAOS & SOAK TEST (duration=%s, clusters=%d)\n", runLabel, dur, clusters)
	fmt.Printf("================================================================================\n")

	start := time.Now()
	report := &SoakReport{
		Label:    runLabel,
		Clusters: clusters,
	}

	if baseSample, err := samplePprof(pprofAddr, 0, true); err == nil && baseSample != nil {
		report.BaselineSample = baseSample
		report.PeakGoroutines = baseSample.Goroutines
		report.PeakHeapAllocMB = baseSample.HeapAllocMB
		fmt.Printf("[soak] baseline pprof: goroutines=%d heapAlloc=%.1fMB heapInuse=%.1fMB objs=%d\n",
			baseSample.Goroutines, baseSample.HeapAllocMB, baseSample.HeapInuseMB, baseSample.HeapObjects)
	}

	soakCtx, cancelSoak := context.WithTimeout(ctx, dur)
	defer cancelSoak()

	var (
		errMu     sync.Mutex
		raceMaxNs atomic.Int64
	)
	recordErr := func(worker string, err error) {
		if err == nil || soakCtx.Err() != nil {
			return
		}
		errMu.Lock()
		msg := fmt.Sprintf("[%s @ %.1fs] %v", worker, time.Since(start).Seconds(), err)
		fmt.Printf("  ERROR: %s\n", msg)
		if len(report.Errors) < 50 {
			report.Errors = append(report.Errors, msg)
		}
		errMu.Unlock()
	}

	// Background pprof sampler every 15s
	samplerDone := make(chan struct{})
	go func() {
		defer close(samplerDone)
		ticker := time.NewTicker(15 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-soakCtx.Done():
				return
			case <-ticker.C:
				if s, err := samplePprof(pprofAddr, time.Since(start), false); err == nil && s != nil {
					report.Samples = append(report.Samples, *s)
					if s.Goroutines > report.PeakGoroutines {
						report.PeakGoroutines = s.Goroutines
					}
					if s.HeapAllocMB > report.PeakHeapAllocMB {
						report.PeakHeapAllocMB = s.HeapAllocMB
					}
					fmt.Printf("[soak @ %5.1fs] goroutines=%d heap=%.1fMB inuse=%.1fMB | fanout=%d raceDel=%d work=%d mt=%d\n",
						s.ElapsedSec, s.Goroutines, s.HeapAllocMB, s.HeapInuseMB,
						atomic.LoadInt64(&report.FanoutCycles),
						atomic.LoadInt64(&report.RaceDeleteCycles),
						atomic.LoadInt64(&report.WorkloadCycles),
						atomic.LoadInt64(&report.MultiTenantCycles))
				}
			}
		}
	}()

	var wg sync.WaitGroup

	// Worker 1: ArgoCD/Flux-labeled N-cluster fan-out + rapid mid-flight mutation + full delete
	wg.Add(1)
	go func() {
		defer wg.Done()
		iter := 0
		for soakCtx.Err() == nil {
			iter++
			profName := fmt.Sprintf("bench-soak-fanout-%d", iter)
			opCtx, cancel := context.WithTimeout(ctx, 45*time.Second)

			// Build 5 templated CMs per cluster
			data := make(map[string]string, 5)
			for i := 0; i < 5; i++ {
				data[fmt.Sprintf("cm-%02d.yaml", i)] = fmt.Sprintf(`apiVersion: v1
kind: ConfigMap
metadata:
  name: %s-%02d
  namespace: {{ index .Cluster.metadata.labels "target-ns" }}
data:
  rev: "v1"
  cluster: "{{ .Cluster.metadata.name }}"
`, profName, i)
			}
			cm := &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{
					Name:        profName + "-src",
					Namespace:   ns,
					Annotations: map[string]string{"projectsveltos.io/template": "true"},
				},
				Data: data,
			}
			if err := upsert(opCtx, c, cm, func(e client.Object) {
				cur := e.(*corev1.ConfigMap)
				cur.Annotations = cm.Annotations
				cur.Data = data
			}); err != nil {
				cancel()
				recordErr("fanout-cm", err)
				continue
			}

			cp := &configv1beta1.ClusterProfile{
				ObjectMeta: metav1.ObjectMeta{
					Name: profName,
					Labels: map[string]string{
						"bench":                        "true",
						"sveltos-bench":                "true",
						"app.kubernetes.io/managed-by": "argocd",
						"argocd.argoproj.io/instance":  "rtl-mother",
						"fluxcd.io/kustomization":      "platform-core",
					},
					Annotations: map[string]string{
						"rtl.nl/soak-iter": strconv.Itoa(iter),
					},
				},
				Spec: configv1beta1.Spec{
					ClusterSelector: libsveltosv1beta1.Selector{
						LabelSelector: metav1.LabelSelector{MatchLabels: map[string]string{"bench": "true"}},
					},
					SyncMode: configv1beta1.SyncModeContinuous,
					PolicyRefs: []configv1beta1.PolicyRef{
						{Kind: "ConfigMap", Name: cm.Name, Namespace: ns, DeploymentType: configv1beta1.DeploymentTypeRemote},
					},
				},
			}
			if err := c.Create(opCtx, cp); err != nil {
				cancel()
				recordErr("fanout-create", err)
				continue
			}

			// Mutate source ConfigMap quickly mid-deploy to hammer dirty re-enqueue + fastPatcher
			time.Sleep(40 * time.Millisecond)
			curCM := &corev1.ConfigMap{}
			if err := c.Get(opCtx, types.NamespacedName{Namespace: ns, Name: cm.Name}, curCM); err == nil {
				for k, v := range curCM.Data {
					curCM.Data[k] = strings.ReplaceAll(v, `rev: "v1"`, `rev: "v2"`)
				}
				_ = c.Update(opCtx, curCM)
			}

			if err := waitClusterSummariesProvisioned(opCtx, c, ns, profName, clusters, libsveltosv1beta1.FeatureResources, nil); err != nil {
				recordErr("fanout-wait", err)
			} else {
				// Spot-check updated v2 value on cluster-0
				gotCM := &corev1.ConfigMap{}
				targetNS := fmt.Sprintf("%s-t-0", ns)
				if err := c.Get(opCtx, types.NamespacedName{Namespace: targetNS, Name: profName + "-00"}, gotCM); err != nil {
					recordErr("fanout-verify", err)
				} else if gotCM.Data["rev"] != "v2" {
					// Give a brief settle window if v1 had just finished right before v2 update landed
					deadline := time.Now().Add(5 * time.Second)
					for time.Now().Before(deadline) {
						time.Sleep(25 * time.Millisecond)
						if err := c.Get(opCtx, types.NamespacedName{Namespace: targetNS, Name: profName + "-00"}, gotCM); err == nil && gotCM.Data["rev"] == "v2" {
							break
						}
					}
					if gotCM.Data["rev"] != "v2" {
						recordErr("fanout-verify", fmt.Errorf("expected rev=v2 on %s, got %q", profName, gotCM.Data["rev"]))
					}
				}
			}

			if err := deleteProfileAndWait(opCtx, c, profName, ns); err != nil {
				recordErr("fanout-delete", err)
			}
			_ = c.Delete(opCtx, cm)
			cancel()
			atomic.AddInt64(&report.FanoutCycles, 1)
		}
	}()

	// Worker 2: Delete-during-deploy race torture (ensures zero 10s stalls & zero stuck finalizers)
	wg.Add(1)
	go func() {
		defer wg.Done()
		iter := 0
		for soakCtx.Err() == nil {
			iter++
			profName := fmt.Sprintf("bench-soak-race-%d", iter)
			opCtx, cancel := context.WithTimeout(ctx, 30*time.Second)

			cm := &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{
					Name:        profName + "-src",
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
  k: "v"
`, profName),
				},
			}
			if err := upsert(opCtx, c, cm, func(e client.Object) {
				cur := e.(*corev1.ConfigMap)
				cur.Annotations = cm.Annotations
				cur.Data = cm.Data
			}); err != nil {
				cancel()
				recordErr("race-cm", err)
				continue
			}

			cp := &configv1beta1.ClusterProfile{
				ObjectMeta: metav1.ObjectMeta{
					Name: profName,
					Labels: map[string]string{
						"bench":                        "true",
						"sveltos-bench":                "true",
						"app.kubernetes.io/managed-by": "flux",
					},
				},
				Spec: configv1beta1.Spec{
					ClusterSelector: libsveltosv1beta1.Selector{
						LabelSelector: metav1.LabelSelector{MatchLabels: map[string]string{"bench": "true"}},
					},
					SyncMode: configv1beta1.SyncModeContinuous,
					PolicyRefs: []configv1beta1.PolicyRef{
						{Kind: "ConfigMap", Name: cm.Name, Namespace: ns, DeploymentType: configv1beta1.DeploymentTypeRemote},
					},
				},
			}
			if err := c.Create(opCtx, cp); err != nil {
				cancel()
				recordErr("race-create", err)
				continue
			}

			// Deliberately delete mid-deploy (35ms in!) to hammer reconcileDelete vs in-flight deploy wakeup
			time.Sleep(35 * time.Millisecond)
			delStart := time.Now()
			if err := deleteProfileAndWait(opCtx, c, profName, ns); err != nil {
				recordErr("race-delete", err)
			} else {
				delNs := time.Since(delStart).Nanoseconds()
				for {
					prev := raceMaxNs.Load()
					if delNs <= prev || raceMaxNs.CompareAndSwap(prev, delNs) {
						break
					}
				}
			}
			_ = c.Delete(opCtx, cm)
			cancel()
			atomic.AddInt64(&report.RaceDeleteCycles, 1)
		}
	}()

	// Worker 3: Concurrent Helm + Kustomize + Lua + Lua health checks
	wg.Add(1)
	go func() {
		defer wg.Done()
		iter := 0
		for soakCtx.Err() == nil {
			iter++
			opCtx, cancel := context.WithTimeout(ctx, 60*time.Second)

			var subWG sync.WaitGroup
			subWG.Add(3)
			go func(id int) {
				defer subWG.Done()
				hp := fmt.Sprintf("bench-soak-helm-%d", id)
				if err := benchHelmInstall(opCtx, c, ns, hp, "cluster-0", helmRepoURL); err != nil {
					recordErr("soak-helm-install", err)
				} else if err := benchHelmUpgrade(opCtx, c, ns, hp, "cluster-0"); err != nil {
					recordErr("soak-helm-upgrade", err)
				}
				if err := deleteProfileAndWait(opCtx, c, hp, ns); err != nil {
					recordErr("soak-helm-delete", err)
				}
			}(iter)

			go func(id int) {
				defer subWG.Done()
				kp := fmt.Sprintf("bench-soak-kust-%d", id)
				if err := benchKustomize(opCtx, c, ns, kp, min(clusters, 10)); err != nil {
					recordErr("soak-kustomize", err)
				}
				if err := deleteProfileAndWait(opCtx, c, kp, ns); err != nil {
					recordErr("soak-kust-delete", err)
				}
			}(iter)

			go func(id int) {
				defer subWG.Done()
				lp := fmt.Sprintf("bench-soak-lua-%d", id)
				if err := benchLuaAndTemplates(opCtx, c, ns, lp, min(clusters, 10)); err != nil {
					recordErr("soak-lua", err)
				}
				if err := deleteProfileAndWait(opCtx, c, lp, ns); err != nil {
					recordErr("soak-lua-delete", err)
				}
			}(iter)

			subWG.Wait()
			cancel()
			atomic.AddInt64(&report.WorkloadCycles, 1)
		}
	}()

	// Worker 4: Multi-tenant overlapping ClusterProfiles + periodic kubeconfig Secret touch
	wg.Add(1)
	go func() {
		defer wg.Done()
		iter := 0
		for soakCtx.Err() == nil {
			iter++
			opCtx, cancel := context.WithTimeout(ctx, 45*time.Second)

			// Run 6 overlapping profiles simultaneously to hammer ClusterConfiguration locks
			var subWG sync.WaitGroup
			for p := 0; p < 6; p++ {
				subWG.Add(1)
				go func(id, pidx int) {
					defer subWG.Done()
					name := fmt.Sprintf("bench-soak-mt-%d-%d", id, pidx)
					group := fmt.Sprintf("g%d", pidx%5)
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
  owner: "%s"
`, name, name),
						},
					}
					if err := upsert(opCtx, c, cm, func(e client.Object) {
				cur := e.(*corev1.ConfigMap)
				cur.Annotations = cm.Annotations
				cur.Data = cm.Data
			}); err != nil {
						recordErr("mt-cm", err)
						return
					}
					cp := &configv1beta1.ClusterProfile{
						ObjectMeta: metav1.ObjectMeta{
							Name: name,
							Labels: map[string]string{
								"bench":         "true",
								"sveltos-bench": "true",
								"tenant":        fmt.Sprintf("tenant-%d", pidx),
							},
						},
						Spec: configv1beta1.Spec{
							ClusterSelector: libsveltosv1beta1.Selector{
								LabelSelector: metav1.LabelSelector{MatchLabels: map[string]string{"mp-group": group}},
							},
							SyncMode: configv1beta1.SyncModeContinuous,
							PolicyRefs: []configv1beta1.PolicyRef{
								{Kind: "ConfigMap", Name: cm.Name, Namespace: ns, DeploymentType: configv1beta1.DeploymentTypeRemote},
							},
						},
					}
					if err := c.Create(opCtx, cp); err != nil {
						recordErr("mt-create", err)
						return
					}
					expected := clusters / 5
					if err := waitClusterSummariesProvisioned(opCtx, c, ns, name, expected, libsveltosv1beta1.FeatureResources, nil); err != nil {
						recordErr("mt-wait", err)
					}
					if err := deleteProfileAndWait(opCtx, c, name, ns); err != nil {
						recordErr("mt-delete", err)
					}
					_ = c.Delete(opCtx, cm)
				}(iter, p)
			}
			subWG.Wait()

			// Touch cluster-1 kubeconfig Secret annotation to exercise Secret watch/re-read paths
			sec := &corev1.Secret{}
			if err := c.Get(opCtx, types.NamespacedName{Namespace: ns, Name: "cluster-1-sveltos-kubeconfig"}, sec); err == nil {
				if sec.Annotations == nil {
					sec.Annotations = map[string]string{}
				}
				sec.Annotations["rtl.nl/soak-touch"] = strconv.Itoa(iter)
				if err := c.Update(opCtx, sec); err != nil && !apierrors.IsConflict(err) {
					recordErr("secret-touch", err)
				} else {
					atomic.AddInt64(&report.SecretTouchCycles, 1)
				}
			}

			cancel()
			atomic.AddInt64(&report.MultiTenantCycles, 1)
		}
	}()

	wg.Wait()
	<-samplerDone

	// Quiesce & verify zero leaked resources
	fmt.Println("\n[soak] All chaos workers stopped; verifying zero leaked resources and measuring post-GC pprof...")
	_ = cleanupBenchProfiles(ctx, c)
	time.Sleep(3 * time.Second)

	var csList configv1beta1.ClusterSummaryList
	if err := c.List(ctx, &csList, client.InNamespace(ns)); err == nil {
		report.LeakedSummaries = len(csList.Items)
	}
	leakedCMs := 0
	for i := 0; i < clusters; i++ {
		var cmList corev1.ConfigMapList
		if err := c.List(ctx, &cmList, client.InNamespace(fmt.Sprintf("%s-t-%d", ns, i))); err == nil {
			for j := range cmList.Items {
				if strings.HasPrefix(cmList.Items[j].Name, "bench-") {
					leakedCMs++
				}
			}
		}
	}
	report.LeakedConfigMaps = leakedCMs

	if finalSample, err := samplePprof(pprofAddr, time.Since(start), true); err == nil && finalSample != nil {
		report.FinalSample = finalSample
	}

	report.DurationSec = time.Since(start).Seconds()
	report.RaceDeleteMaxMs = float64(raceMaxNs.Load()) / 1e6
	report.Passed = len(report.Errors) == 0 && report.LeakedSummaries == 0 && report.LeakedConfigMaps == 0

	fmt.Printf("\n================================================================================\n")
	fmt.Printf("MOTHER-CLUSTER SOAK SUMMARY [%s] (%.1fs, %d clusters) -> %s\n",
		runLabel, report.DurationSec, clusters, map[bool]string{true: "PASS", false: "FAIL"}[report.Passed])
	fmt.Printf("================================================================================\n")
	fmt.Printf("  Labeled 30c Fan-Out + Mutation cycles : %d\n", report.FanoutCycles)
	fmt.Printf("  Delete-During-Deploy race cycles      : %d (max delete: %.1f ms)\n", report.RaceDeleteCycles, report.RaceDeleteMaxMs)
	fmt.Printf("  Concurrent Helm+Kust+Lua cycles       : %d\n", report.WorkloadCycles)
	fmt.Printf("  Multi-Tenant 6x overlapping cycles    : %d\n", report.MultiTenantCycles)
	fmt.Printf("  Kubeconfig Secret touch cycles        : %d\n", report.SecretTouchCycles)
	fmt.Printf("  Errors                                : %d\n", len(report.Errors))
	fmt.Printf("  Leaked ClusterSummaries / ConfigMaps  : %d / %d\n", report.LeakedSummaries, report.LeakedConfigMaps)
	if report.BaselineSample != nil && report.FinalSample != nil {
		fmt.Printf("  Goroutines (base -> peak -> post-GC)  : %d -> %d -> %d\n",
			report.BaselineSample.Goroutines, report.PeakGoroutines, report.FinalSample.Goroutines)
		fmt.Printf("  HeapAlloc  (base -> peak -> post-GC)  : %.1f MB -> %.1f MB -> %.1f MB\n",
			report.BaselineSample.HeapAllocMB, report.PeakHeapAllocMB, report.FinalSample.HeapAllocMB)
		fmt.Printf("  HeapInuse  (base -> post-GC)          : %.1f MB -> %.1f MB (NumGC=%d)\n",
			report.BaselineSample.HeapInuseMB, report.FinalSample.HeapInuseMB, report.FinalSample.NumGC)
	}
	fmt.Println("================================================================================")

	if reportPath != "" {
		raw, _ := json.MarshalIndent(report, "", "  ")
		_ = os.WriteFile(reportPath, raw, 0o644)
		fmt.Printf("Wrote soak report to %s\n", reportPath)
	}
	if !report.Passed {
		os.Exit(1)
	}
}
