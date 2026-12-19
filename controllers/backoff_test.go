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
	"context"
	"errors"
	"testing"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/event"

	configv1beta1 "github.com/projectsveltos/addon-controller/api/v1beta1"
	libsveltosv1beta1 "github.com/projectsveltos/libsveltos/api/v1beta1"
	libsveltosset "github.com/projectsveltos/libsveltos/lib/set"
)

func TestNotifyDeployerCompleteFailureBackoff(t *testing.T) {
	origBase := deployerFailBackoffBase
	deployerFailBackoffBase = 40 * time.Millisecond
	t.Cleanup(func() { deployerFailBackoffBase = origBase })

	r := &ClusterSummaryReconciler{
		GenericEvents: make(chan event.GenericEvent, 16),
	}

	authErr := errors.New("the server has asked for the client to provide credentials")

	// Failure #1 wakes immediately (0ms) so transient 401 right after token rotation recovers at once.
	start := time.Now()
	r.NotifyDeployerComplete("ns", "c", "cs-eks", "Resources", libsveltosv1beta1.ClusterTypeCapi, false, authErr)
	select {
	case <-r.GenericEvents:
		if time.Since(start) > 25*time.Millisecond {
			t.Fatalf("expected first failure to wake immediately, took %v", time.Since(start))
		}
	case <-time.After(200 * time.Millisecond):
		t.Fatal("timed out waiting for first failure wakeup")
	}

	// Failure #2 applies base backoff (40ms) instead of spinning at 0ms.
	start = time.Now()
	r.NotifyDeployerComplete("ns", "c", "cs-eks", "Resources", libsveltosv1beta1.ClusterTypeCapi, false, authErr)
	select {
	case <-r.GenericEvents:
		if elapsed := time.Since(start); elapsed < 25*time.Millisecond {
			t.Fatalf("expected second failure to wait backoff, woke in %v", elapsed)
		}
	case <-time.After(300 * time.Millisecond):
		t.Fatal("timed out waiting for backed-off failure #2 wakeup")
	}

	// Failure #3 doubles backoff (80ms); a subsequent success immediately cancels the timer and wakes at once.
	r.NotifyDeployerComplete("ns", "c", "cs-eks", "Resources", libsveltosv1beta1.ClusterTypeCapi, false, authErr)
	start = time.Now()
	r.NotifyDeployerComplete("ns", "c", "cs-eks", "Resources", libsveltosv1beta1.ClusterTypeCapi, false, nil)
	select {
	case <-r.GenericEvents:
		if elapsed := time.Since(start); elapsed > 25*time.Millisecond {
			t.Fatalf("expected success to wake immediately, took %v", elapsed)
		}
	case <-time.After(200 * time.Millisecond):
		t.Fatal("timed out waiting for success wakeup")
	}

	// After success reset, next failure #1 again wakes immediately.
	start = time.Now()
	r.NotifyDeployerComplete("ns", "c", "cs-eks", "Resources", libsveltosv1beta1.ClusterTypeCapi, false, authErr)
	select {
	case <-r.GenericEvents:
		if elapsed := time.Since(start); elapsed > 25*time.Millisecond {
			t.Fatalf("expected post-reset failure #1 to wake immediately, took %v", elapsed)
		}
	case <-time.After(200 * time.Millisecond):
		t.Fatal("timed out waiting for post-reset failure #1 wakeup")
	}

	// Build up deploy failure count on Resources, then verify:
	// (a) a Helm success does NOT reset Resources backoff, and
	// (b) an undeploy (cleanup=true) failure #1 still wakes immediately (independent key).
	r.NotifyDeployerComplete("ns", "c", "cs-eks", "Resources", libsveltosv1beta1.ClusterTypeCapi, false, authErr) // count=2 (40ms)
	r.NotifyDeployerComplete("ns", "c", "cs-eks", "Helm", libsveltosv1beta1.ClusterTypeCapi, false, nil)          // Helm success wakes immediately
	select {
	case <-r.GenericEvents:
	case <-time.After(200 * time.Millisecond):
		t.Fatal("timed out waiting for Helm success wakeup")
	}

	start = time.Now()
	r.NotifyDeployerComplete("ns", "c", "cs-eks", "Resources", libsveltosv1beta1.ClusterTypeCapi, true, authErr) // cleanup=true failure #1 -> 0ms
	select {
	case <-r.GenericEvents:
		if elapsed := time.Since(start); elapsed > 25*time.Millisecond {
			t.Fatalf("expected undeploy failure #1 to wake immediately despite deploy failures, took %v", elapsed)
		}
	case <-time.After(200 * time.Millisecond):
		t.Fatal("timed out waiting for undeploy failure #1 wakeup")
	}

	// Clean up any pending timers.
	r.clearDeployerFailureBackoff(types.NamespacedName{Namespace: "ns", Name: "cs-eks"})
}

func TestWakeClusterSummariesInFailureBackoff(t *testing.T) {
	origBase := deployerFailBackoffBase
	deployerFailBackoffBase = 5 * time.Second
	t.Cleanup(func() { deployerFailBackoffBase = origBase })

	r := &ClusterSummaryReconciler{
		Logger:        logr.Discard(),
		ReferenceMap:  make(map[corev1.ObjectReference]*libsveltosset.Set),
		GenericEvents: make(chan event.GenericEvent, 16),
	}
	authErr := errors.New("401 unauthorized")

	// Trigger backoff timers on ns-a (clusters c1 and c2) and ns-b (cluster c3).
	r.NotifyDeployerComplete("ns-a", "c1", "cs-1", "Resources", libsveltosv1beta1.ClusterTypeCapi, false, authErr)
	r.NotifyDeployerComplete("ns-a", "c1", "cs-1", "Resources", libsveltosv1beta1.ClusterTypeCapi, false, authErr)
	r.NotifyDeployerComplete("ns-a", "c2", "cs-2", "Resources", libsveltosv1beta1.ClusterTypeCapi, false, authErr)
	r.NotifyDeployerComplete("ns-a", "c2", "cs-2", "Resources", libsveltosv1beta1.ClusterTypeCapi, false, authErr)
	r.NotifyDeployerComplete("ns-b", "c3", "cs-3", "Resources", libsveltosv1beta1.ClusterTypeCapi, false, authErr)
	r.NotifyDeployerComplete("ns-b", "c3", "cs-3", "Resources", libsveltosv1beta1.ClusterTypeCapi, false, authErr)

	// Unrelated Secret in ns-a must NOT wake any ClusterSummary.
	unrelated := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: "ns-a", Name: "app-tls"}}
	if reqs := r.requeueClusterSummaryForReference(context.Background(), unrelated); len(reqs) != 0 {
		t.Fatalf("unrelated secret must not wake backoff entries, got %+v", reqs)
	}

	// Drive full requeueClusterSummaryForReference path with c1-kubeconfig (verifies no PolicyMux deadlock
	// and that ONLY c1's ClusterSummary is woken, leaving c2 and ns-b/c3 untouched).
	c1Secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: "ns-a", Name: "c1-kubeconfig"}}
	reqs := r.requeueClusterSummaryForReference(context.Background(), c1Secret)
	if len(reqs) != 1 || reqs[0].NamespacedName != (types.NamespacedName{Namespace: "ns-a", Name: "cs-1"}) {
		t.Fatalf("expected only ns-a/cs-1 to be woken by c1-kubeconfig, got %+v", reqs)
	}
	// Second wake on c1-kubeconfig must be empty because backoff state was cleared.
	if again := r.requeueClusterSummaryForReference(context.Background(), c1Secret); len(again) != 0 {
		t.Fatalf("expected empty wake after clearing ns-a/c1, got %+v", again)
	}
	// Sveltos kubeconfig suffix (-sveltos-kubeconfig) must wake c2 cleanly.
	c2Secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: "ns-a", Name: "c2-sveltos-kubeconfig"}}
	reqs2 := r.requeueClusterSummaryForReference(context.Background(), c2Secret)
	if len(reqs2) != 1 || reqs2[0].NamespacedName != (types.NamespacedName{Namespace: "ns-a", Name: "cs-2"}) {
		t.Fatalf("expected ns-a/cs-2 to be woken by c2-sveltos-kubeconfig, got %+v", reqs2)
	}
	// Clean up ns-b/cs-3 timer.
	r.clearDeployerFailureBackoff(types.NamespacedName{Namespace: "ns-b", Name: "cs-3"})
}

func TestRecentlyProvisionedDependsOnShortCircuit(t *testing.T) {
	r := &ClusterSummaryReconciler{}
	key := types.NamespacedName{Namespace: "ns", Name: "t1-cs"}

	provisionedCS := &configv1beta1.ClusterSummary{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:       "ns",
			Name:            "t1-cs",
			UID:             "uid-1",
			Generation:      2,
			ResourceVersion: "100",
		},
		Spec: configv1beta1.ClusterSummarySpec{
			ClusterProfileSpec: configv1beta1.Spec{
				PolicyRefs: []configv1beta1.PolicyRef{{Name: "cm", Namespace: "ns", Kind: "ConfigMap"}},
			},
		},
		Status: configv1beta1.ClusterSummaryStatus{
			FeatureSummaries: []configv1beta1.FeatureSummary{
				{FeatureID: libsveltosv1beta1.FeatureResources, Status: libsveltosv1beta1.FeatureStatusProvisioned},
			},
		},
	}
	r.recordWrittenRV(key, provisionedCS)

	// Stale informer copy (older RV, same UID & Generation) short-circuits.
	stale := &configv1beta1.ClusterSummary{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:       "ns",
			Name:            "t1-cs",
			UID:             "uid-1",
			Generation:      2,
			ResourceVersion: "95",
		},
	}
	if !r.isRecentlyProvisioned(key, stale) {
		t.Fatal("expected stale informer copy with older RV and matching UID/Generation to short-circuit")
	}

	// Newer generation must NOT short-circuit.
	newerGen := stale.DeepCopy()
	newerGen.Generation = 3
	if r.isRecentlyProvisioned(key, newerGen) {
		t.Fatal("newer generation must not short-circuit")
	}

	// Equal RV must NOT short-circuit (the informer already holds rec.rv and says not Provisioned).
	equalRV := stale.DeepCopy()
	equalRV.ResourceVersion = "100"
	if r.isRecentlyProvisioned(key, equalRV) {
		t.Fatal("equal RV must not short-circuit")
	}

	// Newer RV must NOT short-circuit (status may have moved away from Provisioned).
	newerRV := stale.DeepCopy()
	newerRV.ResourceVersion = "101"
	if r.isRecentlyProvisioned(key, newerRV) {
		t.Fatal("newer RV must not short-circuit")
	}

	// Different UID (recreated object) must NOT short-circuit.
	otherUID := stale.DeepCopy()
	otherUID.UID = "uid-2"
	if r.isRecentlyProvisioned(key, otherUID) {
		t.Fatal("different UID must not short-circuit")
	}

	// Deleting object must NOT short-circuit.
	now := metav1.Now()
	deleting := stale.DeepCopy()
	deleting.DeletionTimestamp = &now
	if r.isRecentlyProvisioned(key, deleting) {
		t.Fatal("deleting ClusterSummary must not short-circuit")
	}
}
