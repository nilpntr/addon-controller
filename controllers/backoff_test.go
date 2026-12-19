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
	"errors"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/event"

	libsveltosv1beta1 "github.com/projectsveltos/libsveltos/api/v1beta1"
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
