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
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func makeTestCM(ns, name, rv string) *unstructured.Unstructured {
	u := &unstructured.Unstructured{}
	u.SetAPIVersion("v1")
	u.SetKind("ConfigMap")
	u.SetNamespace(ns)
	u.SetName(name)
	u.SetResourceVersion(rv)
	// ConfigMaps always have Generation == 0 in Kubernetes.
	u.SetGeneration(0)
	return u
}

func TestDiscardingStoreReplaceInitialSilentAndRelistDiffs(t *testing.T) {
	type evt struct {
		name      string
		hasOldGen bool
		rv        string
	}
	var events []evt
	store := newDiscardingStore(func(oldGen *int64, obj client.Object) {
		events = append(events, evt{
			name:      obj.GetName(),
			hasOldGen: oldGen != nil,
			rv:        obj.GetResourceVersion(),
		})
	})

	// 1. Initial sync seeds state without firing a startup storm.
	if err := store.Replace([]interface{}{
		makeTestCM("default", "cm-a", "1"),
		makeTestCM("default", "cm-b", "2"),
	}, "2"); err != nil {
		t.Fatalf("initial Replace: %v", err)
	}
	if len(events) != 0 {
		t.Fatalf("expected 0 events on initial Replace, got %+v", events)
	}

	// 2. Subsequent relist after watch gap:
	//    - cm-a unchanged (RV=1) -> silent
	//    - cm-b updated (RV=2 -> RV=5, generation still 0) -> notified with oldGen != nil
	//    - cm-c added (RV=6) -> notified with oldGen == nil
	//    - Wait: also test delete of cm-a in step 3, or delete cm-b? Let's delete cm-a right now!
	if err := store.Replace([]interface{}{
		makeTestCM("default", "cm-b", "5"),
		makeTestCM("default", "cm-c", "6"),
	}, "6"); err != nil {
		t.Fatalf("relist Replace: %v", err)
	}

	byName := make(map[string]evt, len(events))
	for _, e := range events {
		byName[e.name] = e
	}
	if len(events) != 3 {
		t.Fatalf("expected 3 diff events (update cm-b, add cm-c, delete cm-a), got %+v", events)
	}
	if e, ok := byName["cm-b"]; !ok || !e.hasOldGen || e.rv != "5" {
		t.Fatalf("expected ConfigMap RV-only update for cm-b, got %+v", e)
	}
	if e, ok := byName["cm-c"]; !ok || e.hasOldGen || e.rv != "6" {
		t.Fatalf("expected Add event for cm-c, got %+v", e)
	}
	if e, ok := byName["cm-a"]; !ok || e.hasOldGen || e.rv != "" {
		t.Fatalf("expected synthesized Delete event for cm-a, got %+v", e)
	}

	// 3. Third relist with identical objects must emit 0 events (cm-a was pruned).
	events = nil
	if err := store.Replace([]interface{}{
		makeTestCM("default", "cm-b", "5"),
		makeTestCM("default", "cm-c", "6"),
	}, "6"); err != nil {
		t.Fatalf("third Replace: %v", err)
	}
	if len(events) != 0 {
		t.Fatalf("expected 0 events on steady-state relist, got %+v", events)
	}
}
