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

package k8scache

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	memory "k8s.io/client-go/discovery/cached"
	fakediscovery "k8s.io/client-go/discovery/fake"
	"k8s.io/client-go/restmapper"
	k8stesting "k8s.io/client-go/testing"
)

func TestEntryAppliedStateConcurrencyAndBounds(t *testing.T) {
	e := &Entry{}
	gvk := schema.GroupVersionKind{Version: "v1", Kind: "ConfigMap"}

	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 400; i++ {
				key := AppliedObjectKey{
					GVK:       gvk,
					Namespace: "default",
					Name:      fmt.Sprintf("cm-%d-%d", id, i),
				}
				st := AppliedObjectState{
					UID:             types.UID(fmt.Sprintf("uid-%d-%d", id, i)),
					ResourceVersion: fmt.Sprintf("%d", i+1),
					PolicyHash:      "sha256:abc",
					OwnerKind:       "ClusterProfile",
					OwnerName:       "cp1",
					RefKind:         "ConfigMap",
					RefNamespace:    "default",
					RefName:         "src",
				}
				e.SetAppliedState(key, st)
				_, _ = e.GetAppliedState(key)
				if i%5 == 0 {
					e.ForgetAppliedState(key)
				}
				if i%11 == 0 {
					e.RecordAppliedConflict(key, 50*time.Millisecond)
					_ = e.IsAppliedCoolingDown(key)
				}
			}
		}(g)
	}
	wg.Wait()

	e.appliedMu.RLock()
	size := len(e.appliedStates)
	e.appliedMu.RUnlock()
	if size > maxAppliedStates {
		t.Fatalf("appliedStates exceeded cap: %d > %d", size, maxAppliedStates)
	}

	// Empty RV must be ignored.
	emptyKey := AppliedObjectKey{GVK: gvk, Namespace: "default", Name: "empty-rv"}
	e.SetAppliedState(emptyKey, AppliedObjectState{ResourceVersion: ""})
	if _, ok := e.GetAppliedState(emptyKey); ok {
		t.Fatalf("expected empty RV not to be stored")
	}

	// Conflict cooldown expires cleanly.
	coolKey := AppliedObjectKey{GVK: gvk, Namespace: "default", Name: "cool-cm"}
	e.SetAppliedState(coolKey, AppliedObjectState{ResourceVersion: "9"})
	e.RecordAppliedConflict(coolKey, 30*time.Millisecond)
	if _, ok := e.GetAppliedState(coolKey); ok {
		t.Fatalf("expected conflict to forget applied state")
	}
	if !e.IsAppliedCoolingDown(coolKey) {
		t.Fatalf("expected cooldown active immediately after conflict")
	}
	time.Sleep(45 * time.Millisecond)
	if e.IsAppliedCoolingDown(coolKey) {
		t.Fatalf("expected cooldown to expire")
	}
}

func TestResettableEntryMapperClearsMappingCacheAndBumpsGen(t *testing.T) {
	gvk := schema.GroupVersionKind{Version: "v1", Kind: "ConfigMap"}
	cachedDC := memory.NewMemCacheClient(&fakediscovery.FakeDiscovery{Fake: &k8stesting.Fake{}})
	e := &Entry{
		Mapper: restmapper.NewDeferredDiscoveryRESTMapper(cachedDC),
		mappings: map[schema.GroupVersionKind]*meta.RESTMapping{
			gvk: {Scope: meta.RESTScopeNamespace},
		},
	}
	gen0 := e.mappingGen
	rm := e.ResettableMapper()
	rm.Reset()

	e.mappingMu.RLock()
	gen1 := e.mappingGen
	remaining := len(e.mappings)
	e.mappingMu.RUnlock()
	if gen1 != gen0+1 {
		t.Fatalf("expected mappingGen to increment on ResettableMapper.Reset, got %d -> %d", gen0, gen1)
	}
	if remaining != 0 {
		t.Fatalf("expected mappings cleared on ResettableMapper.Reset, got %d entries", remaining)
	}
}
