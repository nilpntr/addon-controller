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
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	memory "k8s.io/client-go/discovery/cached"
	fakediscovery "k8s.io/client-go/discovery/fake"
	"k8s.io/client-go/rest"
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

	b := e.stateBucket()
	b.appliedMu.RLock()
	size := len(b.appliedStates)
	b.appliedMu.RUnlock()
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

func TestShardedHTTPClientAndPatchApplyMetadata(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/api/v1/namespaces/default/configmaps/cm-conflict" {
			w.WriteHeader(http.StatusConflict)
			_, _ = w.Write([]byte(`{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"Conflict","code":409,"message":"conflict"}`))
			return
		}
		if r.Method != http.MethodPatch ||
			r.URL.Path != "/api/v1/namespaces/default/configmaps/cm-ok" ||
			r.URL.Query().Get("fieldManager") != "application/apply-patch" ||
			r.URL.Query().Get("force") != "true" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"cm-ok","namespace":"default","uid":"uid-42","resourceVersion":"777"},"data":{"big":"ignored"}}`))
	}))
	defer srv.Close()

	cfg := &rest.Config{
		Host:            srv.URL,
		TLSClientConfig: rest.TLSClientConfig{Insecure: true},
		QPS:             100,
		Burst:           200,
	}
	entry, err := buildEntry(cfg, nil, true)
	if err != nil {
		t.Fatalf("buildEntry failed: %v", err)
	}
	defer clearShardedPools()

	sharded1, ok := entry.baseTransport.(*shardedRoundTripper)
	if !ok {
		t.Fatalf("expected baseTransport to be *shardedRoundTripper, got %T", entry.baseTransport)
	}
	if entry.Config.RateLimiter == nil {
		t.Fatalf("expected shared per-Entry RateLimiter to be initialized")
	}

	// Second tenant with same TLS identity must share the same 4-shard transport pool.
	cfg2 := rest.CopyConfig(cfg)
	cfg2.Impersonate.UserName = "system:serviceaccount:tenant-b:admin"
	entry2, err := buildEntry(cfg2, nil, true)
	if err != nil {
		t.Fatalf("buildEntry tenant2 failed: %v", err)
	}
	if entry2.baseTransport != sharded1 {
		t.Fatalf("expected tenants with same TLS identity to share sharded transport pool")
	}

	mapping := &meta.RESTMapping{
		Resource: schema.GroupVersionResource{Version: "v1", Resource: "configmaps"},
		Scope:    meta.RESTScopeNamespace,
	}
	uid, rv, err := entry.PatchApplyMetadata(t.Context(), mapping, "default", "cm-ok", []byte(`{"apiVersion":"v1","kind":"ConfigMap"}`))
	if err != nil {
		t.Fatalf("PatchApplyMetadata ok failed: %v", err)
	}
	if uid != "uid-42" || rv != "777" {
		t.Fatalf("unexpected uid/rv: got uid=%q rv=%q", uid, rv)
	}

	_, _, err = entry.PatchApplyMetadata(t.Context(), mapping, "default", "cm-conflict", []byte(`{}`))
	if !apierrors.IsConflict(err) {
		t.Fatalf("expected 409 Conflict StatusError, got: %v", err)
	}

	// Path-segment traversal and missing namespace on namespaced resource must be rejected.
	if _, _, err = entry.PatchApplyMetadata(t.Context(), mapping, "default", "../escape", []byte(`{}`)); err == nil {
		t.Fatalf("expected error for path traversal name")
	}
	if _, _, err = entry.PatchApplyMetadata(t.Context(), mapping, "", "cm-ok", []byte(`{}`)); err == nil {
		t.Fatalf("expected error for empty namespace on namespaced resource")
	}
}
