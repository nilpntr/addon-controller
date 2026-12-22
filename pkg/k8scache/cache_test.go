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

package k8scache_test

import (
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/util/flowcontrol"

	"github.com/projectsveltos/addon-controller/pkg/k8scache"
	sveltosotel "github.com/projectsveltos/addon-controller/pkg/otel"
)

func TestCacheReuseAndIdentity(t *testing.T) {
	c := k8scache.NewCache()

	cfg1 := &rest.Config{Host: "https://127.0.0.1:6443", BearerToken: "tok-a"}
	cfg2 := &rest.Config{Host: "https://127.0.0.1:6443", BearerToken: "tok-a"}
	cfg3 := &rest.Config{Host: "https://127.0.0.1:6443", BearerToken: "tok-b"}

	e1, err := c.Get(cfg1)
	if err != nil {
		t.Fatalf("Get cfg1: %v", err)
	}
	e2, err := c.Get(cfg2)
	if err != nil {
		t.Fatalf("Get cfg2: %v", err)
	}
	if e1 != e2 {
		t.Fatal("expected identical rest.Configs to return the exact same cached Entry")
	}

	e3, err := c.Get(cfg3)
	if err != nil {
		t.Fatalf("Get cfg3: %v", err)
	}
	if e1 == e3 {
		t.Fatal("expected different BearerToken to return a distinct cached Entry")
	}

	// Concurrent hits should be race-free
	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			got, gerr := c.Get(cfg1)
			if gerr != nil || got != e1 {
				t.Errorf("concurrent Get mismatch: %v", gerr)
			}
		}()
	}
	wg.Wait()
}

type fakeIdleCloserTransport struct {
	closed atomic.Int32
}

func (f *fakeIdleCloserTransport) RoundTrip(*http.Request) (*http.Response, error) {
	return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
}

func (f *fakeIdleCloserTransport) CloseIdleConnections() {
	f.closed.Add(1)
}

func TestNilConfigAndUncacheableRateLimiter(t *testing.T) {
	c := k8scache.NewCache()

	if _, err := c.Get(nil); err == nil {
		t.Fatal("expected error from Get(nil)")
	}
	if key := k8scache.ConfigKey(nil); key != ([32]byte{}) {
		t.Fatalf("expected zero key for ConfigKey(nil), got %x", key)
	}

	// Config with custom RateLimiter must bypass the shared cache so callers never
	// inherit each other's rate limiter.
	cfgA := &rest.Config{
		Host:        "https://127.0.0.1:6443",
		BearerToken: "tok-rl",
		RateLimiter: flowcontrol.NewTokenBucketRateLimiter(10, 20),
	}
	cfgB := &rest.Config{
		Host:        "https://127.0.0.1:6443",
		BearerToken: "tok-rl",
		RateLimiter: flowcontrol.NewTokenBucketRateLimiter(10, 20),
	}
	eA, err := c.Get(cfgA)
	if err != nil {
		t.Fatalf("Get cfgA: %v", err)
	}
	eB, err := c.Get(cfgB)
	if err != nil {
		t.Fatalf("Get cfgB: %v", err)
	}
	if eA == eB {
		t.Fatal("expected configs with custom RateLimiter to bypass shared cache")
	}

	// Verify CloseIdleConnections forwards through sveltosotel.WrapTransport.
	base := &fakeIdleCloserTransport{}
	wrapped := sveltosotel.WrapTransport("test", base)
	type idleCloser interface{ CloseIdleConnections() }
	ic, ok := wrapped.(idleCloser)
	if !ok {
		t.Fatal("expected wrapped OTel transport to implement CloseIdleConnections")
	}
	ic.CloseIdleConnections()
	if got := base.closed.Load(); got != 1 {
		t.Fatalf("expected underlying CloseIdleConnections to be called once, got %d", got)
	}
}

func TestIdleTTLEvictionForRotatedTokens(t *testing.T) {
	c := k8scache.NewCache()
	c.SetIdleTTL(30 * time.Millisecond)

	oldCfg := &rest.Config{Host: "https://127.0.0.1:6443", BearerToken: "tok-old"}
	activeCfg := &rest.Config{Host: "https://127.0.0.1:6443", BearerToken: "tok-active"}

	if _, err := c.Get(oldCfg); err != nil {
		t.Fatalf("Get oldCfg: %v", err)
	}
	time.Sleep(45 * time.Millisecond)

	// Touch activeCfg after oldCfg has gone idle; inserting activeCfg should sweep oldCfg.
	if _, err := c.Get(activeCfg); err != nil {
		t.Fatalf("Get activeCfg: %v", err)
	}
	if got := c.Len(); got != 1 {
		t.Fatalf("expected oldCfg to be evicted on idle TTL, leaving 1 entry, got %d", got)
	}

	// Explicit EvictExpired after activeCfg goes idle should sweep it to 0.
	time.Sleep(45 * time.Millisecond)
	if evicted := c.EvictExpired(); evicted != 1 {
		t.Fatalf("expected EvictExpired to remove 1 entry, got %d", evicted)
	}
	if got := c.Len(); got != 0 {
		t.Fatalf("expected empty cache after EvictExpired, got %d", got)
	}
}

type opaqueWrapperTransport struct {
	base http.RoundTripper
}

func (o *opaqueWrapperTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	return o.base.RoundTrip(req)
}

func TestSelfEvictOn401AndKeepOn403(t *testing.T) {
	var statusCode atomic.Int32
	statusCode.Store(http.StatusOK)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(int(statusCode.Load()))
	}))
	defer srv.Close()

	c := k8scache.NewCache()
	var outerWrapped atomic.Int32
	cfg := &rest.Config{
		Host:        srv.URL,
		BearerToken: "tok-eks",
		WrapTransport: func(rt http.RoundTripper) http.RoundTripper {
			outerWrapped.Add(1)
			return &opaqueWrapperTransport{base: rt}
		},
	}

	e1, err := c.Get(cfg)
	if err != nil {
		t.Fatalf("Get e1: %v", err)
	}
	if c.Len() != 1 {
		t.Fatalf("expected 1 cached entry, got %d", c.Len())
	}

	// 403 Forbidden (tenant RBAC denial) must NOT evict the cached entry.
	statusCode.Store(http.StatusForbidden)
	resp, err := e1.HTTPClient.Get(srv.URL + "/api/v1/secrets")
	if err != nil {
		t.Fatalf("GET 403: %v", err)
	}
	resp.Body.Close()
	if c.Len() != 1 {
		t.Fatalf("expected 403 to keep cached entry, got Len=%d", c.Len())
	}

	// 401 Unauthorized (expired EKS token) MUST self-evict immediately.
	statusCode.Store(http.StatusUnauthorized)
	resp, err = e1.HTTPClient.Get(srv.URL + "/api/v1/configmaps")
	if err != nil {
		t.Fatalf("GET 401: %v", err)
	}
	resp.Body.Close()
	if c.Len() != 0 {
		t.Fatalf("expected 401 to self-evict cached entry, got Len=%d", c.Len())
	}

	// Subsequent Get builds a brand-new Entry.
	statusCode.Store(http.StatusOK)
	e2, err := c.Get(cfg)
	if err != nil {
		t.Fatalf("Get e2: %v", err)
	}
	if e2 == e1 {
		t.Fatal("expected fresh Entry after 401 self-eviction")
	}

	// A delayed 401 on the already-evicted e1 must NOT evict the newer e2.
	statusCode.Store(http.StatusUnauthorized)
	resp, err = e1.HTTPClient.Get(srv.URL + "/api/v1/configmaps")
	if err != nil {
		t.Fatalf("delayed GET 401 on e1: %v", err)
	}
	resp.Body.Close()
	if c.Len() != 1 {
		t.Fatalf("delayed 401 on stale e1 must not evict e2, got Len=%d", c.Len())
	}
}

func TestKnownNamespacesCache(t *testing.T) {
	c := k8scache.NewCache()
	e, err := c.Get(&rest.Config{Host: "https://127.0.0.1:6443", BearerToken: "tok-ns"})
	if err != nil {
		t.Fatalf("Get: %v", err)
	}

	if e.IsNamespaceKnown("default") {
		t.Fatal("expected unknown namespace before mark")
	}
	e.MarkNamespaceKnown("default")
	if !e.IsNamespaceKnown("default") {
		t.Fatal("expected namespace to be known after mark")
	}
	e.ForgetNamespace("default")
	if e.IsNamespaceKnown("default") {
		t.Fatal("expected namespace to be forgotten")
	}
}

type wrapHookRT struct {
	base  http.RoundTripper
	on401 func()
}

func (w *wrapHookRT) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := w.base.RoundTrip(req)
	if resp != nil && resp.StatusCode == http.StatusUnauthorized && w.on401 != nil {
		w.on401()
	}
	return resp, err
}

func TestShardedHTTP2TokenRotationAndAuthEviction(t *testing.T) {
	var activeToken atomic.Value
	activeToken.Store("fresh-token")

	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+activeToken.Load().(string) {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	srv.EnableHTTP2 = true
	srv.StartTLS()
	defer srv.Close()

	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw})
	c := k8scache.NewCache()
	t.Cleanup(c.Clear)

	var upstream401Count atomic.Int32
	wrapWithUpstream := func(rt http.RoundTripper) http.RoundTripper {
		return &wrapHookRT{
			base:  rt,
			on401: func() { upstream401Count.Add(1) },
		}
	}

	cfg1 := &rest.Config{
		Host:            srv.URL,
		BearerToken:     "expired-token",
		TLSClientConfig: rest.TLSClientConfig{CAData: caPEM},
		WrapTransport:   wrapWithUpstream,
	}
	e1, err := c.Get(cfg1)
	if err != nil {
		t.Fatalf("Get cfg1: %v", err)
	}

	resp, err := e1.HTTPClient.Get(srv.URL + "/api/v1/configmaps")
	if err != nil {
		t.Fatalf("GET with expired token: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401, got %d", resp.StatusCode)
	}
	if upstream401Count.Load() != 1 {
		t.Fatalf("expected upstream WrapTransport 401 hook to fire once, got %d", upstream401Count.Load())
	}
	if c.Len() != 0 {
		t.Fatalf("expected k8scache entry to self-evict on 401, got Len=%d", c.Len())
	}

	cfg2 := &rest.Config{
		Host:            srv.URL,
		BearerToken:     "fresh-token",
		TLSClientConfig: rest.TLSClientConfig{CAData: caPEM},
		WrapTransport:   wrapWithUpstream,
	}
	e2, err := c.Get(cfg2)
	if err != nil {
		t.Fatalf("Get cfg2: %v", err)
	}
	if e1.Identity == e2.Identity {
		t.Fatal("expected different Entry.Identity after bearer token rotation")
	}
	if e1.ClusterKey != e2.ClusterKey {
		t.Fatal("expected stable Entry.ClusterKey across bearer token rotation on the same cluster")
	}

	// Warm applied state, known namespaces, and Helm capabilities must survive bearer-token rotation
	// on the same cluster while remaining isolated across different impersonation identities.
	ak := k8scache.AppliedObjectKey{GVK: schema.GroupVersionKind{Version: "v1", Kind: "Secret"}, Namespace: "default", Name: "sec1"}
	e1.SetAppliedState(ak, k8scache.AppliedObjectState{ResourceVersion: "42", PolicyHash: "h1"})
	e1.MarkNamespaceKnown("default")
	e1.SetHelmCapabilities("cached-caps")

	st, ok := e2.GetAppliedState(ak)
	if !ok || st.ResourceVersion != "42" {
		t.Fatalf("expected appliedState to survive bearer token rotation, got ok=%v st=%+v", ok, st)
	}
	if !e2.IsNamespaceKnown("default") {
		t.Fatal("expected knownNS to survive bearer token rotation")
	}
	if e2.GetHelmCapabilities() != "cached-caps" {
		t.Fatalf("expected helmCaps to survive bearer token rotation, got %v", e2.GetHelmCapabilities())
	}

	cfgTenant := rest.CopyConfig(cfg2)
	cfgTenant.Impersonate = rest.ImpersonationConfig{UserName: "tenant-a"}
	eTenant, err := c.Get(cfgTenant)
	if err != nil {
		t.Fatalf("cache.Get(cfgTenant) failed: %v", err)
	}
	if _, leaked := eTenant.GetAppliedState(ak); leaked {
		t.Fatal("expected impersonated tenant entry to have an isolated state bucket")
	}

	// Send requests across all HTTP/2 shards and verify every shard sends the rotated token.
	for i := range 8 {
		r2, reqErr := e2.HTTPClient.Get(srv.URL + "/api/v1/configmaps")
		if reqErr != nil {
			t.Fatalf("shard request %d failed: %v", i, reqErr)
		}
		r2.Body.Close()
		if r2.StatusCode != http.StatusOK {
			t.Fatalf("shard request %d got status %d, want 200", i, r2.StatusCode)
		}
	}
}

func TestControllerClientDiscoversNewlyAddedCRD(t *testing.T) {
	var crdInstalled atomic.Bool

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api":
			_, _ = w.Write([]byte(`{"kind":"APIVersions","versions":["v1"]}`))
		case "/api/v1":
			_, _ = w.Write([]byte(`{"kind":"APIResourceList","groupVersion":"v1","resources":[{"name":"configmaps","namespaced":true,"kind":"ConfigMap","verbs":["get","list"]}]}`))
		case "/apis":
			if !crdInstalled.Load() {
				_, _ = w.Write([]byte(`{"kind":"APIGroupList","apiVersion":"v1","groups":[]}`))
				return
			}
			_, _ = w.Write([]byte(`{"kind":"APIGroupList","apiVersion":"v1","groups":[{"name":"lib.projectsveltos.io","versions":[{"groupVersion":"lib.projectsveltos.io/v1beta1","version":"v1beta1"}],"preferredVersion":{"groupVersion":"lib.projectsveltos.io/v1beta1","version":"v1beta1"}}]}`))
		case "/apis/lib.projectsveltos.io/v1beta1":
			_, _ = w.Write([]byte(`{"kind":"APIResourceList","apiVersion":"v1","groupVersion":"lib.projectsveltos.io/v1beta1","resources":[{"name":"resourcesummaries","namespaced":true,"kind":"ResourceSummary","verbs":["get","list","create","update"]}]}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	c := k8scache.NewCache()
	t.Cleanup(c.Clear)
	e, err := c.Get(&rest.Config{Host: srv.URL, BearerToken: "crd-discovery-tok"})
	if err != nil {
		t.Fatalf("Get: %v", err)
	}

	ctrlClient, err := e.GetControllerClient(runtime.NewScheme())
	if err != nil {
		t.Fatalf("GetControllerClient: %v", err)
	}

	// Warm discovery before the CRD exists.
	if _, err := ctrlClient.RESTMapper().RESTMapping(schema.GroupKind{Group: "", Kind: "ConfigMap"}, "v1"); err != nil {
		t.Fatalf("initial ConfigMap mapping failed: %v", err)
	}

	// Install the CRD dynamically; GetControllerClient's RESTMapper must refresh discovery on NoMatch.
	crdInstalled.Store(true)
	mapping, err := ctrlClient.RESTMapper().RESTMapping(
		schema.GroupKind{Group: "lib.projectsveltos.io", Kind: "ResourceSummary"}, "v1beta1")
	if err != nil {
		t.Fatalf("expected newly installed ResourceSummary CRD to be discovered, got: %v", err)
	}
	if mapping.Resource.Resource != "resourcesummaries" {
		t.Fatalf("unexpected resource mapping: %+v", mapping.Resource)
	}
}
