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
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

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
