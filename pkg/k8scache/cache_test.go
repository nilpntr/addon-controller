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
	"sync"
	"testing"

	"k8s.io/client-go/rest"

	"github.com/projectsveltos/addon-controller/pkg/k8scache"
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
