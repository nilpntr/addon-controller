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

// Package k8scache provides a thread-safe, lock-free-on-hit cache of Kubernetes
// dynamic clients, clientsets, HTTP transports, cached discovery clients, and
// DeferredDiscoveryRESTMappers keyed by rest.Config identity.
//
// It eliminates per-resource TCP/TLS handshakes and full /api+/apis discovery
// sweeps across deployUnstructured, processDeployedGVKs, fetchTemplateResourceRefs,
// Helm actionConfigInit, Kustomize, DriftDetection, and ValidateHealthPolicies.
package k8scache

import (
	"crypto/sha256"
	"net/http"
	"strings"
	"sync"
	"time"

	"golang.org/x/sync/singleflight"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/discovery"
	memory "k8s.io/client-go/discovery/cached"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/restmapper"
	"sigs.k8s.io/controller-runtime/pkg/client"

	sveltosotel "github.com/projectsveltos/addon-controller/pkg/otel"
)

const (
	maxCacheEntries    = 1024
	minResetInterval   = 2 * time.Second
	defaultHTTPTimeout = 5 * time.Minute
)

// Entry holds reusable Kubernetes clients and cached discovery state for one rest.Config identity.
type Entry struct {
	Config          *rest.Config
	HTTPClient      *http.Client
	Dynamic         dynamic.Interface
	Clientset       kubernetes.Interface
	CachedDiscovery discovery.CachedDiscoveryInterface
	Mapper          *restmapper.DeferredDiscoveryRESTMapper

	resetMu   sync.Mutex
	lastReset time.Time

	ctrlMu      sync.RWMutex
	ctrlClients map[*runtime.Scheme]client.Client
}

// ResetDiscovery invalidates discovery & mapper at most once per minResetInterval
// to prevent concurrent NoMatch discovery storms.
func (e *Entry) ResetDiscovery() {
	e.resetMu.Lock()
	defer e.resetMu.Unlock()
	if time.Since(e.lastReset) < minResetInterval {
		return
	}
	e.CachedDiscovery.Invalidate()
	e.Mapper.Reset()
	e.lastReset = time.Now()
}

// ForceResetDiscovery unconditionally invalidates discovery & mapper.
func (e *Entry) ForceResetDiscovery() {
	e.resetMu.Lock()
	defer e.resetMu.Unlock()
	e.CachedDiscovery.Invalidate()
	e.Mapper.Reset()
	e.lastReset = time.Now()
}

// GetControllerClient returns a cached controller-runtime client.Client sharing
// this Entry's HTTPClient and RESTMapper for the given scheme.
func (e *Entry) GetControllerClient(scheme *runtime.Scheme) (client.Client, error) {
	e.ctrlMu.RLock()
	if c, ok := e.ctrlClients[scheme]; ok {
		e.ctrlMu.RUnlock()
		return c, nil
	}
	e.ctrlMu.RUnlock()

	e.ctrlMu.Lock()
	defer e.ctrlMu.Unlock()
	if c, ok := e.ctrlClients[scheme]; ok {
		return c, nil
	}
	c, err := client.New(e.Config, client.Options{
		Scheme:     scheme,
		Mapper:     e.Mapper,
		HTTPClient: e.HTTPClient,
	})
	if err != nil {
		return nil, err
	}
	e.ctrlClients[scheme] = c
	return c, nil
}

// DynamicResourceInterface resolves gvk using the cached RESTMapper (refreshing
// discovery once on NoMatchError) and returns the Dynamic ResourceInterface.
func (e *Entry) DynamicResourceInterface(gvk schema.GroupVersionKind, namespace string) (dynamic.ResourceInterface, *meta.RESTMapping, error) {
	mapping, err := e.Mapper.RESTMapping(gvk.GroupKind(), gvk.Version)
	if err != nil && meta.IsNoMatchError(err) {
		e.ResetDiscovery()
		mapping, err = e.Mapper.RESTMapping(gvk.GroupKind(), gvk.Version)
	}
	if err != nil {
		return nil, nil, err
	}

	var dr dynamic.ResourceInterface
	if mapping.Scope.Name() == meta.RESTScopeNameNamespace {
		dr = e.Dynamic.Resource(mapping.Resource).Namespace(namespace)
	} else {
		dr = e.Dynamic.Resource(mapping.Resource)
	}
	return dr, mapping, nil
}

type Cache struct {
	mu      sync.RWMutex
	entries map[[32]byte]*Entry
	sf      singleflight.Group
}

var defaultCache = NewCache()

// NewCache creates an empty Cache.
func NewCache() *Cache {
	return &Cache{
		entries: make(map[[32]byte]*Entry),
	}
}

// Default returns the process-wide k8scache instance.
func Default() *Cache {
	return defaultCache
}

// ConfigKey computes a collision-resistant identity digest for a rest.Config.
func ConfigKey(cfg *rest.Config) [32]byte {
	h := sha256.New()
	writeStr := func(s string) {
		h.Write([]byte(s))
		h.Write([]byte{0})
	}
	writeStr(cfg.Host)
	writeStr(cfg.APIPath)
	writeStr(cfg.Username)
	writeStr(cfg.Password)
	writeStr(cfg.BearerToken)
	writeStr(cfg.BearerTokenFile)
	writeStr(cfg.Impersonate.UserName)
	writeStr(cfg.Impersonate.UID)
	writeStr(strings.Join(cfg.Impersonate.Groups, ","))
	writeStr(cfg.TLSClientConfig.ServerName)
	writeStr(cfg.TLSClientConfig.CAFile)
	writeStr(cfg.TLSClientConfig.CertFile)
	writeStr(cfg.TLSClientConfig.KeyFile)
	if cfg.TLSClientConfig.Insecure {
		h.Write([]byte{1})
	} else {
		h.Write([]byte{0})
	}
	h.Write(cfg.TLSClientConfig.CAData)
	h.Write([]byte{0})
	h.Write(cfg.TLSClientConfig.CertData)
	h.Write([]byte{0})
	h.Write(cfg.TLSClientConfig.KeyData)
	var sum [32]byte
	copy(sum[:], h.Sum(nil))
	return sum
}

// Get returns a cached Entry for cfg, creating it once via singleflight on cache miss.
func (c *Cache) Get(cfg *rest.Config) (*Entry, error) {
	key := ConfigKey(cfg)

	c.mu.RLock()
	if entry, ok := c.entries[key]; ok {
		c.mu.RUnlock()
		return entry, nil
	}
	c.mu.RUnlock()

	v, err, _ := c.sf.Do(string(key[:]), func() (any, error) {
		c.mu.RLock()
		if entry, ok := c.entries[key]; ok {
			c.mu.RUnlock()
			return entry, nil
		}
		c.mu.RUnlock()

		entry, buildErr := buildEntry(cfg)
		if buildErr != nil {
			return nil, buildErr
		}

		c.mu.Lock()
		if len(c.entries) >= maxCacheEntries {
			// Evict oldest arbitrary entry to keep memory bounded.
			for k := range c.entries {
				delete(c.entries, k)
				break
			}
		}
		c.entries[key] = entry
		c.mu.Unlock()
		return entry, nil
	})
	if err != nil {
		return nil, err
	}
	return v.(*Entry), nil
}

// Invalidate removes the cached entry for cfg (e.g. after auth error or cluster deletion).
func (c *Cache) Invalidate(cfg *rest.Config) {
	if cfg == nil {
		return
	}
	key := ConfigKey(cfg)
	c.mu.Lock()
	delete(c.entries, key)
	c.mu.Unlock()
}

// Clear removes all cached entries (useful in tests).
func (c *Cache) Clear() {
	c.mu.Lock()
	c.entries = make(map[[32]byte]*Entry)
	c.mu.Unlock()
}

func buildEntry(src *rest.Config) (*Entry, error) {
	cfg := rest.CopyConfig(src)
	if cfg.Timeout == 0 {
		cfg.Timeout = defaultHTTPTimeout
	}
	// Wrap transport with OTel tracer (zero-overhead fast path when tracing is disabled).
	cfg.Wrap(func(rt http.RoundTripper) http.RoundTripper {
		return sveltosotel.WrapTransport("k8scache", rt)
	})

	httpClient, err := rest.HTTPClientFor(cfg)
	if err != nil {
		return nil, err
	}

	dynClient, err := dynamic.NewForConfigAndClient(cfg, httpClient)
	if err != nil {
		return nil, err
	}

	clientset, err := kubernetes.NewForConfigAndClient(cfg, httpClient)
	if err != nil {
		return nil, err
	}

	dc, err := discovery.NewDiscoveryClientForConfigAndClient(cfg, httpClient)
	if err != nil {
		return nil, err
	}

	cachedDC := memory.NewMemCacheClient(dc)
	mapper := restmapper.NewDeferredDiscoveryRESTMapper(cachedDC)

	return &Entry{
		Config:          cfg,
		HTTPClient:      httpClient,
		Dynamic:         dynClient,
		Clientset:       clientset,
		CachedDiscovery: cachedDC,
		Mapper:          mapper,
		ctrlClients:     make(map[*runtime.Scheme]client.Client),
	}, nil
}

// GetDynamicResourceInterface is a fast, cached drop-in replacement for
// libsveltos/lib/k8s_utils.GetDynamicResourceInterface.
func GetDynamicResourceInterface(cfg *rest.Config, gvk schema.GroupVersionKind, namespace string) (dynamic.ResourceInterface, error) {
	entry, err := defaultCache.Get(cfg)
	if err != nil {
		return nil, err
	}
	dr, _, err := entry.DynamicResourceInterface(gvk, namespace)
	return dr, err
}

// GetDynamicClient returns a cached dynamic.Interface for cfg.
func GetDynamicClient(cfg *rest.Config) (dynamic.Interface, error) {
	entry, err := defaultCache.Get(cfg)
	if err != nil {
		return nil, err
	}
	return entry.Dynamic, nil
}

// GetClientset returns a cached kubernetes.Interface for cfg.
func GetClientset(cfg *rest.Config) (kubernetes.Interface, error) {
	entry, err := defaultCache.Get(cfg)
	if err != nil {
		return nil, err
	}
	return entry.Clientset, nil
}

// GetDiscoveryAndMapper returns the cached discovery client and RESTMapper for cfg.
func GetDiscoveryAndMapper(cfg *rest.Config) (discovery.CachedDiscoveryInterface, *restmapper.DeferredDiscoveryRESTMapper, error) {
	entry, err := defaultCache.Get(cfg)
	if err != nil {
		return nil, nil, err
	}
	return entry.CachedDiscovery, entry.Mapper, nil
}
