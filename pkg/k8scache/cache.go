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

// Package k8scache provides a thread-safe LRU cache of Kubernetes dynamic clients,
// clientsets, HTTP transports, cached discovery clients, and DeferredDiscoveryRESTMappers
// keyed by the full security-relevant rest.Config identity.
//
// It eliminates per-resource TCP/TLS handshakes and full /api+/apis discovery
// sweeps across deployUnstructured, processDeployedGVKs, fetchTemplateResourceRefs,
// Helm actionConfigInit, Kustomize, DriftDetection, and ValidateHealthPolicies.
package k8scache

import (
	"container/list"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"os"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sync/singleflight"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	utilnet "k8s.io/apimachinery/pkg/util/net"
	"k8s.io/client-go/discovery"
	memory "k8s.io/client-go/discovery/cached"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/metadata"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/restmapper"
	"k8s.io/client-go/transport"
	"k8s.io/client-go/util/flowcontrol"
	"sigs.k8s.io/controller-runtime/pkg/client"

	sveltosotel "github.com/projectsveltos/addon-controller/pkg/otel"
)

const (
	maxCacheEntries    = 1024
	minResetInterval   = 2 * time.Second
	defaultHTTPTimeout = 5 * time.Minute
	knownNamespaceTTL  = 60 * time.Second
	maxKnownNamespaces = 512
	maxAppliedStates   = 4096
	remoteHTTP2Shards  = 4
)

// AppliedObjectKey identifies a Kubernetes object within one target cluster Entry.
type AppliedObjectKey struct {
	GVK       schema.GroupVersionKind
	Namespace string
	Name      string
}

// AppliedObjectState records the last server-confirmed UID, ResourceVersion, hash, and
// ownership metadata written by this controller for an object so subsequent updates by
// the same owner/reference can use 1-RTT RV-guarded Server-Side Apply without a pre-GET.
type AppliedObjectState struct {
	UID             types.UID
	ResourceVersion string
	PolicyHash      string
	OwnerKind       string
	OwnerNamespace  string
	OwnerName       string
	OwnerUID        types.UID
	RefKind         string
	RefNamespace    string
	RefName         string
}

// Entry holds reusable Kubernetes clients and cached discovery state for one rest.Config identity.
type Entry struct {
	Identity        [32]byte
	ClusterKey      [32]byte
	Config          *rest.Config
	HTTPClient      *http.Client
	Dynamic         dynamic.Interface
	WatchDynamic    dynamic.Interface
	WatchHTTPClient *http.Client
	Metadata        metadata.Interface
	Clientset       kubernetes.Interface
	CachedDiscovery discovery.CachedDiscoveryInterface
	Mapper          *restmapper.DeferredDiscoveryRESTMapper

	rawREST       rest.Interface
	baseTransport http.RoundTripper
	ownsTransport bool

	resetMu   sync.Mutex
	lastReset time.Time

	mappingMu  sync.RWMutex
	mappingGen uint64
	mappings   map[schema.GroupVersionKind]*meta.RESTMapping

	ctrlMu      sync.RWMutex
	ctrlClients map[*runtime.Scheme]client.Client

	nsMu    sync.RWMutex
	knownNS map[string]time.Time

	appliedMu        sync.RWMutex
	appliedStates    map[AppliedObjectKey]AppliedObjectState
	appliedCooldowns map[AppliedObjectKey]time.Time
}

// closeIdle closes idle network connections when an entry that owns a private
// transport is evicted or cleared. Entries sharing a TLS-keyed transport pool or
// client-go's global TLS cache leave shared sockets untouched for live peers.
func (e *Entry) closeIdle() {
	if e == nil || !e.ownsTransport {
		return
	}
	if e.HTTPClient != nil {
		e.HTTPClient.CloseIdleConnections()
	}
	if e.WatchHTTPClient != nil {
		e.WatchHTTPClient.CloseIdleConnections()
	}
	if ic, ok := e.baseTransport.(interface{ CloseIdleConnections() }); ok {
		ic.CloseIdleConnections()
	}
}

// IsNamespaceKnown reports whether ns was recently confirmed to exist on this cluster.
func (e *Entry) IsNamespaceKnown(ns string) bool {
	if e == nil || ns == "" {
		return false
	}
	e.nsMu.RLock()
	exp, ok := e.knownNS[ns]
	e.nsMu.RUnlock()
	return ok && time.Now().Before(exp)
}

// MarkNamespaceKnown records that ns exists on this cluster for knownNamespaceTTL.
func (e *Entry) MarkNamespaceKnown(ns string) {
	if e == nil || ns == "" {
		return
	}
	now := time.Now()
	e.nsMu.Lock()
	if e.knownNS == nil {
		e.knownNS = make(map[string]time.Time)
	}
	if len(e.knownNS) >= maxKnownNamespaces {
		for k, exp := range e.knownNS {
			if !now.Before(exp) {
				delete(e.knownNS, k)
			}
		}
		if len(e.knownNS) >= maxKnownNamespaces {
			clear(e.knownNS)
		}
	}
	e.knownNS[ns] = now.Add(knownNamespaceTTL)
	e.nsMu.Unlock()
}

// ForgetNamespace evicts ns from the known-namespace cache (e.g. after a 404 NotFound).
func (e *Entry) ForgetNamespace(ns string) {
	if e == nil || ns == "" {
		return
	}
	e.nsMu.Lock()
	delete(e.knownNS, ns)
	e.nsMu.Unlock()
}

// GetAppliedState returns the last server-confirmed applied state for key on this Entry.
func (e *Entry) GetAppliedState(key AppliedObjectKey) (AppliedObjectState, bool) {
	if e == nil {
		return AppliedObjectState{}, false
	}
	e.appliedMu.RLock()
	st, ok := e.appliedStates[key]
	e.appliedMu.RUnlock()
	return st, ok
}

// HasAppliedState reports whether key has a server-confirmed applied state on this Entry.
func (e *Entry) HasAppliedState(key AppliedObjectKey) bool {
	if e == nil {
		return false
	}
	e.appliedMu.RLock()
	st, ok := e.appliedStates[key]
	e.appliedMu.RUnlock()
	return ok && st.ResourceVersion != ""
}

// SetAppliedState records the last server-confirmed applied state for key on this Entry.
func (e *Entry) SetAppliedState(key AppliedObjectKey, state AppliedObjectState) {
	if e == nil || state.ResourceVersion == "" {
		return
	}
	e.appliedMu.Lock()
	if e.appliedStates == nil {
		e.appliedStates = make(map[AppliedObjectKey]AppliedObjectState)
	}
	if len(e.appliedStates) >= maxAppliedStates {
		clear(e.appliedStates)
	}
	e.appliedStates[key] = state
	e.appliedMu.Unlock()
}

// ForgetAppliedState removes key from the applied-state cache (e.g. after conflict or undeploy).
func (e *Entry) ForgetAppliedState(key AppliedObjectKey) {
	if e == nil {
		return
	}
	e.appliedMu.Lock()
	delete(e.appliedStates, key)
	e.appliedMu.Unlock()
}

// RecordAppliedConflict forgets key and puts it on an optimistic-SSA cooldown so objects
// whose ResourceVersion is frequently mutated by other controllers (e.g. Deployment status)
// do not repeatedly pay a 409 Conflict + fallback round trip.
func (e *Entry) RecordAppliedConflict(key AppliedObjectKey, cooldown time.Duration) {
	if e == nil {
		return
	}
	now := time.Now()
	e.appliedMu.Lock()
	delete(e.appliedStates, key)
	if cooldown > 0 {
		if e.appliedCooldowns == nil {
			e.appliedCooldowns = make(map[AppliedObjectKey]time.Time)
		}
		if len(e.appliedCooldowns) >= maxAppliedStates {
			for k, exp := range e.appliedCooldowns {
				if !now.Before(exp) {
					delete(e.appliedCooldowns, k)
				}
			}
			if len(e.appliedCooldowns) >= maxAppliedStates {
				clear(e.appliedCooldowns)
			}
		}
		e.appliedCooldowns[key] = now.Add(cooldown)
	}
	e.appliedMu.Unlock()
}

// IsAppliedCoolingDown reports whether optimistic SSA is currently cooling down for key.
func (e *Entry) IsAppliedCoolingDown(key AppliedObjectKey) bool {
	if e == nil {
		return false
	}
	e.appliedMu.RLock()
	exp, ok := e.appliedCooldowns[key]
	e.appliedMu.RUnlock()
	return ok && time.Now().Before(exp)
}

func (e *Entry) clearMappingCache() {
	e.mappingMu.Lock()
	e.mappingGen++
	clear(e.mappings)
	e.mappingMu.Unlock()
}

// resettableEntryMapper wraps Entry.Mapper so external callers (such as Helm's CRD
// installer or controller-runtime clients) calling Reset() also clear Entry.mappings,
// and NoMatch errors automatically refresh cached discovery so newly installed CRDs
// (e.g. ResourceSummary) are discovered without evicting the Entry.
type resettableEntryMapper struct {
	*restmapper.DeferredDiscoveryRESTMapper
	entry *Entry
}

func (m *resettableEntryMapper) Reset() {
	m.entry.clearMappingCache()
	m.DeferredDiscoveryRESTMapper.Reset()
}

func (m *resettableEntryMapper) ResetWithContext(ctx context.Context) {
	m.entry.clearMappingCache()
	m.DeferredDiscoveryRESTMapper.ResetWithContext(ctx)
}

func (m *resettableEntryMapper) RESTMapping(gk schema.GroupKind, versions ...string) (*meta.RESTMapping, error) {
	if len(versions) == 1 {
		return m.entry.RESTMapping(schema.GroupVersionKind{
			Group:   gk.Group,
			Version: versions[0],
			Kind:    gk.Kind,
		}, true)
	}
	mapping, err := m.DeferredDiscoveryRESTMapper.RESTMapping(gk, versions...)
	if err != nil && meta.IsNoMatchError(err) {
		m.entry.ResetDiscovery()
		mapping, err = m.DeferredDiscoveryRESTMapper.RESTMapping(gk, versions...)
	}
	return mapping, err
}

func (m *resettableEntryMapper) RESTMappings(gk schema.GroupKind, versions ...string) ([]*meta.RESTMapping, error) {
	mappings, err := m.DeferredDiscoveryRESTMapper.RESTMappings(gk, versions...)
	if err != nil && meta.IsNoMatchError(err) {
		m.entry.ResetDiscovery()
		mappings, err = m.DeferredDiscoveryRESTMapper.RESTMappings(gk, versions...)
	}
	return mappings, err
}

// ResettableMapper returns a meta.ResettableRESTMapper whose Reset also clears the
// per-Entry O(1) RESTMapping cache.
func (e *Entry) ResettableMapper() meta.ResettableRESTMapper {
	return &resettableEntryMapper{
		DeferredDiscoveryRESTMapper: e.Mapper,
		entry:                       e,
	}
}

// RESTMapping resolves gvk using an O(1) per-Entry cache backed by DeferredDiscoveryRESTMapper,
// avoiding repeated PriorityRESTMapper slice allocations across every applied resource.
// When refreshOnNoMatch is true, refreshes discovery once on NoMatchError.
func (e *Entry) RESTMapping(gvk schema.GroupVersionKind, refreshOnNoMatch bool) (*meta.RESTMapping, error) {
	e.mappingMu.RLock()
	gen := e.mappingGen
	if m, ok := e.mappings[gvk]; ok {
		e.mappingMu.RUnlock()
		return m, nil
	}
	e.mappingMu.RUnlock()

	mapping, err := e.Mapper.RESTMapping(gvk.GroupKind(), gvk.Version)
	if err != nil && refreshOnNoMatch && meta.IsNoMatchError(err) {
		e.ResetDiscovery()
		e.mappingMu.RLock()
		gen = e.mappingGen
		e.mappingMu.RUnlock()
		mapping, err = e.Mapper.RESTMapping(gvk.GroupKind(), gvk.Version)
	}
	if err != nil {
		return nil, err
	}

	e.mappingMu.Lock()
	if e.mappingGen == gen {
		if e.mappings == nil {
			e.mappings = make(map[schema.GroupVersionKind]*meta.RESTMapping)
		}
		e.mappings[gvk] = mapping
	}
	e.mappingMu.Unlock()
	return mapping, nil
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
	e.clearMappingCache()
	e.lastReset = time.Now()
}

// ResetDiscoveryIfOlderThan invalidates discovery & mapper only if the last reset
// occurred strictly before `before`, coalescing concurrent 404/NoMatch storms to a
// single refresh while still immediately refreshing newly-added or deleted CRDs.
func (e *Entry) ResetDiscoveryIfOlderThan(before time.Time) {
	e.resetMu.Lock()
	defer e.resetMu.Unlock()
	if !e.lastReset.Before(before) {
		return
	}
	e.CachedDiscovery.Invalidate()
	e.Mapper.Reset()
	e.clearMappingCache()
	e.lastReset = time.Now()
}

// ForceResetDiscovery unconditionally invalidates discovery & mapper.
func (e *Entry) ForceResetDiscovery() {
	e.resetMu.Lock()
	defer e.resetMu.Unlock()
	e.CachedDiscovery.Invalidate()
	e.Mapper.Reset()
	e.clearMappingCache()
	e.lastReset = time.Now()
}

// PatchApplyMetadata sends a Server-Side Apply PATCH and decodes only
// metadata.uid and metadata.resourceVersion from the response.
func (e *Entry) PatchApplyMetadata(ctx context.Context, mapping *meta.RESTMapping,
	namespace, name string, data []byte) (uid types.UID, resourceVersion string, err error) {
	if e == nil || e.rawREST == nil || mapping == nil {
		return "", "", errors.New("k8scache: missing REST client or mapping for PatchApplyMetadata")
	}
	if name == "" {
		return "", "", errors.New("k8scache: empty object name")
	}
	if errs := rest.IsValidPathSegmentName(name); len(errs) > 0 {
		return "", "", fmt.Errorf("k8scache: invalid object name %q: %s", name, strings.Join(errs, "; "))
	}
	var segs []string
	if mapping.Resource.Group == "" {
		segs = []string{"api", mapping.Resource.Version}
	} else {
		segs = []string{"apis", mapping.Resource.Group, mapping.Resource.Version}
	}
	if mapping.Scope.Name() == meta.RESTScopeNameNamespace {
		if namespace == "" {
			return "", "", errors.New("k8scache: empty namespace for namespaced resource")
		}
		if errs := rest.IsValidPathSegmentName(namespace); len(errs) > 0 {
			return "", "", fmt.Errorf("k8scache: invalid namespace %q: %s", namespace, strings.Join(errs, "; "))
		}
		segs = append(segs, "namespaces", namespace)
	}
	segs = append(segs, mapping.Resource.Resource, name)

	rc, err := e.rawREST.Patch(types.ApplyPatchType).
		AbsPath(segs...).
		Param("fieldManager", "application/apply-patch").
		Param("force", "true").
		SetHeader("Accept", "application/json").
		Body(data).
		Stream(ctx)
	if err != nil {
		return "", "", err
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(rc, 64<<10))
		_ = rc.Close()
	}()
	const maxPatchResponseBytes = 32 << 20
	var metaResp struct {
		Metadata struct {
			UID             types.UID `json:"uid"`
			ResourceVersion string    `json:"resourceVersion"`
		} `json:"metadata"`
	}
	if decErr := json.NewDecoder(io.LimitReader(rc, maxPatchResponseBytes)).Decode(&metaResp); decErr != nil {
		return "", "", decErr
	}
	if metaResp.Metadata.ResourceVersion == "" {
		return "", "", errors.New("k8scache: empty resourceVersion in SSA patch response")
	}
	return metaResp.Metadata.UID, metaResp.Metadata.ResourceVersion, nil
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
		Mapper:     e.ResettableMapper(),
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
	return e.dynamicResourceInterface(e.Dynamic, gvk, namespace)
}

// WatchDynamicResourceInterface returns a Dynamic ResourceInterface backed by an
// HTTP client with Timeout=0 so long-lived Kubernetes watch streams are never killed
// by defaultHTTPTimeout.
func (e *Entry) WatchDynamicResourceInterface(gvk schema.GroupVersionKind, namespace string) (dynamic.ResourceInterface, *meta.RESTMapping, error) {
	dyn := e.WatchDynamic
	if dyn == nil {
		dyn = e.Dynamic
	}
	return e.dynamicResourceInterface(dyn, gvk, namespace)
}

func (e *Entry) dynamicResourceInterface(dyn dynamic.Interface, gvk schema.GroupVersionKind, namespace string) (dynamic.ResourceInterface, *meta.RESTMapping, error) {
	mapping, err := e.RESTMapping(gvk, true)
	if err != nil {
		return nil, nil, err
	}

	var dr dynamic.ResourceInterface
	if mapping.Scope.Name() == meta.RESTScopeNameNamespace {
		dr = dyn.Resource(mapping.Resource).Namespace(namespace)
	} else {
		dr = dyn.Resource(mapping.Resource)
	}
	return dr, mapping, nil
}

const defaultIdleTTL = 15 * time.Minute

type cacheNode struct {
	key      [32]byte
	entry    *Entry
	lastUsed time.Time
}

type Cache struct {
	mu      sync.Mutex
	entries map[[32]byte]*list.Element
	lru     *list.List
	idleTTL time.Duration
	sf      singleflight.Group
}

var defaultCache = NewCache()

// NewCache creates an empty Cache with defaultIdleTTL eviction for rotated tokens/stale clusters.
func NewCache() *Cache {
	return &Cache{
		entries: make(map[[32]byte]*list.Element),
		lru:     list.New(),
		idleTTL: defaultIdleTTL,
	}
}

// SetIdleTTL overrides the idle expiration duration for cached entries (<=0 disables TTL eviction).
func (c *Cache) SetIdleTTL(d time.Duration) {
	c.mu.Lock()
	c.idleTTL = d
	c.mu.Unlock()
}

// Len returns the number of entries currently cached.
func (c *Cache) Len() int {
	c.mu.Lock()
	n := len(c.entries)
	c.mu.Unlock()
	return n
}

// evictExpiredLocked removes entries at the back of the LRU older than c.idleTTL.
// Caller must hold c.mu.
func (c *Cache) evictExpiredLocked(now time.Time) []*Entry {
	if c.idleTTL <= 0 {
		return nil
	}
	var evicted []*Entry
	for {
		oldest := c.lru.Back()
		if oldest == nil {
			break
		}
		node := oldest.Value.(*cacheNode)
		if now.Sub(node.lastUsed) <= c.idleTTL {
			break
		}
		c.lru.Remove(oldest)
		delete(c.entries, node.key)
		evicted = append(evicted, node.entry)
	}
	return evicted
}

// EvictExpired sweeps any entries idle longer than idleTTL and closes their idle connections.
func (c *Cache) EvictExpired() int {
	c.mu.Lock()
	evicted := c.evictExpiredLocked(time.Now())
	c.mu.Unlock()
	for _, old := range evicted {
		old.closeIdle()
	}
	return len(evicted)
}

// Default returns the process-wide k8scache instance.
func Default() *Cache {
	return defaultCache
}

// isCacheable returns false when cfg uses caller-supplied custom callbacks/transports
// whose identity cannot be safely hashed across callers.
func isCacheable(cfg *rest.Config) bool {
	if cfg == nil {
		return false
	}
	return cfg.Transport == nil &&
		cfg.Dial == nil &&
		cfg.Proxy == nil &&
		cfg.RateLimiter == nil &&
		cfg.AuthConfigPersister == nil
}

// ClusterEndpointKey computes a digest identifying the target Kubernetes API server
// endpoint (Host + TLS server identity), independent of short-lived bearer tokens or
// credentials. Only use this for post-auth resource caches keyed additionally by live
// server-confirmed object UID and ResourceVersion obtained with the caller's Entry.
func ClusterEndpointKey(cfg *rest.Config) [32]byte {
	if cfg == nil {
		return [32]byte{}
	}
	h := sha256.New()
	var lenBuf [8]byte
	writeStr := func(s string) {
		binary.LittleEndian.PutUint64(lenBuf[:], uint64(len(s)))
		h.Write(lenBuf[:])
		h.Write([]byte(s))
	}
	writeBytes := func(b []byte) {
		binary.LittleEndian.PutUint64(lenBuf[:], uint64(len(b)))
		h.Write(lenBuf[:])
		h.Write(b)
	}
	writeStr(cfg.Host)
	writeStr(cfg.APIPath)
	writeStr(cfg.ServerName)
	if cfg.Insecure {
		h.Write([]byte{1})
	} else {
		h.Write([]byte{0})
	}
	writeStr(cfg.CAFile)
	writeBytes(cfg.CAData)
	var sum [32]byte
	copy(sum[:], h.Sum(nil))
	return sum
}

// ConfigKey computes a length-prefixed, collision-resistant identity digest for all
// security-relevant and connection-relevant fields of a rest.Config.
func ConfigKey(cfg *rest.Config) [32]byte {
	if cfg == nil {
		return [32]byte{}
	}
	h := sha256.New()
	var lenBuf [8]byte
	writeBytes := func(b []byte) {
		binary.LittleEndian.PutUint64(lenBuf[:], uint64(len(b)))
		h.Write(lenBuf[:])
		h.Write(b)
	}
	writeStr := func(s string) {
		binary.LittleEndian.PutUint64(lenBuf[:], uint64(len(s)))
		h.Write(lenBuf[:])
		h.Write([]byte(s))
	}
	writeUint64 := func(v uint64) {
		binary.LittleEndian.PutUint64(lenBuf[:], v)
		h.Write(lenBuf[:])
	}
	writeBool := func(b bool) {
		if b {
			h.Write([]byte{1})
		} else {
			h.Write([]byte{0})
		}
	}

	writeStr(cfg.Host)
	writeStr(cfg.APIPath)
	writeStr(cfg.Username)
	writeStr(cfg.Password)
	writeStr(cfg.BearerToken)
	writeStr(cfg.BearerTokenFile)

	// Impersonation identity (including Extra map with sorted keys)
	writeStr(cfg.Impersonate.UserName)
	writeStr(cfg.Impersonate.UID)
	writeUint64(uint64(len(cfg.Impersonate.Groups)))
	for _, g := range cfg.Impersonate.Groups {
		writeStr(g)
	}
	if len(cfg.Impersonate.Extra) > 0 {
		keys := make([]string, 0, len(cfg.Impersonate.Extra))
		for k := range cfg.Impersonate.Extra {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		writeUint64(uint64(len(keys)))
		for _, k := range keys {
			writeStr(k)
			vals := cfg.Impersonate.Extra[k]
			writeUint64(uint64(len(vals)))
			for _, v := range vals {
				writeStr(v)
			}
		}
	} else {
		writeUint64(0)
	}

	// TLS config
	writeStr(cfg.ServerName)
	writeStr(cfg.CAFile)
	writeStr(cfg.CertFile)
	writeStr(cfg.KeyFile)
	writeBool(cfg.Insecure)
	writeBytes(cfg.CAData)
	writeBytes(cfg.CertData)
	writeBytes(cfg.KeyData)
	writeUint64(uint64(len(cfg.NextProtos)))
	for _, p := range cfg.NextProtos {
		writeStr(p)
	}

	// ExecProvider (e.g. EKS/GKE/AKS credential plugins)
	if cfg.ExecProvider != nil {
		writeBool(true)
		writeStr(cfg.ExecProvider.Command)
		writeStr(cfg.ExecProvider.APIVersion)
		writeStr(cfg.ExecProvider.InstallHint)
		writeStr(string(cfg.ExecProvider.InteractiveMode))
		writeBool(cfg.ExecProvider.ProvideClusterInfo)
		writeUint64(uint64(len(cfg.ExecProvider.Args)))
		for _, a := range cfg.ExecProvider.Args {
			writeStr(a)
		}
		writeUint64(uint64(len(cfg.ExecProvider.Env)))
		for _, env := range cfg.ExecProvider.Env {
			writeStr(env.Name)
			writeStr(env.Value)
		}
	} else {
		writeBool(false)
	}

	// AuthProvider (e.g. OIDC)
	if cfg.AuthProvider != nil {
		writeBool(true)
		writeStr(cfg.AuthProvider.Name)
		keys := make([]string, 0, len(cfg.AuthProvider.Config))
		for k := range cfg.AuthProvider.Config {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		writeUint64(uint64(len(keys)))
		for _, k := range keys {
			writeStr(k)
			writeStr(cfg.AuthProvider.Config[k])
		}
	} else {
		writeBool(false)
	}

	// Rate limits, timeout, compression, user-agent & content type
	writeUint64(uint64(math.Float32bits(cfg.QPS)))
	var numBuf [24]byte
	writeBytes(strconv.AppendInt(numBuf[:0], int64(cfg.Burst), 10))
	writeBytes(strconv.AppendInt(numBuf[:0], int64(cfg.Timeout), 10))
	writeBool(cfg.DisableCompression)
	writeStr(cfg.UserAgent)
	writeStr(cfg.ContentType)

	var sum [32]byte
	copy(sum[:], h.Sum(nil))
	return sum
}

// Get returns a cached Entry for cfg, creating it once via singleflight on cache miss.
func (c *Cache) Get(cfg *rest.Config) (*Entry, error) {
	if cfg == nil {
		return nil, errors.New("k8scache: nil rest.Config")
	}
	if !isCacheable(cfg) {
		return buildEntry(cfg, nil, false)
	}

	key := ConfigKey(cfg)

	now := time.Now()
	c.mu.Lock()
	if elem, ok := c.entries[key]; ok {
		node := elem.Value.(*cacheNode)
		node.lastUsed = now
		c.lru.MoveToFront(elem)
		entry := node.entry
		c.mu.Unlock()
		return entry, nil
	}
	c.mu.Unlock()

	v, err, _ := c.sf.Do(string(key[:]), func() (any, error) {
		now := time.Now()
		c.mu.Lock()
		if elem, ok := c.entries[key]; ok {
			node := elem.Value.(*cacheNode)
			node.lastUsed = now
			c.lru.MoveToFront(elem)
			entry := node.entry
			c.mu.Unlock()
			return entry, nil
		}
		c.mu.Unlock()

		var entryRef atomic.Pointer[Entry]
		onUnauthorized := func() {
			if target := entryRef.Load(); target != nil {
				c.invalidateEntry(key, target)
			}
		}
		entry, buildErr := buildEntry(cfg, onUnauthorized, true)
		if buildErr != nil {
			return nil, buildErr
		}
		entryRef.Store(entry)

		now = time.Now()
		var evicted []*Entry
		c.mu.Lock()
		if elem, ok := c.entries[key]; ok {
			node := elem.Value.(*cacheNode)
			node.lastUsed = now
			c.lru.MoveToFront(elem)
			existing := node.entry
			c.mu.Unlock()
			entry.closeIdle()
			return existing, nil
		}
		evicted = append(evicted, c.evictExpiredLocked(now)...)
		for c.lru.Len() >= maxCacheEntries {
			oldest := c.lru.Back()
			if oldest == nil {
				break
			}
			c.lru.Remove(oldest)
			node := oldest.Value.(*cacheNode)
			delete(c.entries, node.key)
			evicted = append(evicted, node.entry)
		}
		elem := c.lru.PushFront(&cacheNode{key: key, entry: entry, lastUsed: now})
		c.entries[key] = elem
		c.mu.Unlock()

		for _, old := range evicted {
			old.closeIdle()
		}
		return entry, nil
	})
	if err != nil {
		return nil, err
	}
	return v.(*Entry), nil
}

// Invalidate removes the cached entry for cfg (e.g. after auth error or cluster deletion)
// and closes its idle HTTP connections.
func (c *Cache) Invalidate(cfg *rest.Config) {
	if cfg == nil {
		return
	}
	key := ConfigKey(cfg)
	var removed *Entry
	c.mu.Lock()
	if elem, ok := c.entries[key]; ok {
		c.lru.Remove(elem)
		removed = elem.Value.(*cacheNode).entry
		delete(c.entries, key)
	}
	c.mu.Unlock()
	if removed != nil {
		removed.closeIdle()
	}
}

// invalidateEntry removes key only if its currently cached entry matches target,
// preventing a delayed 401 on an old entry from evicting a newer replacement entry.
// Shared TLS transport pools are left untouched so one tenant's 401 does not disrupt
// idle HTTP/2 sockets of healthy peers on the same cluster.
func (c *Cache) invalidateEntry(key [32]byte, target *Entry) {
	var removed *Entry
	c.mu.Lock()
	if elem, ok := c.entries[key]; ok {
		node := elem.Value.(*cacheNode)
		if node.entry == target {
			c.lru.Remove(elem)
			delete(c.entries, key)
			removed = node.entry
		}
	}
	c.mu.Unlock()
	if removed != nil && removed.ownsTransport {
		removed.closeIdle()
	}
}

// Clear removes all cached entries (useful in tests) and closes idle connections on
// both private and shared sharded HTTP/2 transport pools.
func (c *Cache) Clear() {
	c.mu.Lock()
	oldEntries := make([]*Entry, 0, len(c.entries))
	for _, elem := range c.entries {
		oldEntries = append(oldEntries, elem.Value.(*cacheNode).entry)
	}
	c.entries = make(map[[32]byte]*list.Element)
	c.lru.Init()
	c.mu.Unlock()
	for _, e := range oldEntries {
		e.closeIdle()
	}
	clearShardedPools()
}

// authEvictingTransport evicts the k8scache entry when any request receives HTTP 401
// Unauthorized so rotated or expired credentials (e.g. EKS tokens, ExecProvider,
// BearerTokenFile) are never stuck in the client or discovery cache.
// HTTP 403 Forbidden is intentionally NOT treated as credential expiry because tenant
// impersonation RBAC denials are normal and must not trigger cluster discovery storms.
type authEvictingTransport struct {
	base           http.RoundTripper
	onUnauthorized func()
}

func (t *authEvictingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := t.base.RoundTrip(req)
	if resp != nil && resp.StatusCode == http.StatusUnauthorized && t.onUnauthorized != nil {
		t.onUnauthorized()
	}
	return resp, err
}

func (t *authEvictingTransport) CloseIdleConnections() {
	if ic, ok := t.base.(interface{ CloseIdleConnections() }); ok {
		ic.CloseIdleConnections()
	}
}

func (t *authEvictingTransport) WrappedRoundTripper() http.RoundTripper {
	return t.base
}

// shardedRoundTripper spreads concurrent HTTP/2 requests across N independent
// *http.Transport instances (each with its own TCP socket) to avoid single-connection
// TCP head-of-line blocking and slow-start waves on cross-region clusters (e.g. EKS).
type shardedRoundTripper struct {
	shards []*http.Transport
	next   atomic.Uint64
}

func (s *shardedRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	idx := s.next.Add(1) - 1
	return s.shards[idx%uint64(len(s.shards))].RoundTrip(req)
}

func (s *shardedRoundTripper) CloseIdleConnections() {
	for _, tr := range s.shards {
		tr.CloseIdleConnections()
	}
}

type shardedPoolKey struct {
	tlsHash            [32]byte
	disableCompression bool
	dialHolder         *transport.DialHolder
}

var (
	shardedPoolMu sync.Mutex
	shardedPools  = make(map[shardedPoolKey]*shardedRoundTripper)
)

func computeShardedPoolKey(tcfg *transport.Config) shardedPoolKey {
	h := sha256.New()
	writeStr := func(s string) {
		var lb [8]byte
		binary.LittleEndian.PutUint64(lb[:], uint64(len(s)))
		_, _ = h.Write(lb[:])
		_, _ = h.Write([]byte(s))
	}
	writeBytes := func(b []byte) {
		var lb [8]byte
		binary.LittleEndian.PutUint64(lb[:], uint64(len(b)))
		_, _ = h.Write(lb[:])
		_, _ = h.Write(b)
	}
	if tcfg.TLS.Insecure {
		_, _ = h.Write([]byte{1})
	} else {
		_, _ = h.Write([]byte{0})
	}
	writeStr(tcfg.TLS.ServerName)
	writeBytes(tcfg.TLS.CAData)
	writeBytes(tcfg.TLS.CertData)
	writeBytes(tcfg.TLS.KeyData)
	for _, p := range tcfg.TLS.NextProtos {
		writeStr(p)
	}
	var sum [32]byte
	copy(sum[:], h.Sum(nil))
	return shardedPoolKey{
		tlsHash:            sum,
		disableCompression: tcfg.DisableCompression,
		dialHolder:         tcfg.DialHolder,
	}
}

func clearShardedPools() {
	shardedPoolMu.Lock()
	old := make([]*shardedRoundTripper, 0, len(shardedPools))
	for _, p := range shardedPools {
		old = append(old, p)
	}
	clear(shardedPools)
	shardedPoolMu.Unlock()
	for _, p := range old {
		p.CloseIdleConnections()
	}
}

func getOrCreateShardedPool(transportCfg *transport.Config) (*shardedRoundTripper, error) {
	key := computeShardedPoolKey(transportCfg)
	shardedPoolMu.Lock()
	if existing, ok := shardedPools[key]; ok {
		shardedPoolMu.Unlock()
		return existing, nil
	}
	shardedPoolMu.Unlock()

	tlsCfg, err := transport.TLSConfigFor(transportCfg)
	if err != nil {
		return nil, err
	}

	dialCtx := (&net.Dialer{
		Timeout:   30 * time.Second,
		KeepAlive: 30 * time.Second,
	}).DialContext
	if transportCfg.DialHolder != nil && transportCfg.DialHolder.Dial != nil {
		// Preserve client-go's exec.Authenticator connrotation dialer so EKS ExecProvider
		// clusters get the 4-shard HTTP/2 pool AND clean connection rotation.
		dialCtx = transportCfg.DialHolder.Dial
	}
	proxier := utilnet.NewProxierWithNoProxyCIDR(http.ProxyFromEnvironment)

	shards := make([]*http.Transport, remoteHTTP2Shards)
	for i := range shards {
		var shardTLS *tls.Config
		if tlsCfg != nil {
			shardTLS = tlsCfg.Clone()
		}
		shards[i] = &http.Transport{
			Proxy:                 proxier,
			DialContext:           dialCtx,
			TLSClientConfig:       shardTLS,
			DisableCompression:    transportCfg.DisableCompression,
			ForceAttemptHTTP2:     true,
			MaxIdleConns:          32,
			MaxIdleConnsPerHost:   16,
			IdleConnTimeout:       90 * time.Second,
			TLSHandshakeTimeout:   10 * time.Second,
			ExpectContinueTimeout: 1 * time.Second,
			HTTP2: &http.HTTP2Config{
				// Proactively probe idle HTTP/2 sockets so NAT/NLB idle timeouts (e.g. AWS EKS)
				// are detected before a burst of concurrent PATCHes hits a dead connection.
				SendPingTimeout: 30 * time.Second,
				PingTimeout:     15 * time.Second,
			},
		}
	}
	created := &shardedRoundTripper{shards: shards}

	shardedPoolMu.Lock()
	if existing, ok := shardedPools[key]; ok {
		shardedPoolMu.Unlock()
		created.CloseIdleConnections()
		return existing, nil
	}
	if len(shardedPools) >= maxCacheEntries {
		clear(shardedPools)
	}
	shardedPools[key] = created
	shardedPoolMu.Unlock()
	return created, nil
}

func newShardedHTTPClient(cfg *rest.Config) (*http.Client, http.RoundTripper, bool, error) {
	if os.Getenv("DISABLE_HTTP2") != "" {
		return nil, nil, false, nil
	}
	if len(cfg.NextProtos) > 0 && !slices.Contains(cfg.NextProtos, "h2") {
		return nil, nil, false, nil
	}
	transportCfg, err := cfg.TransportConfig()
	if err != nil {
		return nil, nil, false, err
	}
	// Fall back to client-go's standard transport whenever custom transports/proxies,
	// dynamic GetCert callbacks, or on-disk CA/cert file rotation are in use.
	if transportCfg.Transport != nil ||
		transportCfg.Proxy != nil ||
		transportCfg.TLS.GetCertHolder != nil ||
		transportCfg.TLS.ReloadTLSFiles ||
		transportCfg.TLS.ReloadCAFiles ||
		transportCfg.TLS.CAFile != "" ||
		transportCfg.TLS.CertFile != "" ||
		transportCfg.TLS.KeyFile != "" {
		return nil, nil, false, nil
	}
	base, err := getOrCreateShardedPool(transportCfg)
	if err != nil {
		return nil, nil, false, err
	}
	rt, err := transport.HTTPWrappersForConfig(transportCfg, base)
	if err != nil {
		return nil, nil, false, err
	}
	return &http.Client{
		Transport: rt,
		Timeout:   cfg.Timeout,
	}, base, true, nil
}

func buildEntry(src *rest.Config, onUnauthorized func(), allowSharding bool) (*Entry, error) {
	cfg := rest.CopyConfig(src)
	if cfg.Timeout == 0 {
		cfg.Timeout = defaultHTTPTimeout
	}

	// Compute stable identity before attaching a shared per-Entry RateLimiter so all
	// sub-clients (Dynamic, rawREST, Metadata, Clientset, Discovery) share ONE configured
	// QPS/Burst token bucket instead of multiplying effective burst 4-5x.
	identity := ConfigKey(cfg)
	if cfg.RateLimiter == nil && cfg.QPS > 0 {
		burst := cfg.Burst
		if burst <= 0 {
			burst = 1
		}
		cfg.RateLimiter = flowcontrol.NewTokenBucketRateLimiter(cfg.QPS, burst)
	}

	// Capture the raw base transport before any existing WrapTransport (such as
	// libsveltos/lib/clustercache's authInvalidatingTransport, which does not forward
	// CloseIdleConnections) wraps it, then layer OTel tracing and 401 self-eviction.
	var (
		captureOnce  sync.Once
		capturedBase http.RoundTripper
	)
	prevWrap := cfg.WrapTransport
	cfg.WrapTransport = func(rt http.RoundTripper) http.RoundTripper {
		captureOnce.Do(func() {
			capturedBase = rt
		})
		if prevWrap != nil {
			rt = prevWrap(rt)
		}
		if onUnauthorized != nil {
			rt = &authEvictingTransport{
				base:           rt,
				onUnauthorized: onUnauthorized,
			}
		}
		return sveltosotel.WrapTransport("k8scache", rt)
	}

	var (
		httpClient *http.Client
		usedShared bool
		err        error
	)
	if allowSharding && cfg.Transport == nil && cfg.Dial == nil && cfg.Proxy == nil {
		var shardedBase http.RoundTripper
		httpClient, shardedBase, usedShared, err = newShardedHTTPClient(cfg)
		if err != nil {
			return nil, err
		}
		if usedShared {
			capturedBase = shardedBase
		}
	}
	if httpClient == nil {
		httpClient, err = rest.HTTPClientFor(cfg)
		if err != nil {
			return nil, err
		}
	}

	dynClient, err := dynamic.NewForConfigAndClient(cfg, httpClient)
	if err != nil {
		return nil, err
	}

	rawCfg := dynamic.ConfigFor(cfg)
	rawCfg.GroupVersion = nil
	rawCfg.APIPath = "/if-you-see-this-search-for-the-break"
	rawREST, err := rest.UnversionedRESTClientForConfigAndClient(rawCfg, httpClient)
	if err != nil {
		return nil, err
	}

	// Build a separate watch HTTP client with Timeout=0 sharing the same transport so
	// long-lived watch streams are never terminated by defaultHTTPTimeout.
	watchHTTPClient := &http.Client{
		Transport: httpClient.Transport,
		Timeout:   0,
	}
	watchCfg := rest.CopyConfig(cfg)
	watchCfg.Timeout = 0
	watchDynClient, err := dynamic.NewForConfigAndClient(watchCfg, watchHTTPClient)
	if err != nil {
		return nil, err
	}

	metaClient, err := metadata.NewForConfigAndClient(cfg, httpClient)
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
		Identity:        identity,
		ClusterKey:      ClusterEndpointKey(cfg),
		Config:          cfg,
		HTTPClient:      httpClient,
		Dynamic:         dynClient,
		WatchDynamic:    watchDynClient,
		WatchHTTPClient: watchHTTPClient,
		Metadata:        metaClient,
		Clientset:       clientset,
		CachedDiscovery: cachedDC,
		Mapper:          mapper,
		rawREST:         rawREST,
		baseTransport:   capturedBase,
		ownsTransport:   false,
		mappings:        make(map[schema.GroupVersionKind]*meta.RESTMapping),
		ctrlClients:     make(map[*runtime.Scheme]client.Client),
	}, nil
}

// GetDynamicResourceInterface is a convenience wrapper over Default().Get(cfg).DynamicResourceInterface.
func GetDynamicResourceInterface(cfg *rest.Config, gvk schema.GroupVersionKind, namespace string) (dynamic.ResourceInterface, error) {
	entry, err := Default().Get(cfg)
	if err != nil {
		return nil, err
	}
	dr, _, err := entry.DynamicResourceInterface(gvk, namespace)
	return dr, err
}

// GetWatchDynamicResourceInterface returns a Dynamic ResourceInterface with Timeout=0
// suitable for long-lived Kubernetes Reflector / Watch streams.
func GetWatchDynamicResourceInterface(cfg *rest.Config, gvk schema.GroupVersionKind, namespace string) (dynamic.ResourceInterface, error) {
	entry, err := Default().Get(cfg)
	if err != nil {
		return nil, err
	}
	dr, _, err := entry.WatchDynamicResourceInterface(gvk, namespace)
	return dr, err
}

// GetDynamicClient returns the cached dynamic.Interface for cfg.
func GetDynamicClient(cfg *rest.Config) (dynamic.Interface, error) {
	entry, err := Default().Get(cfg)
	if err != nil {
		return nil, err
	}
	return entry.Dynamic, nil
}

// GetClientset returns the cached kubernetes.Interface for cfg.
func GetClientset(cfg *rest.Config) (kubernetes.Interface, error) {
	entry, err := Default().Get(cfg)
	if err != nil {
		return nil, err
	}
	return entry.Clientset, nil
}

// GetDiscoveryAndMapper returns the cached discovery client and a resettable RESTMapper
// for cfg whose Reset() also invalidates the per-Entry O(1) RESTMapping cache.
func GetDiscoveryAndMapper(cfg *rest.Config) (discovery.CachedDiscoveryInterface, meta.ResettableRESTMapper, error) {
	entry, err := Default().Get(cfg)
	if err != nil {
		return nil, nil, err
	}
	return entry.CachedDiscovery, entry.ResettableMapper(), nil
}
