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
	"io"
	"sync"
	"sync/atomic"

	"helm.sh/helm/v4/pkg/action"
	chartcommon "helm.sh/helm/v4/pkg/chart/common"
	"helm.sh/helm/v4/pkg/kube"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/cli-runtime/pkg/resource"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/rest"

	"github.com/projectsveltos/addon-controller/pkg/k8scache"
)

const (
	maxHelmParallelApply = 16
	defaultWaveSliceCap  = 4
)

// wrapActionConfigFast attaches a parallel wave-applying kube.Interface wrapper
// to actionConfig when operating against a cached rest.Config. Capabilities are
// populated lazily via populateCachedHelmCapabilities only for install/upgrade
// actions (coalesced via singleflight) so read-only/uninstall calls never pay
// /version or discovery overhead.
func wrapActionConfigFast(actionConfig *action.Configuration, restCfg *rest.Config) {
	if actionConfig == nil || restCfg == nil {
		return
	}
	if kc, ok := actionConfig.KubeClient.(*kube.Client); ok {
		actionConfig.KubeClient = &fastHelmKubeClient{
			Client:  kc,
			restCfg: restCfg,
		}
	}
}

// ensureCachedHelmCapabilities seeds actionConfig.Capabilities from k8scache.Entry
// (coalesced via singleflight across concurrent workers on the same cluster) so
// Helm's getCapabilities() skips dc.Invalidate() + /version + /api + /apis.
func ensureCachedHelmCapabilities(actionConfig *action.Configuration) {
	if actionConfig == nil || actionConfig.Capabilities != nil {
		return
	}
	fk, ok := actionConfig.KubeClient.(*fastHelmKubeClient)
	if !ok || fk.restCfg == nil {
		return
	}
	entry, err := k8scache.Default().Get(fk.restCfg)
	if err != nil || entry == nil {
		return
	}
	populateCachedHelmCapabilities(actionConfig, entry)
}

// enableFastSSAUpgrade enables fast parallel SSA updates on actionConfig's
// fastHelmKubeClient and returns a restore function. Callers must only enable this
// for non-DryRun, non-ForceReplace upgrades whose previous release already used SSA.
func enableFastSSAUpgrade(actionConfig *action.Configuration) func() {
	if actionConfig == nil {
		return func() {}
	}
	fk, ok := actionConfig.KubeClient.(*fastHelmKubeClient)
	if !ok {
		return func() {}
	}
	prev := fk.fastSSAUpdate.Swap(true)
	return func() {
		fk.fastSSAUpdate.Store(prev)
	}
}

// populateCachedHelmCapabilities seeds actionConfig.Capabilities from k8scache.Entry so
// Helm's actionConfig.getCapabilities() skips dc.Invalidate() + /version + /api + /apis
// on every install/upgrade.
func populateCachedHelmCapabilities(actionConfig *action.Configuration, entry *k8scache.Entry) {
	if actionConfig.Capabilities != nil || entry == nil {
		return
	}
	raw := entry.GetOrComputeHelmCapabilities(func() any {
		dc := entry.CachedDiscovery
		if dc == nil {
			return nil
		}
		kubeVersion, err := dc.ServerVersion()
		if err != nil {
			return nil
		}
		apiVersions, err := action.GetVersionSet(dc)
		if err != nil && !discovery.IsGroupDiscoveryFailedError(err) {
			return nil
		}
		return &chartcommon.Capabilities{
			APIVersions: apiVersions,
			KubeVersion: chartcommon.KubeVersion{
				Version: kubeVersion.GitVersion,
				Major:   kubeVersion.Major,
				Minor:   kubeVersion.Minor,
			},
			HelmVersion: chartcommon.DefaultCapabilities.HelmVersion,
		}
	})
	if cached, ok := raw.(*chartcommon.Capabilities); ok && cached != nil {
		actionConfig.Capabilities = cached.Copy()
	}
}

// fastHelmKubeClient wraps Helm's *kube.Client to:
//   - skip the redundant /version ping in IsReachable (real API calls surface unreachability immediately),
//   - skip the ~1.6MB client-side OpenAPI schema download in Build (server-side Strict SSA validates on apply),
//   - apply consecutive same-kind resource waves concurrently (preserving Helm's exact kind install order),
//   - skip per-object pre-GETs during steady-state SSA upgrades when no resources are being deleted.
type fastHelmKubeClient struct {
	*kube.Client
	restCfg       *rest.Config
	fastSSAUpdate atomic.Bool
}

func (f *fastHelmKubeClient) IsReachable() error {
	return nil
}

func (f *fastHelmKubeClient) Build(reader io.Reader, _ bool) (kube.ResourceList, error) {
	return f.Client.Build(reader, false)
}

func (f *fastHelmKubeClient) Create(resources kube.ResourceList, options ...kube.ClientCreateOption) (*kube.Result, error) {
	if len(resources) <= 1 {
		return f.Client.Create(resources, options...)
	}

	created := make(kube.ResourceList, 0, len(resources))
	for _, wave := range splitSameKindWaves(resources) {
		waveCreated, err := f.applyWaveParallel(wave, options...)
		created = append(created, waveCreated...)
		if err != nil {
			return &kube.Result{Created: created}, err
		}
	}
	return &kube.Result{Created: created}, nil
}

func (f *fastHelmKubeClient) Update(originals, targets kube.ResourceList, options ...kube.ClientUpdateOption) (*kube.Result, error) {
	if !f.fastSSAUpdate.Load() || len(originals.Difference(targets)) > 0 {
		return f.Client.Update(originals, targets, options...)
	}

	origSet := make(map[helmResourceKey]struct{}, len(originals))
	for _, info := range originals {
		origSet[helmInfoKey(info)] = struct{}{}
	}

	ssaOpts := []kube.ClientCreateOption{kube.ClientCreateOptionServerSideApply(true, true)}
	res := &kube.Result{
		Created: make(kube.ResourceList, 0),
		Updated: make(kube.ResourceList, 0, len(targets)),
	}

	for _, wave := range splitSameKindWaves(targets) {
		applied, err := f.applyWaveParallel(wave, ssaOpts...)
		for _, info := range applied {
			if _, existed := origSet[helmInfoKey(info)]; existed {
				res.Updated = append(res.Updated, info)
			} else {
				res.Created = append(res.Created, info)
			}
		}
		if err != nil {
			return res, err
		}
	}
	return res, nil
}

func (f *fastHelmKubeClient) applyWaveParallel(wave kube.ResourceList, options ...kube.ClientCreateOption) (kube.ResourceList, error) {
	if len(wave) == 1 {
		if _, err := f.Client.Create(wave, options...); err != nil {
			return nil, err
		}
		return wave, nil
	}

	errs := make([]error, len(wave))
	sem := make(chan struct{}, min(maxHelmParallelApply, len(wave)))
	var wg sync.WaitGroup
	for i, info := range wave {
		wg.Add(1)
		sem <- struct{}{}
		go func(idx int, item *resource.Info) {
			defer wg.Done()
			defer func() { <-sem }()
			_, errs[idx] = f.Client.Create(kube.ResourceList{item}, options...)
		}(i, info)
	}
	wg.Wait()

	succeeded := make(kube.ResourceList, 0, len(wave))
	var firstErr error
	for i, info := range wave {
		if errs[i] != nil {
			if firstErr == nil {
				firstErr = errs[i]
			}
			continue
		}
		succeeded = append(succeeded, info)
	}
	return succeeded, firstErr
}

type helmResourceKey struct {
	gvk       schema.GroupVersionKind
	namespace string
	name      string
}

func helmInfoKey(info *resource.Info) helmResourceKey {
	if info == nil {
		return helmResourceKey{}
	}
	var gvk schema.GroupVersionKind
	if info.Mapping != nil {
		gvk = info.Mapping.GroupVersionKind
	} else if info.Object != nil {
		gvk = info.Object.GetObjectKind().GroupVersionKind()
	}
	return helmResourceKey{
		gvk:       gvk,
		namespace: info.Namespace,
		name:      info.Name,
	}
}

// splitSameKindWaves partitions resources into contiguous runs sharing the same GVK
// with no duplicate (GVK, namespace, name) within a wave, preserving Helm's install order.
func splitSameKindWaves(resources kube.ResourceList) []kube.ResourceList {
	if len(resources) == 0 {
		return nil
	}
	waves := make([]kube.ResourceList, 0, defaultWaveSliceCap)
	start := 0
	curGVK := helmInfoKey(resources[0]).gvk
	seen := map[helmResourceKey]struct{}{helmInfoKey(resources[0]): {}}

	for i := 1; i < len(resources); i++ {
		k := helmInfoKey(resources[i])
		_, dup := seen[k]
		if k.gvk != curGVK || dup {
			waves = append(waves, resources[start:i])
			start = i
			curGVK = k.gvk
			clear(seen)
		}
		seen[k] = struct{}{}
	}
	waves = append(waves, resources[start:])
	return waves
}
