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
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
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

// GetAppliedState returns the last server-confirmed applied state for key on this Entry.
func (e *Entry) GetAppliedState(key AppliedObjectKey) (AppliedObjectState, bool) {
	b := e.stateBucket()
	if b == nil {
		return AppliedObjectState{}, false
	}
	b.appliedMu.RLock()
	st, ok := b.appliedStates[key]
	b.appliedMu.RUnlock()
	return st, ok
}

// HasAppliedState reports whether key has a server-confirmed applied state on this Entry.
func (e *Entry) HasAppliedState(key AppliedObjectKey) bool {
	b := e.stateBucket()
	if b == nil {
		return false
	}
	b.appliedMu.RLock()
	st, ok := b.appliedStates[key]
	b.appliedMu.RUnlock()
	return ok && st.ResourceVersion != ""
}

// SetAppliedState records the last server-confirmed applied state for key on this Entry.
func (e *Entry) SetAppliedState(key AppliedObjectKey, state AppliedObjectState) {
	b := e.stateBucket()
	if b == nil || state.ResourceVersion == "" {
		return
	}
	b.appliedMu.Lock()
	if b.appliedStates == nil {
		b.appliedStates = make(map[AppliedObjectKey]AppliedObjectState)
	}
	if len(b.appliedStates) >= maxAppliedStates {
		clear(b.appliedStates)
	}
	b.appliedStates[key] = state
	b.appliedMu.Unlock()
}

// ForgetAppliedState removes key from the applied-state cache (e.g. after conflict or undeploy).
func (e *Entry) ForgetAppliedState(key AppliedObjectKey) {
	b := e.stateBucket()
	if b == nil {
		return
	}
	b.appliedMu.Lock()
	delete(b.appliedStates, key)
	b.appliedMu.Unlock()
}

// RecordAppliedConflict forgets key and puts it on an optimistic-SSA cooldown so objects
// whose ResourceVersion is frequently mutated by other controllers (e.g. Deployment status)
// do not repeatedly pay a 409 Conflict + fallback round trip.
func (e *Entry) RecordAppliedConflict(key AppliedObjectKey, cooldown time.Duration) {
	b := e.stateBucket()
	if b == nil {
		return
	}
	now := time.Now()
	b.appliedMu.Lock()
	delete(b.appliedStates, key)
	if cooldown > 0 {
		if b.appliedCooldowns == nil {
			b.appliedCooldowns = make(map[AppliedObjectKey]time.Time)
		}
		if len(b.appliedCooldowns) >= maxAppliedStates {
			for k, exp := range b.appliedCooldowns {
				if !now.Before(exp) {
					delete(b.appliedCooldowns, k)
				}
			}
			if len(b.appliedCooldowns) >= maxAppliedStates {
				clear(b.appliedCooldowns)
			}
		}
		b.appliedCooldowns[key] = now.Add(cooldown)
	}
	b.appliedMu.Unlock()
}

// IsAppliedCoolingDown reports whether optimistic SSA is currently cooling down for key.
func (e *Entry) IsAppliedCoolingDown(key AppliedObjectKey) bool {
	b := e.stateBucket()
	if b == nil {
		return false
	}
	b.appliedMu.RLock()
	exp, ok := b.appliedCooldowns[key]
	b.appliedMu.RUnlock()
	return ok && time.Now().Before(exp)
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
