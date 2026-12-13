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

package scope

import (
	"context"
	"reflect"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"

	configv1beta1 "github.com/projectsveltos/addon-controller/api/v1beta1"
	libsveltosv1beta1 "github.com/projectsveltos/libsveltos/api/v1beta1"
)

// fastPatcher replaces cluster-api's heavyweight patch.Helper (which performs
// multiple full DeepCopies, JSON marshals, and Unstructured conversions on every
// call) with a direct typed diff + client.MergeFrom patcher for Sveltos CRDs.
type fastPatcher struct {
	client client.Client
	before client.Object
}

func newFastPatcher(obj client.Object, c client.Client) *fastPatcher {
	return &fastPatcher{
		client: c,
		before: obj.DeepCopyObject().(client.Object),
	}
}

func (p *fastPatcher) Patch(ctx context.Context, obj client.Object) error {
	mainChanged, statusChanged := diffObject(p.before, obj)
	if !mainChanged && !statusChanged {
		return nil
	}

	// Snapshot pre-patch status baseline before mainChanged overwrites p.before,
	// so Status().Patch emits strictly {"status": {...}} with only this reconciler's
	// deltas (never leaking metadata.resourceVersion/spec and never reverting concurrent
	// worker status updates like DeployedGVKs or HelmReleaseSummaries).
	var (
		prePatchStatus any
		desiredStatus  any
		statusBefore   client.Object
	)
	if statusChanged {
		statusBefore = p.before
		if mainChanged {
			prePatchStatus = cloneStatus(p.before)
			desiredStatus = cloneStatus(obj)
		}
	}

	if mainChanged {
		patchObj := client.MergeFromWithOptions(p.before, client.MergeFromWithOptimisticLock{})
		if err := p.client.Patch(ctx, obj, patchObj); err != nil {
			return err
		}
		p.before = obj.DeepCopyObject().(client.Object)
		if statusChanged {
			// Build statusBefore from the post-main-patch object (matching metadata/RV/spec)
			// but with pre-patch status, so MergeFrom produces a status-only JSON patch.
			statusBefore = p.before.DeepCopyObject().(client.Object)
			setStatus(statusBefore, prePatchStatus)
			setStatus(obj, desiredStatus)
		}
	}

	if statusChanged {
		// If the object was just deleted (finalizers removed), skip status patch if gone.
		if !obj.GetDeletionTimestamp().IsZero() && len(obj.GetFinalizers()) == 0 {
			return nil
		}
		// Match upstream CAPI patch.Helper: plain MergeFrom (no optimistic lock) on
		// status so disjoint status fields updated concurrently by workers (e.g.
		// DeployedGVKs, HelmReleaseSummaries) do not trigger 409 conflict storms.
		patchObj := client.MergeFrom(statusBefore)
		if err := p.client.Status().Patch(ctx, obj, patchObj); err != nil {
			if apierrors.IsNotFound(err) && !obj.GetDeletionTimestamp().IsZero() {
				return nil
			}
			return err
		}
		p.before = obj.DeepCopyObject().(client.Object)
	}

	return nil
}

func metaChanged(a, b client.Object) bool {
	if !reflect.DeepEqual(a.GetLabels(), b.GetLabels()) {
		return true
	}
	if !reflect.DeepEqual(a.GetAnnotations(), b.GetAnnotations()) {
		return true
	}
	if !reflect.DeepEqual(a.GetFinalizers(), b.GetFinalizers()) {
		return true
	}
	if !reflect.DeepEqual(a.GetOwnerReferences(), b.GetOwnerReferences()) {
		return true
	}
	return false
}

func diffObject(before, after client.Object) (mainChanged, statusChanged bool) {
	mainChanged = metaChanged(before, after)

	switch b := before.(type) {
	case *configv1beta1.ClusterSummary:
		a := after.(*configv1beta1.ClusterSummary)
		if !mainChanged {
			mainChanged = !reflect.DeepEqual(b.Spec, a.Spec)
		}
		statusChanged = !reflect.DeepEqual(b.Status, a.Status)
	case *configv1beta1.ClusterProfile:
		a := after.(*configv1beta1.ClusterProfile)
		if !mainChanged {
			mainChanged = !reflect.DeepEqual(b.Spec, a.Spec)
		}
		statusChanged = !reflect.DeepEqual(b.Status, a.Status)
	case *configv1beta1.Profile:
		a := after.(*configv1beta1.Profile)
		if !mainChanged {
			mainChanged = !reflect.DeepEqual(b.Spec, a.Spec)
		}
		statusChanged = !reflect.DeepEqual(b.Status, a.Status)
	case *libsveltosv1beta1.ClusterSet:
		a := after.(*libsveltosv1beta1.ClusterSet)
		if !mainChanged {
			mainChanged = !reflect.DeepEqual(b.Spec, a.Spec)
		}
		statusChanged = !reflect.DeepEqual(b.Status, a.Status)
	case *libsveltosv1beta1.Set:
		a := after.(*libsveltosv1beta1.Set)
		if !mainChanged {
			mainChanged = !reflect.DeepEqual(b.Spec, a.Spec)
		}
		statusChanged = !reflect.DeepEqual(b.Status, a.Status)
	case *configv1beta1.ClusterPromotion:
		a := after.(*configv1beta1.ClusterPromotion)
		if !mainChanged {
			mainChanged = !reflect.DeepEqual(b.Spec, a.Spec)
		}
		statusChanged = !reflect.DeepEqual(b.Status, a.Status)
	default:
		mainChanged = true
		statusChanged = true
	}
	return mainChanged, statusChanged
}

func cloneStatus(obj client.Object) any {
	switch o := obj.(type) {
	case *configv1beta1.ClusterSummary:
		return *o.Status.DeepCopy()
	case *configv1beta1.ClusterProfile:
		return *o.Status.DeepCopy()
	case *configv1beta1.Profile:
		return *o.Status.DeepCopy()
	case *libsveltosv1beta1.ClusterSet:
		return *o.Status.DeepCopy()
	case *libsveltosv1beta1.Set:
		return *o.Status.DeepCopy()
	case *configv1beta1.ClusterPromotion:
		return *o.Status.DeepCopy()
	}
	return nil
}

func setStatus(obj client.Object, st any) {
	if st == nil {
		return
	}
	switch o := obj.(type) {
	case *configv1beta1.ClusterSummary:
		o.Status = st.(configv1beta1.ClusterSummaryStatus)
	case *configv1beta1.ClusterProfile:
		o.Status = st.(configv1beta1.Status)
	case *configv1beta1.Profile:
		o.Status = st.(configv1beta1.Status)
	case *libsveltosv1beta1.ClusterSet:
		o.Status = st.(libsveltosv1beta1.Status)
	case *libsveltosv1beta1.Set:
		o.Status = st.(libsveltosv1beta1.Status)
	case *configv1beta1.ClusterPromotion:
		o.Status = st.(configv1beta1.ClusterPromotionStatus)
	}
}
