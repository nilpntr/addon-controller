/*
Copyright 2024. projectsveltos.io. All rights reserved.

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
	"context"
	"fmt"
	"strings"
	"sync"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	configv1beta1 "github.com/projectsveltos/addon-controller/api/v1beta1"
	"github.com/projectsveltos/addon-controller/pkg/k8scache"
	sveltosotel "github.com/projectsveltos/addon-controller/pkg/otel"
	libsveltosv1beta1 "github.com/projectsveltos/libsveltos/api/v1beta1"
	libsveltostemplate "github.com/projectsveltos/libsveltos/lib/template"
	"go.opentelemetry.io/otel/attribute"
)

// The TemplateResource namespace can be specified or it will inherit the cluster namespace
func getTemplateResourceNamespace(ctx context.Context, clusterSummary *configv1beta1.ClusterSummary,
	ref *configv1beta1.TemplateResourceRef) (string, error) {

	if ref.Resource.Namespace == "" {
		return clusterSummary.Spec.ClusterNamespace, nil
	}
	if !strings.Contains(ref.Resource.Namespace, "{{") {
		return ref.Resource.Namespace, nil
	}
	return libsveltostemplate.GetReferenceResourceNamespace(ctx, getManagementClusterClient(),
		clusterSummary.Spec.ClusterNamespace, clusterSummary.Spec.ClusterName, ref.Resource.Namespace,
		clusterSummary.Spec.ClusterType)
}

// Resources referenced in the management cluster can have their name expressed in function
// of cluster field
func getTemplateResourceName(ctx context.Context, clusterSummary *configv1beta1.ClusterSummary,
	ref *configv1beta1.TemplateResourceRef) (string, error) {

	if !strings.Contains(ref.Resource.Name, "{{") {
		return ref.Resource.Name, nil
	}
	return libsveltostemplate.GetReferenceResourceName(ctx, getManagementClusterClient(),
		clusterSummary.Spec.ClusterNamespace, clusterSummary.Spec.ClusterName, ref.Resource.Name,
		clusterSummary.Spec.ClusterType)
}

// collectTemplateResourceRefs collects clusterSummary.Spec.ClusterProfileSpec.TemplateResourceRefs
// from management cluster
func collectTemplateResourceRefs(ctx context.Context, clusterSummary *configv1beta1.ClusterSummary,
) (res map[string]*unstructured.Unstructured, retErr error) {
	ctx, span := sveltosotel.StartSpan(ctx, "template.collect_refs",
		attribute.Int("sveltos.ref_count", len(clusterSummary.Spec.ClusterProfileSpec.TemplateResourceRefs)))
	defer func() { sveltosotel.EndSpan(span, retErr) }()

	cache := getInitPassCache(ctx)
	if cache == nil {
		return fetchTemplateResourceRefs(ctx, clusterSummary)
	}

	// Callers are free to modify the resources they get (instantiating a template does, for instance:
	// it clears managedFields, resourceVersion and uid in place), so the cache keeps its own copy
	// and always hands out copies.
	cacheKey := templateResourcesCacheKey(clusterSummary)
	cache.mu.Lock()
	if cached, ok := cache.templateResources[cacheKey]; ok {
		copied := deepCopyTemplateResources(cached)
		cache.mu.Unlock()
		return copied, nil
	}
	cache.mu.Unlock()

	result, err := fetchTemplateResourceRefs(ctx, clusterSummary)
	if err != nil {
		return nil, err
	}

	copied := deepCopyTemplateResources(result)
	cache.mu.Lock()
	cache.templateResources[cacheKey] = copied
	cache.mu.Unlock()
	return result, nil
}

func deepCopyTemplateResources(resources map[string]*unstructured.Unstructured,
) map[string]*unstructured.Unstructured {

	if resources == nil {
		return nil
	}

	result := make(map[string]*unstructured.Unstructured, len(resources))
	for identifier, resource := range resources {
		result[identifier] = resource.DeepCopy()
	}
	return result
}

func fetchTemplateResourceRefs(ctx context.Context, clusterSummary *configv1beta1.ClusterSummary,
) (map[string]*unstructured.Unstructured, error) {

	if clusterSummary.Spec.ClusterProfileSpec.TemplateResourceRefs == nil {
		return nil, nil
	}

	refs := clusterSummary.Spec.ClusterProfileSpec.TemplateResourceRefs
	if len(refs) == 0 {
		return map[string]*unstructured.Unstructured{}, nil
	}

	restConfig := getReferenceConfig(clusterSummary)

	fetchOne := func(ref configv1beta1.TemplateResourceRef) (*unstructured.Unstructured, bool, error) {
		var err error
		ref.Resource.Namespace, err = getTemplateResourceNamespace(ctx, clusterSummary, &ref)
		if err != nil {
			return nil, false, err
		}
		ref.Resource.Name, err = getTemplateResourceName(ctx, clusterSummary, &ref)
		if err != nil {
			return nil, false, err
		}

		u, err := fetchCachedTemplateResource(ctx, restConfig, ref.Resource.GroupVersionKind(),
			ref.Resource.Namespace, ref.Resource.Name)
		if err != nil {
			if apierrors.IsNotFound(err) && ref.Optional {
				return nil, false, nil
			}
			if apierrors.IsNotFound(err) {
				// Wrap with a descriptive message so callers can surface a clear failure.
				// Use %w so apierrors.IsNotFound still returns true for existing callers.
				return nil, false, fmt.Errorf("referenced resource: %s %s/%s does not exist: %w",
					ref.Resource.Kind, ref.Resource.Namespace, ref.Resource.Name, err)
			}
			return nil, false, err
		}

		if len(ref.WatchFields) > 0 {
			u = extractWatchedFields(u, ref.WatchFields)
		} else if ref.IgnoreStatusChanges {
			unstructured.RemoveNestedField(u.Object, "status")
			// Status update changes resourceVersion and managedFields. Since the goal
			// is to ignore status changes, implicitly remove those fields
			unstructured.RemoveNestedField(u.Object, "metadata", "resourceVersion")
			unstructured.RemoveNestedField(u.Object, "metadata", "managedFields")
		}
		return u, true, nil
	}

	result := make(map[string]*unstructured.Unstructured, len(refs))
	if len(refs) == 1 {
		u, ok, err := fetchOne(refs[0])
		if err != nil {
			return nil, err
		}
		if ok {
			result[refs[0].Identifier] = u
		}
		return result, nil
	}

	type fetchRes struct {
		obj *unstructured.Unstructured
		ok  bool
		err error
	}
	const maxParallelRefs = 16
	out := make([]fetchRes, len(refs))
	sem := make(chan struct{}, min(maxParallelRefs, len(refs)))
	var wg sync.WaitGroup
	for i := range refs {
		wg.Add(1)
		sem <- struct{}{}
		go func(idx int, ref configv1beta1.TemplateResourceRef) {
			defer wg.Done()
			defer func() { <-sem }()
			u, ok, err := fetchOne(ref)
			out[idx] = fetchRes{obj: u, ok: ok, err: err}
		}(i, refs[i])
	}
	wg.Wait()

	for i := range out {
		if out[i].err != nil {
			return nil, out[i].err
		}
		if out[i].ok {
			result[refs[i].Identifier] = out[i].obj
		}
	}

	return result, nil
}

// extractWatchedFields returns a new Unstructured that contains only the field
// paths listed in watchFields. Paths are dot-separated (e.g. "status.readyReplicas").
// Missing or unreadable paths are silently skipped.
func extractWatchedFields(u *unstructured.Unstructured, watchFields []string) *unstructured.Unstructured {
	extracted := map[string]interface{}{}
	for _, path := range watchFields {
		parts := strings.Split(path, ".")
		val, found, err := unstructured.NestedFieldNoCopy(u.Object, parts...)
		if err != nil || !found {
			continue
		}
		_ = unstructured.SetNestedField(extracted, val, parts...)
	}
	return &unstructured.Unstructured{Object: extracted}
}

var (
	configMapGVK      = schema.GroupVersionKind{Group: "", Version: "v1", Kind: "ConfigMap"}
	secretGVK         = schema.GroupVersionKind{Group: "", Version: "v1", Kind: "Secret"}
	sveltosClusterGVK = libsveltosv1beta1.GroupVersion.WithKind(libsveltosv1beta1.SveltosClusterKind)
)

// fetchCachedTemplateResource serves management-cluster ConfigMap, Secret, and SveltosCluster
// templateResourceRefs directly from the controller-runtime informer cache when no tenant
// impersonation is configured and restConfig targets the management cluster, avoiding direct
// apiserver GET RPCs on every reconciliation. For Secret NotFound, falls back once to the
// dynamic client because the Secret informer excludes helm.sh/release.v1 Secrets.
func fetchCachedTemplateResource(ctx context.Context, restConfig *rest.Config,
	gvk schema.GroupVersionKind, namespace, name string) (*unstructured.Unstructured, error) {

	mgmtCfg := getManagementClusterConfig()
	noImpersonation := restConfig != nil &&
		restConfig.Impersonate.UserName == "" &&
		restConfig.Impersonate.UID == "" &&
		len(restConfig.Impersonate.Groups) == 0 &&
		len(restConfig.Impersonate.Extra) == 0 &&
		(mgmtCfg == nil || restConfig.Host == mgmtCfg.Host)

	if noImpersonation {
		if mgmtClient := getManagementClusterClient(); mgmtClient != nil {
			var typed client.Object
			switch gvk {
			case configMapGVK:
				typed = &corev1.ConfigMap{}
			case secretGVK:
				typed = &corev1.Secret{}
			case sveltosClusterGVK:
				typed = &libsveltosv1beta1.SveltosCluster{}
			}
			if typed != nil {
				if err := mgmtClient.Get(ctx, types.NamespacedName{Namespace: namespace, Name: name}, typed); err != nil {
					// Helm release secrets (type=helm.sh/release.v1) are excluded from the
					// informer cache; fall back to the dynamic client on Secret NotFound.
					if gvk != secretGVK || !apierrors.IsNotFound(err) {
						return nil, err
					}
				} else {
					typed.GetObjectKind().SetGroupVersionKind(gvk)
					raw, err := runtime.DefaultUnstructuredConverter.ToUnstructured(typed)
					if err == nil {
						return &unstructured.Unstructured{Object: raw}, nil
					}
				}
			}
		}
	}

	dr, err := k8scache.GetDynamicResourceInterface(restConfig, gvk, namespace)
	if err != nil {
		return nil, err
	}
	return dr.Get(ctx, name, metav1.GetOptions{})
}
