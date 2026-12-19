/*
Copyright 2022. projectsveltos.io. All rights reserved.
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
	"bytes"
	"container/list"
	"context"
	"crypto/sha256"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"text/template"

	"github.com/go-logr/logr"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/rest"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/cluster-api/controllers/external"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"

	configv1beta1 "github.com/projectsveltos/addon-controller/api/v1beta1"
	sveltosotel "github.com/projectsveltos/addon-controller/pkg/otel"
	libsveltosv1beta1 "github.com/projectsveltos/libsveltos/api/v1beta1"
	"github.com/projectsveltos/libsveltos/lib/clusterproxy"
	"github.com/projectsveltos/libsveltos/lib/funcmap"
	logs "github.com/projectsveltos/libsveltos/lib/logsettings"
	"go.opentelemetry.io/otel/attribute"
)

type currentClusterObjects struct {
	Cluster                map[string]interface{}
	KubeadmControlPlane    map[string]interface{}
	InfrastructureProvider map[string]interface{}
	MgmtResources          map[string]map[string]interface{}
}

func fetchInfrastructureProvider(ctx context.Context, cluster *clusterv1.Cluster,
) (*unstructured.Unstructured, error) {

	var provider *unstructured.Unstructured
	var err error

	if cluster.Spec.InfrastructureRef.APIGroup != "" && cluster.Spec.InfrastructureRef.Kind != "" {
		provider, err = external.GetObjectFromContractVersionedRef(ctx, getManagementClusterClient(),
			cluster.Spec.InfrastructureRef, cluster.Namespace)
	}

	return provider, err
}

func fetchKubeadmControlPlane(ctx context.Context, cluster *clusterv1.Cluster,
) (*unstructured.Unstructured, error) {

	var kubeadmControlPlane *unstructured.Unstructured
	var err error

	if cluster.Spec.ControlPlaneRef.APIGroup != "" && cluster.Spec.ControlPlaneRef.Kind != "" {
		kubeadmControlPlane, err = external.GetObjectFromContractVersionedRef(ctx, getManagementClusterClient(),
			cluster.Spec.ControlPlaneRef, cluster.Namespace)
	}

	return kubeadmControlPlane, err
}

func cloneClusterObjects(src *currentClusterObjects) *currentClusterObjects {
	if src == nil {
		return nil
	}
	dst := &currentClusterObjects{}
	if src.Cluster != nil {
		dst.Cluster = runtime.DeepCopyJSON(src.Cluster)
	}
	if src.KubeadmControlPlane != nil {
		dst.KubeadmControlPlane = runtime.DeepCopyJSON(src.KubeadmControlPlane)
	}
	if src.InfrastructureProvider != nil {
		dst.InfrastructureProvider = runtime.DeepCopyJSON(src.InfrastructureProvider)
	}
	return dst
}

// fetchClusterObjects fetches resources representing a cluster.
// All fetched objects are in the management cluster.
// Currently limited to Cluster and Infrastructure Provider
func fetchClusterObjects(ctx context.Context, config *rest.Config, c client.Client,
	clusterNamespace, clusterName string, clusterType libsveltosv1beta1.ClusterType,
	logger logr.Logger) (*currentClusterObjects, error) {

	cache := getInitPassCache(ctx)
	cacheKey := fmt.Sprintf("%s/%s/%s", clusterType, clusterNamespace, clusterName)
	if cache != nil {
		cache.mu.Lock()
		cached := cache.clusterObjects[cacheKey]
		cache.mu.Unlock()
		if cached != nil {
			return cloneClusterObjects(cached), nil
		}
	}

	logger.V(logs.LogDebug).Info(fmt.Sprintf("Fetch cluster %s: %s/%s",
		clusterType, clusterNamespace, clusterName))

	genericCluster, err := clusterproxy.GetCluster(ctx, c, clusterNamespace, clusterName, clusterType)
	if err != nil {
		logger.V(logs.LogInfo).Info(fmt.Sprintf("failed to fetch cluster %v", err))
		return nil, err
	}

	var cluster *clusterv1.Cluster
	var unstructuredCluster map[string]interface{}
	var provider *unstructured.Unstructured
	var kubeadmControlPlane *unstructured.Unstructured
	if clusterType == libsveltosv1beta1.ClusterTypeCapi {
		cluster = genericCluster.(*clusterv1.Cluster)
		hasInfra := cluster.Spec.InfrastructureRef.APIGroup != "" && cluster.Spec.InfrastructureRef.Kind != ""
		hasCP := cluster.Spec.ControlPlaneRef.APIGroup != "" && cluster.Spec.ControlPlaneRef.Kind != ""
		if hasInfra && hasCP {
			var wg sync.WaitGroup
			var infraErr, cpErr error
			wg.Add(2)
			go func() {
				defer wg.Done()
				provider, infraErr = fetchInfrastructureProvider(ctx, cluster)
			}()
			go func() {
				defer wg.Done()
				kubeadmControlPlane, cpErr = fetchKubeadmControlPlane(ctx, cluster)
			}()
			wg.Wait()
			if infraErr != nil {
				return nil, infraErr
			}
			if cpErr != nil {
				return nil, cpErr
			}
		} else {
			provider, err = fetchInfrastructureProvider(ctx, cluster)
			if err != nil {
				return nil, err
			}
			kubeadmControlPlane, err = fetchKubeadmControlPlane(ctx, cluster)
			if err != nil {
				return nil, err
			}
		}
		unstructuredCluster, err = runtime.DefaultUnstructuredConverter.ToUnstructured(genericCluster)
		if err != nil {
			return nil, err
		}
	} else {
		unstructuredCluster, err = runtime.DefaultUnstructuredConverter.ToUnstructured(genericCluster)
		if err != nil {
			return nil, err
		}
	}

	result := &currentClusterObjects{
		Cluster: unstructuredCluster,
	}
	if provider != nil {
		result.InfrastructureProvider = provider.UnstructuredContent()
	}
	if kubeadmControlPlane != nil {
		result.KubeadmControlPlane = kubeadmControlPlane.UnstructuredContent()
	}
	if cache != nil {
		stored := cloneClusterObjects(result)
		cache.mu.Lock()
		cache.clusterObjects[cacheKey] = stored
		cache.mu.Unlock()
	}
	return result, nil
}

// instantiateGenericField is a helper function to instantiate a single field, regardless of type.
func instantiateGenericField(ctx context.Context, config *rest.Config, c client.Client,
	field interface{}, clusterSummary *configv1beta1.ClusterSummary, objects *currentClusterObjects,
	mgmtResources map[string]*unstructured.Unstructured, logger logr.Logger) (interface{}, error) {

	// Marshal the field's value to a YAML string.
	// We use the cluster-api/util/yaml.Marshal function.
	yamlBytes, err := yaml.Marshal(field)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal field: %w", err)
	}

	// Instantiate the YAML string with the template engine.
	instantiatedString, err := instantiateTemplateValues(ctx, config, c,
		clusterSummary, "chart-name", string(yamlBytes), objects, mgmtResources, logger)
	if err != nil {
		return nil, fmt.Errorf("failed to instantiate field: %w", err)
	}

	// Unmarshal the instantiated string back into a new variable of the same type as the original field.
	result := reflect.New(reflect.TypeOf(field)).Interface()
	err = yaml.Unmarshal([]byte(instantiatedString), result)
	if err != nil {
		return nil, fmt.Errorf("failed to unmarshal instantiated field: %w", err)
	}

	return result, nil
}

const (
	maxCachedTemplates   = 1024
	maxCacheableTemplate = 256 * 1024
)

type tmplLRUEntry struct {
	key  tmplCacheKey
	tmpl *template.Template
}

var (
	baseFuncMapOnce   sync.Once
	baseTextFuncMap   template.FuncMap
	baseHTMLFuncMap   template.FuncMap
	tmplCacheMu       sync.Mutex
	compiledTmplCache = make(map[tmplCacheKey]*list.Element)
	compiledTmplLRU   = list.New()
)

type tmplCacheKey struct {
	textMode bool
	bodyHash [32]byte
}

func getBaseFuncMap(textMode bool) template.FuncMap {
	baseFuncMapOnce.Do(func() {
		baseTextFuncMap = funcmap.SveltosSandboxedFuncMap(true)
		baseHTMLFuncMap = funcmap.SveltosSandboxedFuncMap(false)
	})
	if textMode {
		return baseTextFuncMap
	}
	return baseHTMLFuncMap
}

func usesMgmtResourceFunc(body string) bool {
	return strings.Contains(body, "getResource") ||
		strings.Contains(body, "copy") ||
		strings.Contains(body, "getField") ||
		strings.Contains(body, "removeField") ||
		strings.Contains(body, "setField") ||
		strings.Contains(body, "chainRemoveField") ||
		strings.Contains(body, "chainSetField")
}

// staticStubFuncs provides placeholder signatures for the 7 MgmtResources functions so
// parsed ASTs can be cached once and cloned/rebound cheaply per invocation when needed.
var staticStubFuncs = template.FuncMap{
	"getResource":      func(string) map[string]interface{} { return nil },
	"copy":             func(string) string { return "" },
	"getField":         func(string, string) interface{} { return "" },
	"removeField":      func(string, string) string { return "" },
	"setField":         func(string, string, any) string { return "" },
	"chainRemoveField": func(map[string]interface{}, string) map[string]interface{} { return nil },
	"chainSetField":    func(map[string]interface{}, string, any) map[string]interface{} { return nil },
}

func getCompiledTemplate(_ string, textMode bool, body string) (*template.Template, error) {
	// Always parse with a constant template name so the first caller's cluster namespace/name
	// is never baked into cached parse metadata and surfaced in another tenant's errors.
	const canonicalName = "sveltos-template"
	if len(body) > maxCacheableTemplate {
		return template.New(canonicalName).
			Option("missingkey=error").
			Funcs(getBaseFuncMap(textMode)).
			Funcs(staticStubFuncs).
			Parse(body)
	}

	key := tmplCacheKey{textMode: textMode, bodyHash: sha256.Sum256([]byte(body))}
	tmplCacheMu.Lock()
	if elem, ok := compiledTmplCache[key]; ok {
		compiledTmplLRU.MoveToFront(elem)
		t := elem.Value.(*tmplLRUEntry).tmpl
		tmplCacheMu.Unlock()
		return t, nil
	}
	tmplCacheMu.Unlock()

	base := getBaseFuncMap(textMode)
	t, err := template.New(canonicalName).
		Option("missingkey=error").
		Funcs(base).
		Funcs(staticStubFuncs).
		Parse(body)
	if err != nil {
		return nil, err
	}

	tmplCacheMu.Lock()
	if elem, ok := compiledTmplCache[key]; ok {
		compiledTmplLRU.MoveToFront(elem)
		t = elem.Value.(*tmplLRUEntry).tmpl
		tmplCacheMu.Unlock()
		return t, nil
	}
	for compiledTmplLRU.Len() >= maxCachedTemplates {
		oldest := compiledTmplLRU.Back()
		if oldest == nil {
			break
		}
		compiledTmplLRU.Remove(oldest)
		delete(compiledTmplCache, oldest.Value.(*tmplLRUEntry).key)
	}
	elem := compiledTmplLRU.PushFront(&tmplLRUEntry{key: key, tmpl: t})
	compiledTmplCache[key] = elem
	tmplCacheMu.Unlock()
	return t, nil
}

// instantiateStructFields walks exported settable fields directly and only runs the
// template engine on strings that actually contain "{{", avoiding YAML marshal/unmarshal
// and sprig FuncMap construction for static or empty fields.
func instantiateStructFields(ctx context.Context, config *rest.Config, c client.Client, s interface{},
	clusterSummary *configv1beta1.ClusterSummary, objects *currentClusterObjects,
	mgmtResources map[string]*unstructured.Unstructured, logger logr.Logger) (retErr error) {
	ctx, span := sveltosotel.StartSpan(ctx, "template.instantiate_struct")
	defer func() { sveltosotel.EndSpan(span, retErr) }()

	value := reflect.ValueOf(s)
	if value.Kind() == reflect.Pointer {
		if value.IsNil() {
			return nil
		}
		value = value.Elem()
	}

	if value.Kind() != reflect.Struct {
		return nil
	}

	return instantiateReflectValue(ctx, config, c, value, clusterSummary, objects, mgmtResources, logger)
}

func instantiateReflectValue(ctx context.Context, config *rest.Config, c client.Client, v reflect.Value,
	clusterSummary *configv1beta1.ClusterSummary, objects *currentClusterObjects,
	mgmtResources map[string]*unstructured.Unstructured, logger logr.Logger) error {

	if !v.IsValid() {
		return nil
	}

	switch v.Kind() {
	case reflect.String:
		s := v.String()
		if s == "" || !strings.Contains(s, "{{") {
			return nil
		}
		instantiated, err := instantiateTemplateValues(ctx, config, c,
			clusterSummary, "chart-name", s, objects, mgmtResources, logger)
		if err != nil {
			return err
		}
		if v.CanSet() {
			v.SetString(instantiated)
		}
		return nil

	case reflect.Pointer:
		if v.IsNil() {
			return nil
		}
		return instantiateReflectValue(ctx, config, c, v.Elem(), clusterSummary, objects, mgmtResources, logger)

	case reflect.Struct:
		for i := 0; i < v.NumField(); i++ {
			field := v.Field(i)
			if !field.CanSet() {
				continue
			}
			if err := instantiateReflectValue(ctx, config, c, field, clusterSummary, objects, mgmtResources, logger); err != nil {
				return fmt.Errorf("failed to instantiate field '%s': %w", v.Type().Field(i).Name, err)
			}
		}
		return nil

	case reflect.Slice, reflect.Array:
		if v.Len() == 0 {
			return nil
		}
		for i := 0; i < v.Len(); i++ {
			if err := instantiateReflectValue(ctx, config, c, v.Index(i), clusterSummary, objects, mgmtResources, logger); err != nil {
				return err
			}
		}
		return nil

	case reflect.Map:
		if v.Len() == 0 {
			return nil
		}
		iter := v.MapRange()
		type kvUpdate struct {
			oldKey, newKey, newVal reflect.Value
			changed                bool
		}
		var updates []kvUpdate
		for iter.Next() {
			k := iter.Key()
			val := iter.Value()
			newK := k
			changed := false
			if k.Kind() == reflect.String && strings.Contains(k.String(), "{{") {
				instK, err := instantiateTemplateValues(ctx, config, c, clusterSummary, "chart-name", k.String(), objects, mgmtResources, logger)
				if err != nil {
					return err
				}
				newK = reflect.ValueOf(instK).Convert(k.Type())
				changed = true
			}
			newV := val
			if val.Kind() == reflect.String && strings.Contains(val.String(), "{{") {
				instV, err := instantiateTemplateValues(ctx, config, c, clusterSummary, "chart-name", val.String(), objects, mgmtResources, logger)
				if err != nil {
					return err
				}
				newV = reflect.ValueOf(instV).Convert(val.Type())
				changed = true
			} else if val.Kind() == reflect.Struct || val.Kind() == reflect.Pointer || val.Kind() == reflect.Slice || val.Kind() == reflect.Map {
				cp := reflect.New(val.Type()).Elem()
				cp.Set(val)
				if err := instantiateReflectValue(ctx, config, c, cp, clusterSummary, objects, mgmtResources, logger); err != nil {
					return err
				}
				newV = cp
				changed = true
			}
			if changed {
				updates = append(updates, kvUpdate{oldKey: k, newKey: newK, newVal: newV, changed: true})
			}
		}
		for _, u := range updates {
			if u.oldKey.String() != u.newKey.String() {
				v.SetMapIndex(u.oldKey, reflect.Value{})
			}
			v.SetMapIndex(u.newKey, u.newVal)
		}
		return nil

	case reflect.Interface:
		if v.IsNil() || !v.CanSet() {
			return nil
		}
		instantiatedValue, err := instantiateGenericField(ctx, config, c, v.Interface(), clusterSummary,
			objects, mgmtResources, logger)
		if err != nil {
			return err
		}
		v.Set(reflect.ValueOf(instantiatedValue).Elem())
		return nil

	default:
		// Primitive non-string types (bool, int*, uint*, float*) cannot contain templates.
		return nil
	}
}

func instantiateTemplateValues(ctx context.Context, config *rest.Config, c client.Client, //nolint: funlen // adding few closures
	clusterSummary *configv1beta1.ClusterSummary, requestorName, values string, objects *currentClusterObjects,
	mgmtResources map[string]*unstructured.Unstructured, logger logr.Logger) (res string, retErr error) {

	// Fast path: static content with no template delimiters requires zero template work.
	if !strings.Contains(values, "{{") {
		return values, nil
	}

	_, span := sveltosotel.StartSpan(ctx, "template.render",
		attribute.Int("template.len", len(values)))
	defer func() { sveltosotel.EndSpan(span, retErr) }()

	if mgmtResources != nil {
		objects.MgmtResources = make(map[string]map[string]interface{}, len(mgmtResources))
		for k := range mgmtResources {
			if logger.V(logs.LogDebug).Enabled() {
				logger.V(logs.LogDebug).Info(fmt.Sprintf("using mgmt resource %s %s/%s with identifier %s",
					mgmtResources[k].GetKind(), mgmtResources[k].GetNamespace(), mgmtResources[k].GetName(), k))
			}
			objects.MgmtResources[k] = mgmtResources[k].UnstructuredContent()
		}
	}

	textMode := funcmap.HasTextTemplateAnnotation(clusterSummary.Annotations)
	templateName := getTemplateName(clusterSummary.Spec.ClusterNamespace, clusterSummary.Spec.ClusterName, requestorName)
	cachedTmpl, err := getCompiledTemplate(templateName, textMode, values)
	if err != nil {
		return "", err
	}

	execTmpl := cachedTmpl
	if usesMgmtResourceFunc(values) {
		cloned, cloneErr := cachedTmpl.Clone()
		if cloneErr != nil {
			return "", cloneErr
		}
		localFuncs := template.FuncMap{
			"getResource": func(id string) map[string]interface{} {
				u, ok := objects.MgmtResources[id]
				if !ok {
					logger.V(logs.LogInfo).Info(fmt.Sprintf("resource %s does not exist", id))
					return nil
				}
				uObject := resetFields(u)
				return uObject.Object
			},
			"copy": func(id string) string {
				u, ok := objects.MgmtResources[id]
				if !ok {
					logger.V(logs.LogInfo).Info(fmt.Sprintf("resource %s does not exist", id))
					return ""
				}
				uObject := resetFields(u)
				data, err := yaml.Marshal(uObject.UnstructuredContent())
				if err != nil {
					logger.V(logs.LogInfo).Info(fmt.Sprintf("failed with err %v", err))
					return ""
				}
				return strings.TrimSuffix(string(data), "\n")
			},
			"getField": func(id string, fields string) interface{} {
				u, ok := objects.MgmtResources[id]
				if !ok {
					logger.V(logs.LogInfo).Info(fmt.Sprintf("resource %s does not exist", id))
					return ""
				}
				v, isPresent, err := unstructured.NestedFieldCopy(u, strings.Split(fields, ".")...)
				if err != nil {
					logger.V(logs.LogInfo).Info(fmt.Sprintf("failed with err %v", err))
					return ""
				}
				if !isPresent {
					logger.V(logs.LogInfo).Info(fmt.Sprintf("field %s does not exist", fields))
					return ""
				}
				return v
			},
			"removeField": func(id, fields string) string {
				u, ok := objects.MgmtResources[id]
				if !ok {
					logger.V(logs.LogInfo).Info(fmt.Sprintf("resource %s does not exist", id))
					return ""
				}
				unstructured.RemoveNestedField(u, strings.Split(fields, ".")...)
				uObject := resetFields(u)
				data, err := yaml.Marshal(uObject.UnstructuredContent())
				if err != nil {
					logger.V(logs.LogInfo).Info(fmt.Sprintf("failed with err %v", err))
					return ""
				}
				return strings.TrimSuffix(string(data), "\n")
			},
			"setField": func(id, fields string, value any) string {
				u, ok := objects.MgmtResources[id]
				if !ok {
					logger.V(logs.LogInfo).Info(fmt.Sprintf("resource %s does not exist", id))
					return ""
				}
				err := unstructured.SetNestedField(u, value, strings.Split(fields, ".")...)
				if err != nil {
					logger.V(logs.LogInfo).Info(fmt.Sprintf("failed with err %v", err))
					return ""
				}
				uObject := resetFields(u)
				data, err := yaml.Marshal(uObject.UnstructuredContent())
				if err != nil {
					logger.V(logs.LogInfo).Info(fmt.Sprintf("failed with err %v", err))
					return ""
				}
				return strings.TrimSuffix(string(data), "\n")
			},
			"chainRemoveField": func(u map[string]interface{}, fields string) map[string]interface{} {
				unstructured.RemoveNestedField(u, strings.Split(fields, ".")...)
				return u
			},
			"chainSetField": func(u map[string]interface{}, fields string, value any) map[string]interface{} {
				err := unstructured.SetNestedField(u, value, strings.Split(fields, ".")...)
				if err != nil {
					logger.V(logs.LogInfo).Info(fmt.Sprintf("failed with err %v", err))
					return nil
				}
				return u
			},
		}
		execTmpl = cloned.Funcs(localFuncs)
	}

	var buffer bytes.Buffer
	buffer.Grow(len(values))

	if err := execTmpl.Execute(&buffer, objects); err != nil {
		return "", fmt.Errorf("error executing template %s: %w", templateName, err)
	}
	instantiatedValues := buffer.String()

	if logger.V(logs.LogDebug).Enabled() {
		logger.V(logs.LogDebug).Info(fmt.Sprintf("Values %q", instantiatedValues))
	}
	return instantiatedValues, nil
}

func getTemplateName(clusterNamespace, clusterName, requestorName string) string {
	return fmt.Sprintf("%s-%s-%s", clusterNamespace, clusterName, requestorName)
}

func resetFields(u map[string]interface{}) unstructured.Unstructured {
	var uObject unstructured.Unstructured
	uObject.SetUnstructuredContent(u)
	uObject.SetManagedFields(nil)
	uObject.SetResourceVersion("")
	uObject.SetUID("")

	return uObject
}
