/*
Copyright 2022-23. projectsveltos.io. All rights reserved.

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
	"strconv"
	"strings"
	"time"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"github.com/gdexlab/go-render/render"
	"github.com/go-logr/logr"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/restmapper"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/yaml"

	configv1beta1 "github.com/projectsveltos/addon-controller/api/v1beta1"
	"github.com/projectsveltos/addon-controller/pkg/k8scache"
	libsveltosv1beta1 "github.com/projectsveltos/libsveltos/api/v1beta1"
	"github.com/projectsveltos/libsveltos/lib/clustercache"
	"github.com/projectsveltos/libsveltos/lib/clusterproxy"
	logs "github.com/projectsveltos/libsveltos/lib/logsettings"
	libsveltosset "github.com/projectsveltos/libsveltos/lib/set"
	"github.com/projectsveltos/libsveltos/lib/sveltos_upgrade"
	libsveltostemplate "github.com/projectsveltos/libsveltos/lib/template"
)

//+kubebuilder:rbac:groups=extension.projectsveltos.io,resources=yttsources,verbs=get;list;watch
//+kubebuilder:rbac:groups=extension.projectsveltos.io,resources=jsonnetsources,verbs=get;list;watch
//+kubebuilder:rbac:groups=lib.projectsveltos.io,resources=debuggingconfigurations,verbs=get;list;watch
//+kubebuilder:rbac:groups=apiextensions.k8s.io,resources=customresourcedefinitions,verbs=get;list;watch
//+kubebuilder:rbac:groups=*,resources=*,verbs=get;list;watch;impersonate

const (
	nameSeparator = "--"
	clusterKind   = "Cluster"

	applyPatchFieldManager              = "application/apply-patch"
	resourceSummaryCRDName              = "resourcesummaries.lib.projectsveltos.io"
	driftDetectionManagerDeploymentName = "drift-detection-manager"
	coreAPIVersion                      = "v1"
	controllerNameClusterSummary        = "clustersummary"
	appsGroupName                       = "apps"
	stringTrue                          = "true"
	stringFalse                         = "false"
	annotationValueOk                   = "ok"
)

func InitScheme() (*runtime.Scheme, error) {
	s := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		return nil, err
	}
	if err := clusterv1.AddToScheme(s); err != nil {
		return nil, err
	}
	if err := configv1beta1.AddToScheme(s); err != nil {
		return nil, err
	}
	if err := libsveltosv1beta1.AddToScheme(s); err != nil {
		return nil, err
	}
	if err := apiextensionsv1.AddToScheme(s); err != nil {
		return nil, err
	}
	if err := sourcev1.AddToScheme(s); err != nil {
		return nil, err
	}

	return s, nil
}

// getClusterConfiguration returns the ClusterConfiguration instance for a specific CAPI Cluster.
// Callers must treat the returned object as read-only and DeepCopy before mutating it.
func getClusterConfiguration(ctx context.Context, c client.Client,
	clusterNamespace, clusterConfigurationName string) (*configv1beta1.ClusterConfiguration, error) {

	clusterConfiguration := &configv1beta1.ClusterConfiguration{}
	if err := c.Get(ctx,
		types.NamespacedName{
			Namespace: clusterNamespace,
			Name:      clusterConfigurationName,
		},
		clusterConfiguration, client.UnsafeDisableDeepCopy); err != nil {
		return nil, err
	}

	return clusterConfiguration, nil
}

func getEntryKey(resourceKind, resourceNamespace, resourceName string) string {
	if resourceNamespace != "" {
		return fmt.Sprintf("%s-%s-%s", resourceKind, resourceNamespace, resourceName)
	}
	return fmt.Sprintf("%s-%s", resourceKind, resourceName)
}

func getClusterConfigurationName(clusterName string, clusterType libsveltosv1beta1.ClusterType) string {
	// TODO: shorten this value
	return strings.ToLower(string(clusterType)) + nameSeparator + clusterName
}

// getKeyFromObject returns the Key that can be used in the internal reconciler maps.
func getKeyFromObject(scheme *runtime.Scheme, obj client.Object) *corev1.ObjectReference {
	addTypeInformationToObject(scheme, obj)

	apiVersion, kind := obj.GetObjectKind().GroupVersionKind().ToAPIVersionAndKind()

	return &corev1.ObjectReference{
		Namespace:  obj.GetNamespace(),
		Name:       obj.GetName(),
		Kind:       kind,
		APIVersion: apiVersion,
	}
}

func addTypeInformationToObject(scheme *runtime.Scheme, obj client.Object) {
	gvks, _, err := scheme.ObjectKinds(obj)
	if err != nil {
		panic(1)
	}

	for _, gvk := range gvks {
		if gvk.Kind == "" {
			continue
		}
		if gvk.Version == "" || gvk.Version == runtime.APIVersionInternal {
			continue
		}
		obj.GetObjectKind().SetGroupVersionKind(gvk)
		break
	}
}

// isCluterSummaryProvisioned returns true if ClusterSummary is currently fully deployed.
func isCluterSummaryProvisioned(clusterSumary *configv1beta1.ClusterSummary) bool {
	hasHelmCharts := false
	hasRawYAMLs := false
	hasKustomize := false

	if len(clusterSumary.Spec.ClusterProfileSpec.HelmCharts) != 0 {
		hasHelmCharts = true
	}

	if len(clusterSumary.Spec.ClusterProfileSpec.PolicyRefs) != 0 {
		hasRawYAMLs = true
	}

	if len(clusterSumary.Spec.ClusterProfileSpec.KustomizationRefs) != 0 {
		hasKustomize = true
	}

	deployedHelmCharts := false
	deployedRawYAMLs := false
	deployedKustomize := false

	for i := range clusterSumary.Status.FeatureSummaries {
		fs := &clusterSumary.Status.FeatureSummaries[i]
		if fs.Status != libsveltosv1beta1.FeatureStatusProvisioned {
			return false
		}
		switch fs.FeatureID {
		case libsveltosv1beta1.FeatureHelm:
			deployedHelmCharts = true
		case libsveltosv1beta1.FeatureResources:
			deployedRawYAMLs = true
		case libsveltosv1beta1.FeatureKustomize:
			deployedKustomize = true
		}
	}

	if hasHelmCharts {
		if !deployedHelmCharts {
			return false
		}
	}

	if hasRawYAMLs {
		if !deployedRawYAMLs {
			return false
		}
	}

	if hasKustomize {
		if !deployedKustomize {
			return false
		}
	}

	return true
}

func isNamespaced(ctx context.Context, r *unstructured.Unstructured, clusterNamespace, clusterName string,
	clusterType libsveltosv1beta1.ClusterType, deployingToMgmtCluster bool, logger logr.Logger,
) (bool, error) {
	return isNamespacedWithEntry(ctx, r, clusterNamespace, clusterName, clusterType, deployingToMgmtCluster, nil, logger)
}

func isNamespacedWithEntry(ctx context.Context, r *unstructured.Unstructured, clusterNamespace, clusterName string,
	clusterType libsveltosv1beta1.ClusterType, deployingToMgmtCluster bool, cacheEntry *k8scache.Entry, logger logr.Logger,
) (bool, error) {

	gvk := r.GroupVersionKind()
	var mapper *restmapper.DeferredDiscoveryRESTMapper
	var err error
	useCacheEntry := !deployingToMgmtCluster && cacheEntry != nil
	if deployingToMgmtCluster {
		mapper = getManagementClusterMapper()
	} else if useCacheEntry {
		mapper = cacheEntry.Mapper
	} else {
		cacheMgr := clustercache.GetManager()
		mapper, err = cacheMgr.GetMapper(ctx, getKubeconfigSecretClient(), clusterNamespace,
			clusterName, clusterType, logger)
		if err != nil {
			return false, err
		}
	}

	// 1. Initial Attempt
	var mapping *meta.RESTMapping
	if useCacheEntry {
		mapping, err = cacheEntry.RESTMapping(gvk, false)
	} else {
		mapping, err = mapper.RESTMapping(gvk.GroupKind(), gvk.Version)
	}
	if err == nil && mapping != nil {
		return mapping.Scope.Name() == meta.RESTScopeNameNamespace, nil
	}

	// Only retry if the GVK is actually missing.
	// If it's a timeout or RBAC error, don't bother retrying discovery.
	if !meta.IsNoMatchError(err) {
		return false, err
	}

	// 2. RETRY LOOP: Give it 3 attempts with increasing wait times
	for i := range 3 {
		// Log that we are attempting a refresh
		logger.V(logs.LogInfo).Info(fmt.Sprintf("GVK %s not found, refreshing discovery (attempt %d)", gvk.String(), i+1))

		// IMPORTANT: Invalidate the Discovery Client FIRST, then Reset the Mapper
		if deployingToMgmtCluster {
			invalidateManagementClusterCachedDiscover()
			resetManagementClusterMapper()
		} else if useCacheEntry {
			cacheEntry.ForceResetDiscovery()
		} else {
			cacheMgr := clustercache.GetManager()
			cacheMgr.InvalidateDiscoveryClient(clusterNamespace, clusterName, clusterType)
			cacheMgr.ResetMapper(clusterNamespace, clusterName, clusterType)
		}

		// Try again after the reset
		if useCacheEntry {
			mapping, err = cacheEntry.RESTMapping(gvk, false)
		} else {
			mapping, err = mapper.RESTMapping(gvk.GroupKind(), gvk.Version)
		}
		if err == nil && mapping != nil {
			return mapping.Scope.Name() == meta.RESTScopeNameNamespace, nil
		}

		// If we still get a "NoMatch" error, wait briefly for API server aggregation (respecting ctx)
		if meta.IsNoMatchError(err) {
			delay := time.Duration(i+1) * 200 * time.Millisecond
			timer := time.NewTimer(delay)
			select {
			case <-ctx.Done():
				timer.Stop()
				return false, ctx.Err()
			case <-timer.C:
			}
			continue
		}

		// If we get a different error during retry, exit early
		break
	}

	logger.Error(err, fmt.Sprintf("GVK %s not found after local retries", gvk.String()))
	return false, fmt.Errorf("GVK %s not found on remote cluster: %w", gvk.String(), err)
}

// removeDuplicates removes duplicates entries in the references slice
func removeDuplicates(references []corev1.ObjectReference) []corev1.ObjectReference {
	set := libsveltosset.Set{}
	for i := range references {
		set.Insert(&references[i])
	}

	return set.Items()
}

func getConfigMapHash(configmap *corev1.ConfigMap) string {
	var config string
	if configmap.Annotations != nil {
		config += getDataSectionHash(configmap.Annotations)
	}

	config += getDataSectionHash(configmap.Data)
	config += getDataSectionHash(configmap.BinaryData)

	return config
}

func getSecretHash(secret *corev1.Secret) string {
	var config string
	if secret.Annotations != nil {
		config += getDataSectionHash(secret.Annotations)
	}

	config += getDataSectionHash(secret.Data)
	config += getDataSectionHash(secret.StringData)

	return config
}

// getDataSectionHash sorts map keys and produces the exact same canonical representation
// as render.AsCode(data[k]) concatenated in sorted key order (preserving backward-compatible
// configuration hashes across Sveltos upgrades) while avoiding reflection and O(N^2) string
// concatenation for the common map[string]string case.
func getDataSectionHash[T any](data map[string]T) string {
	if len(data) == 0 {
		return ""
	}
	sortedKey := getSortedKeys(data)

	// Fast path for map[string]string (ConfigMap.Data, Annotations, Labels, Secret.StringData):
	// render.AsCode(s) formats a string identically to strconv.Quote(s).
	if strMap, ok := any(data).(map[string]string); ok {
		totalLen := 0
		for i := range sortedKey {
			totalLen += len(strMap[sortedKey[i]]) + 4
		}
		buf := make([]byte, 0, totalLen)
		for i := range sortedKey {
			buf = strconv.AppendQuote(buf, strMap[sortedKey[i]])
		}
		return string(buf)
	}

	var b strings.Builder
	for i := range sortedKey {
		b.WriteString(render.AsCode(data[sortedKey[i]]))
	}
	return b.String()
}

// fastGetReferenceResourceNamespace resolves a referenced resource namespace,
// short-circuiting static strings without fetching the Cluster object or invoking
// html/template when no "{{" delimiter is present.
func fastGetReferenceResourceNamespace(ctx context.Context, c client.Client,
	clusterNamespace, clusterName, referencedResourceNamespace string,
	clusterType libsveltosv1beta1.ClusterType) (string, error) {

	if referencedResourceNamespace == "" {
		return clusterNamespace, nil
	}
	if !strings.Contains(referencedResourceNamespace, "{{") {
		return referencedResourceNamespace, nil
	}
	return libsveltostemplate.GetReferenceResourceNamespace(ctx, c,
		clusterNamespace, clusterName, referencedResourceNamespace, clusterType)
}

// fastGetReferenceResourceName resolves a referenced resource name, short-circuiting
// static strings without fetching the Cluster object or invoking html/template.
func fastGetReferenceResourceName(ctx context.Context, c client.Client,
	clusterNamespace, clusterName, referencedResourceName string,
	clusterType libsveltosv1beta1.ClusterType) (string, error) {

	if !strings.Contains(referencedResourceName, "{{") {
		return referencedResourceName, nil
	}
	return libsveltostemplate.GetReferenceResourceName(ctx, c,
		clusterNamespace, clusterName, referencedResourceName, clusterType)
}

// stringifyMap converts a map[string]string to a string representation
func stringifyMap(data map[string]string) (string, error) {
	jsonData, err := yaml.Marshal(data)
	if err != nil {
		return "", err
	}
	// Return the JSON string representation
	return string(jsonData), nil
}

// parseMapFromString converts a string representation back to map[string]string
func parseMapFromString(data string) (map[string]string, error) {
	// Create an empty map to store the parsed data
	result := map[string]string{}
	// Unmarshal the JSON string into the map
	err := yaml.Unmarshal([]byte(data), &result)
	if err != nil {
		return nil, err
	}
	// Return the parsed map
	return result, nil
}

// Function to remove duplicates from a slice
func unique[T comparable](input []T) []T {
	seen := make(map[T]bool)
	unique := []T{}

	for _, element := range input {
		if !seen[element] {
			unique = append(unique, element)
			seen[element] = true
		}
	}

	return unique
}

// Return FeatureSummaries for featureID
func getFeatureSummaryForFeatureID(clusterSummay *configv1beta1.ClusterSummary, fID libsveltosv1beta1.FeatureID,
) *configv1beta1.FeatureSummary {

	for i := range clusterSummay.Status.FeatureSummaries {
		if clusterSummay.Status.FeatureSummaries[i].FeatureID == fID {
			return &clusterSummay.Status.FeatureSummaries[i]
		}
	}

	return nil
}

// Return FeatureDeploymentInfo for featureID
func getFeatureDeploymentInfoForFeatureID(clusterSummay *configv1beta1.ClusterSummary,
	fID libsveltosv1beta1.FeatureID) *libsveltosv1beta1.FeatureDeploymentInfo {

	for i := range clusterSummay.Status.DeployedGVKs {
		if clusterSummay.Status.DeployedGVKs[i].FeatureID == fID {
			return &clusterSummay.Status.DeployedGVKs[i]
		}
	}

	return nil
}

// Identifies and removes drift detection deployments that are no longer associated with active clusters
// Identifies and removes resourceSummary instances from clusters that are no longer existing
func removeStaleDriftDetectionResources(ctx context.Context, logger logr.Logger) {
	listOptions := []client.ListOption{
		client.MatchingLabels{
			driftDetectionFeatureLabelKey: driftDetectionFeatureLabelValue,
		},
	}

	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			logger.V(logs.LogInfo).Info("stopping stale drift detection resource cleanup: context canceled")
			return
		case <-ticker.C:
			c := getManagementClusterClient()
			driftDetectionDeployments := &appsv1.DeploymentList{}
			err := c.List(ctx, driftDetectionDeployments, listOptions...)
			if err != nil {
				logger.V(logs.LogInfo).Info(fmt.Sprintf("failed to collect driftDetection deployment: %v", err))
				continue
			}

			for i := range driftDetectionDeployments.Items {
				depl := &driftDetectionDeployments.Items[i]

				if isDriftDetectionGroupDeployment(depl) {
					// A group serves several clusters: only the members that do not exist anymore
					// are removed, the Deployment goes away with the last one.
					removeStaleGroupMembers(ctx, c, getManagementClusterConfig(), depl, logger)
					continue
				}

				exist, clusterNs, clusterName, clusterType := deplAssociatedClusterExist(ctx, c, depl, logger)
				if !exist {
					// find resourceSummaries from this cluster and remove those.
					// Remove deployment only after this one succeed
					// Do not change the order. First delete ResourceSummary instances. Till ResourceSummary
					// instances are found, do not delete the drift-detection-manager deployment
					err = removeStaleResourceSummary(ctx, clusterNs, clusterName, clusterType, false, logger)
					if err != nil {
						continue
					}

					logger.V(logs.LogInfo).Info(fmt.Sprintf("deleting driftDetection deployment %s/%s",
						depl.Namespace, depl.Name))
					_ = c.Delete(ctx, depl)

					// Delete the deployment first, not the ConfigMap. drift-detection-manager itself writes
					// the ConfigMap and is still running at this point, so deleting it first risks a
					// recreate in the gap - and once the deployment's gone we have no way back to this
					// cluster to retry. This only narrows that window, doesn't close it (we don't know the
					// pod's write cadence, and waiting here for it to fully terminate would stall cleanup
					// for every other cluster). Best effort, same as the deployment delete above - still
					// better than the unconditional orphan today.
					if err := sveltos_upgrade.DeleteDriftDetectionVersion(ctx, c, getSveltosNamespace(), clusterNs, clusterName,
						clusterType, true, logger); err != nil {
						logger.V(logs.LogInfo).Info(fmt.Sprintf("failed to delete driftDetection version configMap: %v", err))
					}
				}
			}
		}
	}
}

// removeStaleResourceSummary deletes the cluster's ResourceSummaries. releaseFinalizer removes their
// drift-detection-manager finalizer first, for when no drift-detection-manager is left to do it.
func removeStaleResourceSummary(ctx context.Context, clusterNamespace, clusterName string,
	clusterType libsveltosv1beta1.ClusterType, releaseFinalizer bool, logger logr.Logger) error {

	c := getManagementClusterClient()

	rsListOptions := []client.ListOption{
		client.MatchingLabels{
			sveltos_upgrade.ClusterNameLabel: clusterName,
			sveltos_upgrade.ClusterTypeLabel: strings.ToLower(string(clusterType)),
		},
	}

	resourceSummaries := &libsveltosv1beta1.ResourceSummaryList{}
	err := c.List(ctx, resourceSummaries, rsListOptions...)
	if err != nil {
		logger.V(logs.LogInfo).Info(
			fmt.Sprintf("failed to collect resourceSummary instances: %v", err))
		return err
	}

	// rsListOptions only scopes by cluster name/type, not namespace - client-go label
	// selectors can't match on ClusterSummary namespace, so multiple clusters sharing the
	// same name across different namespaces (a normal setup) all come back in one List.
	// matchingCount tracks only the ones that are ours to wait on: known to belong to
	// clusterNamespace, or - conservatively - ones whose namespace we can't determine at
	// all. That keeps an unrelated cluster's still-finalizing ResourceSummary (a namespace
	// we can positively rule out) from blocking this one's cleanup, without letting an
	// unidentifiable ResourceSummary be ignored outright.
	matchingCount := 0
	for i := range resourceSummaries.Items {
		rs := &resourceSummaries.Items[i]

		ns, ok := getClusterSummaryNamespaceFromResourceSummary(rs, logger)
		if ok && ns != clusterNamespace {
			continue
		}
		matchingCount++

		if !ok {
			// Can't tell which cluster this belongs to, so don't risk deleting it - just
			// count it, so the caller waits rather than proceeding as if it weren't there.
			continue
		}

		if releaseFinalizer {
			if err := releaseResourceSummaryFinalizer(ctx, c, rs, logger); err != nil {
				return err
			}
		}

		// Releasing the finalizer of a ResourceSummary already being deleted removes it.
		err = client.IgnoreNotFound(c.Delete(ctx, rs))
		if err != nil {
			logger.V(logs.LogInfo).Info(
				fmt.Sprintf("failed to delete resourceSummary instance: %v", err))
			return err
		}
	}

	if matchingCount > 0 {
		// The drift-detection-manager adds a finalizer to ResourceSummary instances and removes
		// it only after a successful deletion. If ResourceSummary instances still exist, we return
		// an error to prevent the drift-detection-manager deployment from being deleted, ensuring
		// it has sufficient time to complete the cleanup. Otherwise, we risk leaving behind stale
		// ResourceSummaries or, worse, deleted instances stuck with a finalizer that have no manager
		// left to clean them up.
		return fmt.Errorf("resourceSummary instances still present")
	}

	return nil
}

// removeOwnResourceSummary deletes the ResourceSummary of the ClusterSummary from the management cluster, releasing
// its drift-detection-manager finalizer first. Only for a deleted cluster in agentless mode without grouping: the
// finalizer only lets drift-detection-manager drop the in-memory state it keeps for the ResourceSummary, and that
// drift-detection-manager is removed with the cluster. Each ClusterSummary has a single ResourceSummary, found by
// name, so many ClusterSummaries of the same cluster never write the same object.
func removeOwnResourceSummary(ctx context.Context, clusterSummary *configv1beta1.ClusterSummary,
	logger logr.Logger) error {

	c := getManagementClusterClient()

	rsName := getResourceSummaryNameInfo(clusterSummary.Spec.ClusterNamespace, clusterSummary.Name)
	resourceSummary := &libsveltosv1beta1.ResourceSummary{}
	err := c.Get(ctx, rsName, resourceSummary)
	if err != nil {
		return client.IgnoreNotFound(err)
	}

	if err := releaseResourceSummaryFinalizer(ctx, c, resourceSummary, logger); err != nil {
		return err
	}

	// Releasing the finalizer of a ResourceSummary already being deleted removes it.
	if !resourceSummary.DeletionTimestamp.IsZero() {
		return nil
	}

	err = client.IgnoreNotFound(c.Delete(ctx, resourceSummary))
	if err != nil {
		logger.V(logs.LogInfo).Info(fmt.Sprintf("failed to delete resourceSummary instance: %v", err))
	}
	return err
}

func releaseResourceSummaryFinalizer(ctx context.Context, c client.Client, rs *libsveltosv1beta1.ResourceSummary,
	logger logr.Logger) error {

	patch := client.MergeFrom(rs.DeepCopy())
	if !controllerutil.RemoveFinalizer(rs, libsveltosv1beta1.ResourceSummaryFinalizer) {
		return nil
	}

	logger.V(logs.LogInfo).Info(fmt.Sprintf(
		"releasing finalizer of resourceSummary %s/%s of a deleted cluster", rs.Namespace, rs.Name))
	// The cached copy can be stale: a ResourceSummary already gone needs nothing more.
	err := client.IgnoreNotFound(c.Patch(ctx, rs, patch))
	if err != nil {
		logger.V(logs.LogInfo).Info(fmt.Sprintf("failed to release resourceSummary finalizer: %v", err))
	}
	return err
}

func deplAssociatedClusterExist(ctx context.Context, c client.Client, depl *appsv1.Deployment,
	logger logr.Logger) (exist bool, clusterNamespace, clusterName string, clusterType libsveltosv1beta1.ClusterType) {

	if depl.Labels == nil {
		logger.V(logs.LogInfo).Info(fmt.Sprintf("driftDetection %s/%s has no label",
			depl.Namespace, depl.Name))
		return true, "", "", ""
	}

	clusterNamespace, ok := depl.Labels[driftDetectionClusterNamespaceLabel]
	if !ok {
		logger.V(logs.LogInfo).Info(fmt.Sprintf("driftDetection %s/%s has no %s label",
			depl.Namespace, depl.Name, driftDetectionClusterNamespaceLabel))
		return true, "", "", ""
	}

	clusterName, ok = depl.Labels[driftDetectionClusterNameLabel]
	if !ok {
		logger.V(logs.LogInfo).Info(fmt.Sprintf("driftDetection %s/%s has no %s label",
			depl.Namespace, depl.Name, driftDetectionClusterNameLabel))
		return true, "", "", ""
	}

	clusterTypeString, ok := depl.Labels[driftDetectionClusterTypeLabel]
	if !ok {
		logger.V(logs.LogInfo).Info(fmt.Sprintf("driftDetection %s/%s has no %s label",
			depl.Namespace, depl.Name, driftDetectionClusterTypeLabel))
		return true, "", "", ""
	}

	if strings.EqualFold(clusterTypeString, string(libsveltosv1beta1.ClusterTypeSveltos)) {
		clusterType = libsveltosv1beta1.ClusterTypeSveltos
	} else if strings.EqualFold(clusterTypeString, string(libsveltosv1beta1.ClusterTypeCapi)) {
		clusterType = libsveltosv1beta1.ClusterTypeCapi
	}

	_, err := clusterproxy.GetCluster(ctx, c, clusterNamespace, clusterName, clusterType)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return false, clusterNamespace, clusterName, clusterType
		}
		if clusterType == libsveltosv1beta1.ClusterTypeCapi && meta.IsNoMatchError(err) {
			return true, clusterNamespace, clusterName, clusterType
		}
		logger.V(logs.LogInfo).Info(fmt.Sprintf("failed to get cluster %s:%s/%s: %v",
			clusterNamespace, clusterName, clusterTypeString, err))
	}

	return true, clusterNamespace, clusterName, clusterType
}

func convertPointerSliceToValueSlice(pointerSlice []*unstructured.Unstructured) []unstructured.Unstructured {
	valueSlice := make([]unstructured.Unstructured, len(pointerSlice))
	for i, ptr := range pointerSlice {
		if ptr != nil {
			valueSlice[i] = *ptr
		}
	}
	return valueSlice
}

// hasProfilePausedAnnotation returns true if the Profile/ClusterProfile has the paused annotation set.
func hasProfilePausedAnnotation(o metav1.Object) bool {
	annotations := o.GetAnnotations()
	if annotations == nil {
		return false
	}
	_, ok := annotations[configv1beta1.ProfilePausedAnnotation]
	return ok
}

func resourceToDeployedResource(resource *libsveltosv1beta1.Resource,
	deploymentType configv1beta1.DeploymentType) *configv1beta1.DeployedResource {

	return &configv1beta1.DeployedResource{
		Kind:            resource.Kind,
		Group:           resource.Group,
		Version:         resource.Version,
		DeploymentType:  deploymentType,
		Name:            resource.Name,
		Namespace:       resource.Namespace,
		LastAppliedTime: resource.LastAppliedTime,
	}
}

type ClusterSummaryDeletedError struct {
	Message string
}

func (r *ClusterSummaryDeletedError) Error() string {
	return r.Message
}
