/*
Copyright 2025. projectsveltos.io. All rights reserved.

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

package clusterops

import (
	"context"
	"hash/fnv"
	"strconv"
	"strings"
	"sync"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"

	configv1beta1 "github.com/projectsveltos/addon-controller/api/v1beta1"
	libsveltosv1beta1 "github.com/projectsveltos/libsveltos/api/v1beta1"
)

const (
	ccLockShards = 256
	maxCCCache   = 1024
)

var (
	ccLocks       [ccLockShards]sync.Mutex
	ccAPIReaderMu sync.RWMutex
	ccAPIReader   client.Reader
	ccMgmtClient  client.Client

	ccCacheMu sync.RWMutex
	ccCache   = make(map[types.NamespacedName]*configv1beta1.ClusterConfiguration)
)

// SetClusterConfigurationAPIReader registers an uncached API reader used on conflict
// retries inside UpdateClusterConfiguration when c matches mgmtClient, so retries never
// re-read a stale informer cache in production while isolated fake clients in tests stay unaffected.
func SetClusterConfigurationAPIReader(mgmtClient client.Client, r client.Reader) {
	ccAPIReaderMu.Lock()
	ccMgmtClient = mgmtClient
	ccAPIReader = r
	ccAPIReaderMu.Unlock()
	ccCacheMu.Lock()
	clear(ccCache)
	ccCacheMu.Unlock()
}

func getCCAPIReaderFor(c client.Client) client.Reader {
	ccAPIReaderMu.RLock()
	r := ccAPIReader
	mc := ccMgmtClient
	ccAPIReaderMu.RUnlock()
	if r != nil && (mc == nil || c == mc) {
		return r
	}
	return nil
}

func parseCCRV(rv string) uint64 {
	v, err := strconv.ParseUint(rv, 10, 64)
	if err != nil {
		return 0
	}
	return v
}

// RecordClusterConfiguration caches the latest successfully written ClusterConfiguration
// for the production management client so subsequent updates start from a fresh RV without
// hitting 409 conflicts against a lagging informer cache.
func RecordClusterConfiguration(c client.Client, cc *configv1beta1.ClusterConfiguration) {
	if cc == nil || getCCAPIReaderFor(c) == nil {
		return
	}
	key := types.NamespacedName{Namespace: cc.Namespace, Name: cc.Name}
	cp := cc.DeepCopy()
	ccCacheMu.Lock()
	if existing, ok := ccCache[key]; ok && existing.UID == cp.UID &&
		parseCCRV(existing.ResourceVersion) > parseCCRV(cp.ResourceVersion) {
		ccCacheMu.Unlock()
		return
	}
	if len(ccCache) >= maxCCCache {
		clear(ccCache)
	}
	ccCache[key] = cp
	ccCacheMu.Unlock()
}

// InvalidateClusterConfigurationCache removes a ClusterConfiguration entry from the
// in-process write-through cache (e.g. after deletion or conflict).
func InvalidateClusterConfigurationCache(namespace, name string) {
	ccCacheMu.Lock()
	delete(ccCache, types.NamespacedName{Namespace: namespace, Name: name})
	ccCacheMu.Unlock()
}

func getNewerCachedClusterConfiguration(c client.Client, key types.NamespacedName,
	current *configv1beta1.ClusterConfiguration) *configv1beta1.ClusterConfiguration {

	if getCCAPIReaderFor(c) == nil || current == nil {
		return nil
	}
	curRV := parseCCRV(current.ResourceVersion)
	ccCacheMu.RLock()
	cached := ccCache[key]
	var out *configv1beta1.ClusterConfiguration
	if cached != nil && cached.UID == current.UID && parseCCRV(cached.ResourceVersion) > curRV {
		out = cached.DeepCopy()
	}
	ccCacheMu.RUnlock()
	return out
}

func mergeDeployedResources(prev, current []configv1beta1.DeployedResource) []configv1beta1.DeployedResource {
	if len(prev) == 0 {
		return current
	}
	type resKey struct {
		group          string
		version        string
		kind           string
		namespace      string
		name           string
		deploymentType configv1beta1.DeploymentType
	}
	seen := make(map[resKey]struct{}, len(current)+len(prev))
	merged := make([]configv1beta1.DeployedResource, 0, len(current)+len(prev))
	for i := range current {
		r := current[i]
		k := resKey{r.Group, r.Version, r.Kind, r.Namespace, r.Name, r.DeploymentType}
		seen[k] = struct{}{}
		merged = append(merged, r)
	}
	for i := range prev {
		r := prev[i]
		k := resKey{r.Group, r.Version, r.Kind, r.Namespace, r.Name, r.DeploymentType}
		if _, ok := seen[k]; !ok {
			seen[k] = struct{}{}
			merged = append(merged, r)
		}
	}
	return merged
}

// LockClusterConfiguration acquires an in-process per-ClusterConfiguration striped mutex
// to serialize concurrent profile reconcilers and deployer workers mutating the same
// ClusterConfiguration, eliminating 409 conflict storms.
func LockClusterConfiguration(namespace, name string) func() {
	h := fnv.New32a()
	_, _ = h.Write([]byte(namespace))
	_, _ = h.Write([]byte{'/'})
	_, _ = h.Write([]byte(name))
	idx := h.Sum32() % ccLockShards
	ccLocks[idx].Lock()
	return func() { ccLocks[idx].Unlock() }
}

// No action in DryRun mode.
func UpdateClusterConfiguration(ctx context.Context, c client.Client, isDryRun, clean bool,
	clusterNamespace, clusterName string, clusterType libsveltosv1beta1.ClusterType,
	profileRef *corev1.ObjectReference, featureID libsveltosv1beta1.FeatureID,
	policyDeployed []configv1beta1.DeployedResource, chartDeployed []configv1beta1.Chart) error {

	_, _, err := UpdateClusterConfigurationReturningPrev(ctx, c, isDryRun, clean, false,
		clusterNamespace, clusterName, clusterType, profileRef, featureID, policyDeployed, chartDeployed)
	return err
}

// UpdateClusterConfigurationReturningPrev updates ClusterConfiguration for featureID and
// atomically returns the previously recorded DeployedResources for that feature (and whether
// the feature section existed) from the same locked read-modify-write, avoiding a second
// live API GET before update. When mergeWithPrev is true (e.g. partial deploy after error),
// previously recorded resources are preserved alongside policyDeployed so uncleaned resources
// are never erased from ClusterConfiguration.
func UpdateClusterConfigurationReturningPrev(ctx context.Context, c client.Client, isDryRun, clean, mergeWithPrev bool,
	clusterNamespace, clusterName string, clusterType libsveltosv1beta1.ClusterType,
	profileRef *corev1.ObjectReference, featureID libsveltosv1beta1.FeatureID,
	policyDeployed []configv1beta1.DeployedResource, chartDeployed []configv1beta1.Chart,
) (prevResources []configv1beta1.DeployedResource, hasPrevSection bool, err error) {

	// No-op in DryRun mode
	if isDryRun {
		return nil, false, nil
	}

	ccName := getClusterConfigurationName(clusterName, clusterType)
	ccKey := types.NamespacedName{Namespace: clusterNamespace, Name: ccName}
	unlock := LockClusterConfiguration(clusterNamespace, ccName)
	defer unlock()

	attempt := 0
	err = retry.RetryOnConflict(retry.DefaultRetry, func() error {
		prevResources = nil
		hasPrevSection = false

		reader := client.Reader(c)
		if attempt > 0 {
			InvalidateClusterConfigurationCache(clusterNamespace, ccName)
			if live := getCCAPIReaderFor(c); live != nil {
				reader = live
			}
		}
		attempt++
		// Get ClusterConfiguration for managed Cluster
		clusterConfiguration := &configv1beta1.ClusterConfiguration{}
		getErr := reader.Get(ctx, ccKey, clusterConfiguration)
		if getErr != nil {
			if apierrors.IsNotFound(getErr) && clean {
				return nil
			}
			return getErr
		}
		if attempt == 1 {
			if newer := getNewerCachedClusterConfiguration(c, ccKey, clusterConfiguration); newer != nil {
				clusterConfiguration = newer
			}
		}

		var index int
		index, getErr = configv1beta1.GetClusterConfigurationSectionIndex(clusterConfiguration, profileRef.Kind,
			profileRef.Name)
		if getErr != nil {
			if clean {
				return nil
			}
			// If section is missing on a cached read, re-read live before upserting so we
			// never duplicate an entry or livelock if another profile recreated the object.
			if live := getCCAPIReaderFor(c); live != nil && reader != live {
				if liveErr := live.Get(ctx, ccKey, clusterConfiguration); liveErr == nil {
					index, getErr = configv1beta1.GetClusterConfigurationSectionIndex(clusterConfiguration, profileRef.Kind, profileRef.Name)
				}
			}
			if getErr != nil {
				// Restore OwnerReference too when self-healing a missing section so deleting
				// another owning profile cannot drop this ClusterConfiguration.
				if profileRef.UID != "" {
					hasOwner := false
					for i := range clusterConfiguration.OwnerReferences {
						if clusterConfiguration.OwnerReferences[i].UID == profileRef.UID {
							hasOwner = true
							break
						}
					}
					if !hasOwner {
						clusterConfiguration.OwnerReferences = append(clusterConfiguration.OwnerReferences, metav1.OwnerReference{
							APIVersion: configv1beta1.GroupVersion.String(),
							Kind:       profileRef.Kind,
							Name:       profileRef.Name,
							UID:        profileRef.UID,
						})
						if updErr := c.Update(ctx, clusterConfiguration); updErr != nil {
							return updErr
						}
						// Cache the persisted OwnerReference update BEFORE mutating Status in memory.
						RecordClusterConfiguration(c, clusterConfiguration)
					}
				}
				if profileRef.Kind == configv1beta1.ClusterProfileKind {
					clusterConfiguration.Status.ClusterProfileResources = append(
						clusterConfiguration.Status.ClusterProfileResources,
						configv1beta1.ClusterProfileResource{ClusterProfileName: profileRef.Name},
					)
					index = len(clusterConfiguration.Status.ClusterProfileResources) - 1
				} else {
					clusterConfiguration.Status.ProfileResources = append(
						clusterConfiguration.Status.ProfileResources,
						configv1beta1.ProfileResource{ProfileName: profileRef.Name},
					)
					index = len(clusterConfiguration.Status.ProfileResources) - 1
				}
			}
		}

		var features *[]configv1beta1.Feature
		if profileRef.Kind == configv1beta1.ClusterProfileKind {
			features = &clusterConfiguration.Status.ClusterProfileResources[index].Features
		} else {
			features = &clusterConfiguration.Status.ProfileResources[index].Features
		}
		for i := range *features {
			if (*features)[i].FeatureID == featureID {
				hasPrevSection = true
				if len((*features)[i].Resources) > 0 {
					prevResources = make([]configv1beta1.DeployedResource, len((*features)[i].Resources))
					copy(prevResources, (*features)[i].Resources)
				}
				break
			}
		}
		toWrite := policyDeployed
		if mergeWithPrev && len(prevResources) > 0 {
			toWrite = mergeDeployedResources(prevResources, policyDeployed)
		}
		updated, updErr := updateFeatureResources(ctx, c, clusterConfiguration, features, featureID, toWrite, chartDeployed)
		if updErr != nil {
			return updErr
		}
		if updated {
			RecordClusterConfiguration(c, clusterConfiguration)
		} else {
			// When the status write was skipped (both prev and new empty), prev came from an
			// unvalidated read; do not claim hasPrevSection so callers stay conservative.
			hasPrevSection = false
		}
		return nil
	})

	return prevResources, hasPrevSection, err
}

func getClusterConfigurationName(clusterName string, clusterType libsveltosv1beta1.ClusterType) string {
	// TODO: shorten this value
	return strings.ToLower(string(clusterType)) + nameSeparator + clusterName
}

func updateFeatureResources(ctx context.Context, c client.Client,
	clusterConfiguration *configv1beta1.ClusterConfiguration, features *[]configv1beta1.Feature,
	featureID libsveltosv1beta1.FeatureID, policyDeployed []configv1beta1.DeployedResource,
	chartDeployed []configv1beta1.Chart) (bool, error) {

	isPresent := false
	for i := range *features {
		if (*features)[i].FeatureID == featureID {
			if len(policyDeployed) == 0 && len(chartDeployed) == 0 &&
				len((*features)[i].Resources) == 0 &&
				len((*features)[i].Charts) == 0 {
				return false, nil
			}
			if policyDeployed != nil {
				(*features)[i].Resources = policyDeployed
			}
			if chartDeployed != nil {
				(*features)[i].Charts = chartDeployed
			}
			isPresent = true
			break
		}
	}

	if !isPresent {
		if len(policyDeployed) == 0 && len(chartDeployed) == 0 {
			return false, nil
		}
		if *features == nil {
			*features = make([]configv1beta1.Feature, 0)
		}
		*features = append(
			*features,
			configv1beta1.Feature{FeatureID: featureID, Resources: policyDeployed, Charts: chartDeployed},
		)
	}

	if err := c.Status().Update(ctx, clusterConfiguration); err != nil {
		return false, err
	}
	return true, nil
}
