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

const ccLockShards = 256

var (
	ccLocks       [ccLockShards]sync.Mutex
	ccAPIReaderMu sync.RWMutex
	ccAPIReader   client.Reader
	ccMgmtClient  client.Client
)

// SetClusterConfigurationAPIReader registers an uncached API reader used on conflict
// retries inside UpdateClusterConfiguration when c matches mgmtClient, so retries never
// re-read a stale informer cache in production while isolated fake clients in tests stay unaffected.
func SetClusterConfigurationAPIReader(mgmtClient client.Client, r client.Reader) {
	ccAPIReaderMu.Lock()
	ccMgmtClient = mgmtClient
	ccAPIReader = r
	ccAPIReaderMu.Unlock()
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

	// No-op in DryRun mode
	if isDryRun {
		return nil
	}

	ccName := getClusterConfigurationName(clusterName, clusterType)
	unlock := LockClusterConfiguration(clusterNamespace, ccName)
	defer unlock()

	attempt := 0
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		reader := client.Reader(c)
		if attempt > 0 {
			if live := getCCAPIReaderFor(c); live != nil {
				reader = live
			}
		}
		attempt++
		// Get ClusterConfiguration for managed Cluster
		clusterConfiguration := &configv1beta1.ClusterConfiguration{}
		err := reader.Get(ctx,
			types.NamespacedName{
				Namespace: clusterNamespace,
				Name:      ccName,
			},
			clusterConfiguration)
		if err != nil {
			if apierrors.IsNotFound(err) && clean {
				return nil
			}
			return err
		}

		var index int
		index, err = configv1beta1.GetClusterConfigurationSectionIndex(clusterConfiguration, profileRef.Kind,
			profileRef.Name)
		if err != nil {
			if clean {
				return nil
			}
			// If section is missing on a cached read, re-read live before upserting so we
			// never duplicate an entry or livelock if another profile recreated the object.
			if live := getCCAPIReaderFor(c); live != nil && reader != live {
				if liveErr := live.Get(ctx, types.NamespacedName{Namespace: clusterNamespace, Name: ccName}, clusterConfiguration); liveErr == nil {
					index, err = configv1beta1.GetClusterConfigurationSectionIndex(clusterConfiguration, profileRef.Kind, profileRef.Name)
				}
			}
			if err != nil {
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
		return updateFeatureResources(ctx, c, clusterConfiguration, features, featureID, policyDeployed, chartDeployed)
	})

	return err
}

func getClusterConfigurationName(clusterName string, clusterType libsveltosv1beta1.ClusterType) string {
	// TODO: shorten this value
	return strings.ToLower(string(clusterType)) + nameSeparator + clusterName
}

func updateFeatureResources(ctx context.Context, c client.Client,
	clusterConfiguration *configv1beta1.ClusterConfiguration, features *[]configv1beta1.Feature,
	featureID libsveltosv1beta1.FeatureID, policyDeployed []configv1beta1.DeployedResource,
	chartDeployed []configv1beta1.Chart) error {

	isPresent := false
	for i := range *features {
		if (*features)[i].FeatureID == featureID {
			if len(policyDeployed) == 0 && len(chartDeployed) == 0 &&
				len((*features)[i].Resources) == 0 &&
				len((*features)[i].Charts) == 0 {
				return nil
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
			return nil
		}
		if *features == nil {
			*features = make([]configv1beta1.Feature, 0)
		}
		*features = append(
			*features,
			configv1beta1.Feature{FeatureID: featureID, Resources: policyDeployed, Charts: chartDeployed},
		)
	}

	return c.Status().Update(ctx, clusterConfiguration)
}
