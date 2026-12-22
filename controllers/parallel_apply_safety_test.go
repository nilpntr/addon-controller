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

package controllers_test

import (
	"context"
	"errors"
	"fmt"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/klog/v2/textlogger"

	configv1beta1 "github.com/projectsveltos/addon-controller/api/v1beta1"
	"github.com/projectsveltos/addon-controller/controllers"
	libsveltosv1beta1 "github.com/projectsveltos/libsveltos/api/v1beta1"
	"github.com/projectsveltos/libsveltos/lib/deployer"
)

var _ = Describe("Parallel apply and stale-cleanup safety", func() {
	It("returns reports for concurrently created resources even when another parallel resource conflicts", func() {
		nsName := randomString()
		ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: nsName}}
		Expect(testEnv.Create(context.TODO(), ns)).To(Succeed())
		Expect(waitForObject(context.TODO(), testEnv.Client, ns)).To(Succeed())

		// Pre-create a ConfigMap owned by a different ClusterProfile so applying it conflicts.
		conflictCM := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: nsName,
				Name:      "cm-conflict",
				Annotations: map[string]string{
					deployer.ReferenceKindAnnotation:      string(libsveltosv1beta1.ConfigMapReferencedResourceKind),
					deployer.ReferenceNamespaceAnnotation: nsName,
					deployer.ReferenceNameAnnotation:      "other-src-cm",
					deployer.OwnerTier:                    "50",
					deployer.OwnerKind:                    configv1beta1.ClusterProfileKind,
					deployer.OwnerName:                    "other-profile-" + randomString(),
				},
			},
			Data: map[string]string{"k": "v"},
		}
		Expect(testEnv.Create(context.TODO(), conflictCM)).To(Succeed())
		Expect(waitForObject(context.TODO(), testEnv.Client, conflictCM)).To(Succeed())

		ownerProfile := &configv1beta1.ClusterProfile{
			ObjectMeta: metav1.ObjectMeta{Name: "owner-profile-" + randomString()},
		}
		Expect(testEnv.Create(context.TODO(), ownerProfile)).To(Succeed())
		Expect(waitForObject(context.TODO(), testEnv.Client, ownerProfile)).To(Succeed())

		cs := &configv1beta1.ClusterSummary{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: nsName,
				Name:      "cs-par-conflict-" + randomString(),
				OwnerReferences: []metav1.OwnerReference{
					{
						APIVersion: configv1beta1.GroupVersion.String(),
						Kind:       configv1beta1.ClusterProfileKind,
						Name:       ownerProfile.Name,
						UID:        ownerProfile.UID,
					},
				},
			},
			Spec: configv1beta1.ClusterSummarySpec{
				ClusterNamespace: nsName,
				ClusterName:      "cluster-" + randomString(),
				ClusterType:      libsveltosv1beta1.ClusterTypeSveltos,
				ClusterProfileSpec: configv1beta1.Spec{
					SyncMode: configv1beta1.SyncModeContinuous,
				},
			},
		}

		referencedObj := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: nsName, Name: "src-cm"},
			Data: map[string]string{
				"01-conflict.yaml": fmt.Sprintf(`apiVersion: v1
kind: ConfigMap
metadata:
  name: cm-conflict
  namespace: %s
data:
  k: new
`, nsName),
				"02-created.yaml": fmt.Sprintf(`apiVersion: v1
kind: ConfigMap
metadata:
  name: cm-created
  namespace: %s
data:
  k: ok
`, nsName),
			},
		}
		ref := &controllers.ReferencedObject{Tier: 100}

		reports, err := controllers.DeployContentOfConfigMap(
			context.TODO(),
			false,
			testEnv.Config,
			testEnv.Client,
			referencedObj,
			ref,
			controllers.NewDeploymentContext(cs, nil, nil),
			textlogger.NewLogger(textlogger.NewConfig()),
		)
		var ce *deployer.ConflictError
		Expect(errors.As(err, &ce)).To(BeTrue(), "expected ConflictError, got %v", err)

		// Even though cm-conflict failed first, cm-created ran concurrently and MUST be
		// present in reports so it gets tracked in DeployedGVKs and ClusterConfiguration.
		foundCreated := false
		for i := range reports {
			if reports[i].Resource.Name == "cm-created" && reports[i].Resource.Namespace == nsName {
				foundCreated = true
			}
		}
		Expect(foundCreated).To(BeTrue(), "expected cm-created in returned reports: %+v", reports)
	})

	It("merges previously deployed GVKs from live updates and ClusterConfiguration when cached GVKs are empty", func() {
		cmGVK := schema.GroupVersionKind{Group: "", Version: testV1APIVersion, Kind: testKindConfigMap}
		deployGVK := schema.GroupVersionKind{Group: testAppsGroup, Version: testV1APIVersion, Kind: testKindDeployment}
		secretGVK := schema.GroupVersionKind{Group: "", Version: testV1APIVersion, Kind: testKindSecret}

		merged := controllers.MergePrevDeployedGVKs(
			nil,
			[]schema.GroupVersionKind{cmGVK},
			[]configv1beta1.DeployedResource{
				{Group: "", Version: testV1APIVersion, Kind: testKindSecret, Name: "s1"},
			},
			[]configv1beta1.DeployedResource{
				{Group: "", Version: testV1APIVersion, Kind: testKindConfigMap, Name: "c1"},
				{Group: testAppsGroup, Version: testV1APIVersion, Kind: testKindDeployment, Name: "d1"},
			},
		)
		Expect(merged).To(ConsistOf(cmGVK, secretGVK, deployGVK))
	})
})
