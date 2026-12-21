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
	"fmt"
	"reflect"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/klog/v2/textlogger"

	configv1beta1 "github.com/projectsveltos/addon-controller/api/v1beta1"
	"github.com/projectsveltos/addon-controller/controllers"
	libsveltosv1beta1 "github.com/projectsveltos/libsveltos/api/v1beta1"
)

const (
	testTemplateRoleIdentifier = "Role"
	testTemplateClusterRole    = "ClusterRole"
)

var _ = Describe("Cluster-scoped TemplateResourceRef watch", func() {
	It("resolves empty namespace for cluster-scoped kinds and cluster namespace for namespaced kinds", func() {
		cs := &configv1beta1.ClusterSummary{
			Spec: configv1beta1.ClusterSummarySpec{ClusterNamespace: "projectsveltos", ClusterName: "c"},
		}

		clusterScopedRef := &configv1beta1.TemplateResourceRef{
			Identifier: testTemplateRoleIdentifier,
			Resource:   corev1.ObjectReference{APIVersion: "rbac.authorization.k8s.io/v1", Kind: testTemplateClusterRole, Name: "x"},
		}
		ns, err := controllers.TemplateResourceWatchNamespace(context.TODO(), cs, clusterScopedRef)
		Expect(err).To(BeNil())
		Expect(ns).To(BeEmpty())

		namespacedRef := &configv1beta1.TemplateResourceRef{
			Identifier: "Config",
			Resource:   corev1.ObjectReference{APIVersion: testV1APIVersion, Kind: testKindConfigMap, Name: "x"},
		}
		ns, err = controllers.TemplateResourceWatchNamespace(context.TODO(), cs, namespacedRef)
		Expect(err).To(BeNil())
		Expect(ns).To(Equal("projectsveltos"))
	})

	It("retriggers and re-renders a ClusterSummary when an optional cluster-scoped TemplateResourceRef is created later", func() {
		nsName := randomString()
		ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: nsName}}
		Expect(testEnv.Create(context.TODO(), ns)).To(Succeed())
		Expect(waitForObject(context.TODO(), testEnv.Client, ns)).To(Succeed())

		clusterRoleName := "optional-xr-" + randomString()
		clusterSummaryName := "cs-cluster-scoped-" + randomString()

		policyCM := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: nsName,
				Name:      "tmpl-" + randomString(),
				Annotations: map[string]string{
					libsveltosv1beta1.PolicyTemplateAnnotation: "ok",
				},
			},
			Data: map[string]string{
				"out.yaml": `{{- if (getResource "Role") }}
apiVersion: v1
kind: ConfigMap
metadata:
  name: rendered-from-role
  namespace: ` + nsName + `
data:
  roleName: {{ (getResource "Role").metadata.name }}
{{- end }}`,
			},
		}
		Expect(testEnv.Create(context.TODO(), policyCM)).To(Succeed())
		Expect(waitForObject(context.TODO(), testEnv.Client, policyCM)).To(Succeed())

		cs := &configv1beta1.ClusterSummary{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: nsName,
				Name:      clusterSummaryName,
			},
			Spec: configv1beta1.ClusterSummarySpec{
				ClusterNamespace: nsName,
				ClusterName:      "workload-" + randomString(),
				ClusterType:      libsveltosv1beta1.ClusterTypeCapi,
				ClusterProfileSpec: configv1beta1.Spec{
					SyncMode: configv1beta1.SyncModeContinuous,
					TemplateResourceRefs: []configv1beta1.TemplateResourceRef{
						{
							Identifier: testTemplateRoleIdentifier,
							Optional:   true,
							Resource: corev1.ObjectReference{
								APIVersion: rbacv1.SchemeGroupVersion.String(),
								Kind:       testTemplateClusterRole,
								Name:       clusterRoleName,
							},
						},
					},
					PolicyRefs: []configv1beta1.PolicyRef{
						{
							Kind:      string(libsveltosv1beta1.ConfigMapReferencedResourceKind),
							Namespace: nsName,
							Name:      policyCM.Name,
						},
					},
				},
			},
		}
		Expect(testEnv.Create(context.TODO(), cs)).To(Succeed())
		Expect(waitForObject(context.TODO(), testEnv.Client, cs)).To(Succeed())
		DeferCleanup(func() {
			_ = testEnv.Delete(context.TODO(), cs)
		})

		reconciler := getClusterSummaryReconciler(testEnv.Client, nil)
		Expect(controllers.StartWatcherForTemplateResourceRefs(reconciler, ctx, cs)).To(Succeed())
		DeferCleanup(func() {
			cs.Spec.ClusterProfileSpec.TemplateResourceRefs = nil
			Expect(controllers.StartWatcherForTemplateResourceRefs(reconciler, ctx, cs)).To(Succeed())
		})
		// stopStaleWatchForTemplateResourceRef must not mutate Spec.TemplateResourceRefs[0].Resource.Namespace in place.
		Expect(cs.Spec.ClusterProfileSpec.TemplateResourceRefs[0].Resource.Namespace).To(BeEmpty())

		// Initial collect and hash while optional cluster-scoped resource does not exist yet.
		mgmtBefore, err := controllers.CollectTemplateResourceRefs(ctx, cs)
		Expect(err).To(BeNil())
		Expect(mgmtBefore).NotTo(HaveKey(testTemplateRoleIdentifier))

		hashBefore, err := controllers.ResourcesHash(ctx, testEnv.Client, cs,
			textlogger.NewLogger(textlogger.NewConfig()))
		Expect(err).To(BeNil())

		// Create the cluster-scoped ClusterRole later; watcher must match key (Namespace=="")
		// and stamp the retrigger annotation on the ClusterSummary.
		cr := &rbacv1.ClusterRole{
			ObjectMeta: metav1.ObjectMeta{
				Name: clusterRoleName,
			},
		}
		Expect(testEnv.Create(ctx, cr)).To(Succeed())
		DeferCleanup(func() {
			_ = testEnv.Delete(ctx, cr)
		})

		Eventually(func() bool {
			current := &configv1beta1.ClusterSummary{}
			if getErr := testEnv.Get(ctx,
				types.NamespacedName{Namespace: nsName, Name: clusterSummaryName}, current); getErr != nil {
				return false
			}
			for k := range current.Annotations {
				if k != "" {
					return true
				}
			}
			return false
		}, timeout, pollingInterval).Should(BeTrue(),
			fmt.Sprintf("expected watcher to set retrigger annotation on ClusterSummary %s/%s after creating ClusterRole %s",
				nsName, clusterSummaryName, clusterRoleName))

		// Re-collect and re-hash after creation: Role is now present and resources hash changes
		// so the next reconcile re-renders and deploys the template.
		mgmtAfter, err := controllers.CollectTemplateResourceRefs(ctx, cs)
		Expect(err).To(BeNil())
		Expect(mgmtAfter).To(HaveKey(testTemplateRoleIdentifier))
		Expect(mgmtAfter[testTemplateRoleIdentifier].GetName()).To(Equal(clusterRoleName))

		hashAfter, err := controllers.ResourcesHash(ctx, testEnv.Client, cs,
			textlogger.NewLogger(textlogger.NewConfig()))
		Expect(err).To(BeNil())
		Expect(reflect.DeepEqual(hashBefore, hashAfter)).To(BeFalse())
	})

	It("retriggers ClusterSummary on cluster-scoped TemplateResourceRef with IgnoreStatusChanges enabled", func() {
		nsName := randomString()
		ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: nsName}}
		Expect(testEnv.Create(ctx, ns)).To(Succeed())
		Expect(waitForObject(ctx, testEnv.Client, ns)).To(Succeed())

		clusterRoleName := "optional-xr-ign-" + randomString()
		clusterSummaryName := "cs-cluster-scoped-ign-" + randomString()

		cs := &configv1beta1.ClusterSummary{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: nsName,
				Name:      clusterSummaryName,
			},
			Spec: configv1beta1.ClusterSummarySpec{
				ClusterNamespace: nsName,
				ClusterName:      "workload-" + randomString(),
				ClusterType:      libsveltosv1beta1.ClusterTypeCapi,
				ClusterProfileSpec: configv1beta1.Spec{
					SyncMode: configv1beta1.SyncModeContinuous,
					TemplateResourceRefs: []configv1beta1.TemplateResourceRef{
						{
							Identifier:          testTemplateRoleIdentifier,
							Optional:            true,
							IgnoreStatusChanges: true,
							Resource: corev1.ObjectReference{
								APIVersion: rbacv1.SchemeGroupVersion.String(),
								Kind:       testTemplateClusterRole,
								Name:       clusterRoleName,
							},
						},
					},
				},
			},
		}
		Expect(testEnv.Create(ctx, cs)).To(Succeed())
		Expect(waitForObject(ctx, testEnv.Client, cs)).To(Succeed())
		DeferCleanup(func() {
			_ = testEnv.Delete(ctx, cs)
		})

		reconciler := getClusterSummaryReconciler(testEnv.Client, nil)
		Expect(controllers.StartWatcherForTemplateResourceRefs(reconciler, ctx, cs)).To(Succeed())
		DeferCleanup(func() {
			cs.Spec.ClusterProfileSpec.TemplateResourceRefs = nil
			Expect(controllers.StartWatcherForTemplateResourceRefs(reconciler, ctx, cs)).To(Succeed())
		})

		cr := &rbacv1.ClusterRole{
			ObjectMeta: metav1.ObjectMeta{
				Name: clusterRoleName,
			},
		}
		Expect(testEnv.Create(ctx, cr)).To(Succeed())
		DeferCleanup(func() {
			_ = testEnv.Delete(ctx, cr)
		})

		Eventually(func() bool {
			current := &configv1beta1.ClusterSummary{}
			if getErr := testEnv.Get(ctx,
				types.NamespacedName{Namespace: nsName, Name: clusterSummaryName}, current); getErr != nil {
				return false
			}
			for k := range current.Annotations {
				if k != "" {
					return true
				}
			}
			return false
		}, timeout, pollingInterval).Should(BeTrue(),
			fmt.Sprintf("expected IgnoreStatusChanges watcher to set retrigger annotation on ClusterSummary %s/%s",
				nsName, clusterSummaryName))
	})
})
