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
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	configv1beta1 "github.com/projectsveltos/addon-controller/api/v1beta1"
	"github.com/projectsveltos/addon-controller/pkg/scope"
	libsveltosv1beta1 "github.com/projectsveltos/libsveltos/api/v1beta1"
)

// TestCreateClusterSummaryConcurrentLabeledProfile verifies that parallel ClusterSummary
// fan-out never mutates or races on the parent ClusterProfile's Labels or Annotations maps.
func TestCreateClusterSummaryConcurrentLabeledProfile(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := configv1beta1.AddToScheme(scheme); err != nil {
		t.Fatalf("AddToScheme: %v", err)
	}

	cp := &configv1beta1.ClusterProfile{
		TypeMeta: metav1.TypeMeta{
			APIVersion: configv1beta1.GroupVersion.String(),
			Kind:       configv1beta1.ClusterProfileKind,
		},
		ObjectMeta: metav1.ObjectMeta{
			Name: "labeled-profile",
			UID:  types.UID("uid-labeled-profile"),
			Labels: map[string]string{
				"app.kubernetes.io/managed-by": "argocd",
				"env":                          "prod",
			},
			Annotations: map[string]string{
				"example.com/owner": "platform",
			},
		},
	}

	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(cp).Build()
	profileScope, err := scope.NewProfileScope(scope.ProfileScopeParams{
		Client:         c,
		Logger:         logr.Discard(),
		Profile:        cp,
		ControllerName: "clusterprofile",
	})
	if err != nil {
		t.Fatalf("NewProfileScope: %v", err)
	}

	const workers = 16
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			clusterRef := &corev1.ObjectReference{
				APIVersion: libsveltosv1beta1.GroupVersion.String(),
				Kind:       libsveltosv1beta1.SveltosClusterKind,
				Namespace:  "default",
				Name:       fmt.Sprintf("cluster-%02d", idx),
			}
			if cErr := createClusterSummary(context.Background(), c, profileScope, clusterRef); cErr != nil {
				errs <- cErr
			}
		}(i)
	}
	wg.Wait()
	close(errs)

	for cErr := range errs {
		t.Fatalf("createClusterSummary failed: %v", cErr)
	}

	// Parent profile's Labels map must not have been polluted with cluster-specific labels.
	if _, leaked := cp.Labels[configv1beta1.ClusterNameLabel]; leaked {
		t.Fatalf("cluster-name label leaked onto parent ClusterProfile: %v", cp.Labels)
	}
	if len(cp.Labels) != 2 {
		t.Fatalf("parent ClusterProfile labels mutated: %v", cp.Labels)
	}
}
