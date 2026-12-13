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

package scope_test

import (
	"errors"
	"fmt"
	"sync"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/klog/v2/textlogger"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	configv1beta1 "github.com/projectsveltos/addon-controller/api/v1beta1"
	"github.com/projectsveltos/addon-controller/pkg/scope"
)

// Regression test for H1: concurrent SetFailedClusters / ClearFailedClusters during
// parallel ClusterSummary fan-out must never race or panic.
func TestProfileScopeFailedClustersConcurrentSafety(t *testing.T) {
	s := runtime.NewScheme()
	if err := configv1beta1.AddToScheme(s); err != nil {
		t.Fatalf("add scheme: %v", err)
	}

	cp := &configv1beta1.ClusterProfile{
		TypeMeta:   metav1.TypeMeta{APIVersion: configv1beta1.GroupVersion.String(), Kind: configv1beta1.ClusterProfileKind},
		ObjectMeta: metav1.ObjectMeta{Name: "concurrent-cp"},
	}
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(cp).Build()
	ps, err := scope.NewProfileScope(scope.ProfileScopeParams{
		Client:         c,
		Logger:         textlogger.NewLogger(textlogger.NewConfig()),
		Profile:        cp,
		ControllerName: "clusterprofile",
	})
	if err != nil {
		t.Fatalf("NewProfileScope: %v", err)
	}

	const n = 64
	refs := make([]corev1.ObjectReference, n)
	for i := 0; i < n; i++ {
		refs[i] = corev1.ObjectReference{
			APIVersion: "lib.projectsveltos.io/v1beta1",
			Kind:       "SveltosCluster",
			Namespace:  "ns",
			Name:       fmt.Sprintf("cluster-%d", i),
		}
		ps.SetFailedClusters(&refs[i], errors.New("initial failure"))
	}

	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			if idx%2 == 0 {
				ps.ClearFailedClusters(&refs[idx])
			} else {
				ps.SetFailedClusters(&refs[idx], errors.New("updated failure"))
			}
		}(i)
	}
	wg.Wait()

	if got := len(ps.GetStatus().FailedClusters); got != n/2 {
		t.Fatalf("expected %d remaining FailedClusters, got %d", n/2, got)
	}
}
