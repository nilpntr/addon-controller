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
	"testing"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	configv1beta1 "github.com/projectsveltos/addon-controller/api/v1beta1"
	libsveltosv1beta1 "github.com/projectsveltos/libsveltos/api/v1beta1"
)

func BenchmarkInstantiateStructFields_HelmChartStatic(b *testing.B) {
	ctx := context.Background()
	logger := logr.Discard()
	cs := &configv1beta1.ClusterSummary{
		ObjectMeta: metav1.ObjectMeta{Name: "cs-1", Namespace: "default"},
		Spec: configv1beta1.ClusterSummarySpec{
			ClusterNamespace: "default",
			ClusterName:      "cluster-1",
			ClusterType:      libsveltosv1beta1.ClusterTypeSveltos,
		},
	}
	objs := &currentClusterObjects{
		Cluster: map[string]any{
			"metadata": map[string]any{
				"name":      "cluster-1",
				"namespace": "default",
				"labels":    map[string]any{"env": "prod"},
			},
		},
	}
	orig := configv1beta1.HelmChart{
		RepositoryURL:    "https://charts.example.com",
		RepositoryName:   "example",
		ChartName:        "example/nginx",
		ChartVersion:     "1.2.3",
		ReleaseName:      "nginx",
		ReleaseNamespace: "web",
		HelmChartAction:  configv1beta1.HelmChartActionInstall,
		Values:           "replicaCount: 3\nimage:\n  tag: latest\n",
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		chartCopy := orig
		if err := instantiateStructFields(ctx, nil, nil, &chartCopy, cs, objs, nil, logger); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkInstantiateTemplateValues_Static(b *testing.B) {
	ctx := context.Background()
	logger := logr.Discard()
	cs := &configv1beta1.ClusterSummary{
		ObjectMeta: metav1.ObjectMeta{Name: "cs-1", Namespace: "default"},
	}
	objs := &currentClusterObjects{
		Cluster: map[string]any{"metadata": map[string]any{"name": "cluster-1"}},
	}
	values := "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: static-cm\n  namespace: default\ndata:\n  key: value\n"

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := instantiateTemplateValues(ctx, nil, nil, cs, "bench", values, objs, nil, logger); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkInstantiateTemplateValues_Templated(b *testing.B) {
	ctx := context.Background()
	logger := logr.Discard()
	cs := &configv1beta1.ClusterSummary{
		ObjectMeta: metav1.ObjectMeta{Name: "cs-1", Namespace: "default"},
	}
	objs := &currentClusterObjects{
		Cluster: map[string]any{
			"metadata": map[string]any{
				"name":      "cluster-1",
				"namespace": "default",
				"labels":    map[string]any{"env": "prod", "region": "eu-west-1"},
			},
		},
	}
	values := `apiVersion: v1
kind: ConfigMap
metadata:
  name: app-{{ .Cluster.metadata.name }}
  namespace: {{ .Cluster.metadata.namespace }}
data:
  env: {{ .Cluster.metadata.labels.env | upper }}
  region: {{ .Cluster.metadata.labels.region }}
`

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := instantiateTemplateValues(ctx, nil, nil, cs, "bench", values, objs, nil, logger); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkInstantiateWithLuaScript(b *testing.B) {
	ctx := context.Background()
	logger := logr.Discard()

	scheme := runtime.NewScheme()
	_ = libsveltosv1beta1.AddToScheme(scheme)
	_ = corev1.AddToScheme(scheme)

	sc := &libsveltosv1beta1.SveltosCluster{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "cluster-1",
			Namespace: "default",
			Labels:    map[string]string{"env": "prod"},
		},
	}
	fc := fake.NewClientBuilder().WithScheme(scheme).WithObjects(sc).Build()

	mgmt := map[string]*unstructured.Unstructured{
		"Cfg": {
			Object: map[string]any{
				"apiVersion": "v1",
				"kind":       "ConfigMap",
				"metadata":   map[string]any{"name": "cfg", "namespace": "default"},
				"data":       map[string]any{"env": "prod"},
			},
		},
	}
	script := `function evaluate()
  local res = {}
  local env = resources.Cfg.data.env
  res.resources = "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: out\ndata:\n  env: " .. env .. "\n"
  return res
end`

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := instantiateWithLuaScript(ctx, nil, fc, libsveltosv1beta1.ClusterTypeSveltos,
			"default", "cluster-1", script, mgmt, logger); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkGetDataSectionHash_ConfigMap(b *testing.B) {
	data := make(map[string]string, 50)
	for i := 0; i < 50; i++ {
		data[fmt.Sprintf("cm-%03d.yaml", i)] = fmt.Sprintf(
			"apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: cm-%03d\n  namespace: default\ndata:\n  payload: %s\n",
			i, "abcdefghijklmnopqrstuvwxyz0123456789abcdefghijklmnopqrstuvwxyz0123456789")
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = getDataSectionHash(data)
	}
}
