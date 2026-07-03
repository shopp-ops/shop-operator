/*
Copyright 2026.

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

package controller

import (
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	shopopsv1 "github.com/shopp-ops/shop-operator/api/v1"
)

func testShop() *shopopsv1.Shop {
	return &shopopsv1.Shop{
		ObjectMeta: metav1.ObjectMeta{Name: "acme", Namespace: "shop-acme-ns"},
	}
}

func TestApiEnvVarsInjectsOTEL(t *testing.T) {
	r := &ShopReconciler{}
	got := map[string]string{}
	for _, e := range r.apiEnvVars(testShop(), "0xabc") {
		got[e.Name] = e.Value
	}

	cases := map[string]string{
		"OTEL_EXPORTER_OTLP_ENDPOINT": defaultOTELEndpoint,
		"OTEL_EXPORTER_OTLP_PROTOCOL": "http/protobuf",
		"OTEL_SERVICE_NAME":           "shop-acme",
		"OTEL_RESOURCE_ATTRIBUTES":    "shop=acme,service.namespace=shop-acme-ns",
	}
	for name, want := range cases {
		if got[name] != want {
			t.Errorf("env %s = %q, want %q", name, got[name], want)
		}
	}
}

func TestOtelEndpointDefaultAndOverride(t *testing.T) {
	if got := (&ShopReconciler{}).otelEndpoint(); got != defaultOTELEndpoint {
		t.Errorf("default endpoint = %q, want %q", got, defaultOTELEndpoint)
	}
	custom := "http://collector.example:4318"
	if got := (&ShopReconciler{OTELEndpoint: custom}).otelEndpoint(); got != custom {
		t.Errorf("override endpoint = %q, want %q", got, custom)
	}
}

func TestDesiredServiceMonitorIdentity(t *testing.T) {
	r := &ShopReconciler{}
	shop := testShop()
	sm := r.desiredServiceMonitor(shop)

	if gvk := sm.GroupVersionKind(); gvk != serviceMonitorGVK {
		t.Errorf("GVK = %v, want %v", gvk, serviceMonitorGVK)
	}
	if sm.GetName() != r.apiServiceName(shop) {
		t.Errorf("name = %q, want %q", sm.GetName(), r.apiServiceName(shop))
	}
	if sm.GetNamespace() != shop.Namespace {
		t.Errorf("namespace = %q, want %q", sm.GetNamespace(), shop.Namespace)
	}
}
