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
	"encoding/json"
	"strings"
	"testing"
)

func TestDesiredDashboardConfigMapIdentity(t *testing.T) {
	r := &ShopReconciler{}
	shop := testShop()
	cm := r.desiredDashboardConfigMap(shop)

	if want := "acme-dashboard"; cm.GetName() != want {
		t.Errorf("name = %q, want %q", cm.GetName(), want)
	}
	if cm.GetNamespace() != shop.Namespace {
		t.Errorf("namespace = %q, want %q", cm.GetNamespace(), shop.Namespace)
	}
}

func TestDashboardJSONIsValidAndScoped(t *testing.T) {
	r := &ShopReconciler{}
	shop := testShop()

	rendered, err := r.dashboardJSON(shop)
	if err != nil {
		t.Fatalf("dashboardJSON returned error: %v", err)
	}

	var parsed map[string]any
	if err := json.Unmarshal([]byte(rendered), &parsed); err != nil {
		t.Fatalf("dashboardJSON did not produce valid JSON: %v\n%s", err, rendered)
	}

	if !strings.Contains(rendered, `namespace=\"shop-acme-ns\"`) {
		t.Errorf("dashboard JSON does not scope queries to shop namespace: %s", rendered)
	}
	if !strings.Contains(rendered, "shop-acme") {
		t.Errorf("dashboard JSON missing OTel service name shop-acme: %s", rendered)
	}

	panels, ok := parsed["panels"].([]any)
	if !ok || len(panels) == 0 {
		t.Fatalf("dashboard JSON has no panels: %#v", parsed["panels"])
	}
}

func TestDashboardJSONEscapesDisplayName(t *testing.T) {
	r := &ShopReconciler{}
	shop := testShop()
	shop.Spec.Name = `Foo "Bar" \Baz\`

	rendered, err := r.dashboardJSON(shop)
	if err != nil {
		t.Fatalf("dashboardJSON returned error: %v", err)
	}

	var parsed map[string]any
	if err := json.Unmarshal([]byte(rendered), &parsed); err != nil {
		t.Fatalf("dashboardJSON with quotes in display name did not produce valid JSON: %v\n%s", err, rendered)
	}
	if want := `Shop: Foo "Bar" \Baz\`; parsed["title"] != want {
		t.Errorf("title = %q, want %q", parsed["title"], want)
	}
}
