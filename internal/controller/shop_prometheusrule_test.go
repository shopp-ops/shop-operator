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
	"regexp"
	"strings"
	"testing"
)

// prometheusLabelNameRE is Prometheus's own label-name grammar
// ([a-zA-Z_][a-zA-Z0-9_]*) — dots and slashes (valid in Kubernetes object
// labels) are rejected outright by the PrometheusRule admission webhook.
var prometheusLabelNameRE = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_]*$`)

func TestDesiredPrometheusRuleIdentity(t *testing.T) {
	r := &ShopReconciler{}
	shop := testShop()
	pr := r.desiredPrometheusRule(shop)

	if gvk := pr.GroupVersionKind(); gvk != prometheusRuleGVK {
		t.Errorf("GVK = %v, want %v", gvk, prometheusRuleGVK)
	}
	if want := "acme-alerts"; pr.GetName() != want {
		t.Errorf("name = %q, want %q", pr.GetName(), want)
	}
	if pr.GetNamespace() != shop.Namespace {
		t.Errorf("namespace = %q, want %q", pr.GetNamespace(), shop.Namespace)
	}
}

func TestPrometheusRuleSpecHasThreeAlertsScopedToNamespace(t *testing.T) {
	r := &ShopReconciler{}
	shop := testShop()

	spec := r.prometheusRuleSpec(shop)
	groups, ok := spec["groups"].([]any)
	if !ok || len(groups) != 1 {
		t.Fatalf("spec.groups = %#v, want one group", spec["groups"])
	}
	group := groups[0].(map[string]any)
	rules, ok := group["rules"].([]any)
	if !ok || len(rules) != 3 {
		t.Fatalf("group.rules = %#v, want three rules", group["rules"])
	}

	wantAlerts := map[string]bool{"ShopHighErrorRate": false, "ShopHighLatency": false, "ShopPodDown": false}
	for _, raw := range rules {
		rule := raw.(map[string]any)
		name, _ := rule["alert"].(string)
		if _, known := wantAlerts[name]; !known {
			t.Errorf("unexpected alert name %q", name)
			continue
		}
		wantAlerts[name] = true

		expr, _ := rule["expr"].(string)
		if !strings.Contains(expr, shop.Namespace) {
			t.Errorf("alert %s expr does not reference shop namespace: %s", name, expr)
		}

		// Aggregated exprs (sum/histogram_quantile) must preserve the
		// `namespace` label via `by (namespace)` — dropping it would break
		// AlertmanagerConfig routing (see prometheusRuleSpec doc comment).
		if strings.Contains(expr, "sum(") && !strings.Contains(expr, "namespace)") {
			t.Errorf("alert %s aggregates without preserving the namespace label: %s", name, expr)
		}

		labels, ok := rule["labels"].(map[string]any)
		if !ok || labels["shop"] != shop.Name {
			t.Errorf("alert %s labels = %#v, want shop=%q", name, labels, shop.Name)
		}
		for key := range labels {
			if !prometheusLabelNameRE.MatchString(key) {
				t.Errorf("alert %s has invalid Prometheus label name %q (must match %s)", name, key, prometheusLabelNameRE.String())
			}
		}
	}
	for alert, seen := range wantAlerts {
		if !seen {
			t.Errorf("missing alert %s", alert)
		}
	}
}
