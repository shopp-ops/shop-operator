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
	"context"
	"fmt"

	shopopsv1 "github.com/shopp-ops/shop-operator/api/v1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

func (r *ShopReconciler) prometheusRuleName(shop *shopopsv1.Shop) string {
	return fmt.Sprintf("%s-alerts", shop.Name)
}

// desiredPrometheusRule returns an empty PrometheusRule with GVK/name/namespace set.
func (r *ShopReconciler) desiredPrometheusRule(shop *shopopsv1.Shop) *unstructured.Unstructured {
	pr := &unstructured.Unstructured{}
	pr.SetGroupVersionKind(prometheusRuleGVK)
	pr.SetName(r.prometheusRuleName(shop))
	pr.SetNamespace(shop.Namespace)
	return pr
}

// prometheusRuleSpec defines high-5xx-rate, high-latency, and pod-down alerts
// scoped to the shop. The rate/latency exprs explicitly aggregate `by
// (namespace)` — without it, sum()/histogram_quantile() would drop the
// `namespace` label entirely, and the shop's AlertmanagerConfig (which routes
// on a `namespace` matcher, see alertmanagerConfigSpec) would never match the
// resulting ALERTS series.
func (r *ShopReconciler) prometheusRuleSpec(shop *shopopsv1.Shop) map[string]any {
	ns := shop.Namespace
	labels := map[string]any{
		"severity": "warning",
		// Prometheus label names must match [a-zA-Z_][a-zA-Z0-9_]* — unlike
		// Kubernetes object labels (used elsewhere in this package as
		// "shopops.com/shop"), dots and slashes are rejected outright by the
		// PrometheusRule admission webhook ("invalid label name").
		"shop": shop.Name,
	}

	return map[string]any{
		"groups": []any{
			map[string]any{
				"name": fmt.Sprintf("%s.rules", shop.Name),
				"rules": []any{
					map[string]any{
						"alert": "ShopHighErrorRate",
						"expr": fmt.Sprintf(
							`sum(rate(http_requests_total{namespace=%q,status=~"5.."}[5m])) by (namespace) / `+
								`sum(rate(http_requests_total{namespace=%q}[5m])) by (namespace) > 0.05`,
							ns, ns,
						),
						"for":    "5m",
						"labels": labels,
						"annotations": map[string]any{
							"summary":     fmt.Sprintf("High 5xx rate for shop %s", shop.Name),
							"description": "More than 5% of requests have returned a 5xx status over the last 5m.",
						},
					},
					map[string]any{
						"alert": "ShopHighLatency",
						"expr": fmt.Sprintf(
							`histogram_quantile(0.95, sum(rate(http_request_duration_seconds_bucket{namespace=%q}[5m])) by (le, namespace)) > 1`,
							ns,
						),
						"for":    "5m",
						"labels": labels,
						"annotations": map[string]any{
							"summary":     fmt.Sprintf("High p95 latency for shop %s", shop.Name),
							"description": "p95 request latency has been above 1s for the last 5m.",
						},
					},
					map[string]any{
						"alert": "ShopPodDown",
						"expr": fmt.Sprintf(
							`kube_deployment_status_replicas_available{namespace=%q, deployment=~%q} == 0`,
							ns, fmt.Sprintf("%s-(api|web)", shop.Name),
						),
						"for":    "2m",
						"labels": labels,
						"annotations": map[string]any{
							"summary":     fmt.Sprintf("Shop %s has a deployment with zero available replicas", shop.Name),
							"description": "The api or web Deployment for this shop has had zero available replicas for 2m.",
						},
					},
				},
			},
		},
	}
}

// reconcilePrometheusRule emits the per-shop PrometheusRule. It is a no-op
// when the Prometheus-Operator CRDs are absent.
func (r *ShopReconciler) reconcilePrometheusRule(ctx context.Context, shop *shopopsv1.Shop) error {
	pr := r.desiredPrometheusRule(shop)
	_, err := controllerutil.CreateOrUpdate(ctx, r.Client, pr, func() error {
		if err := controllerutil.SetControllerReference(shop, pr, r.Scheme); err != nil {
			return err
		}
		pr.Object["spec"] = r.prometheusRuleSpec(shop)
		return nil
	})
	if err != nil {
		if apimeta.IsNoMatchError(err) {
			// Prometheus-Operator CRDs are not installed; skip without failing.
			return nil
		}
		return err
	}
	return nil
}
