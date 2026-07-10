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
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"text/template"

	shopopsv1 "github.com/shopp-ops/shop-operator/api/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

func (r *ShopReconciler) dashboardConfigMapName(shop *shopopsv1.Shop) string {
	return fmt.Sprintf("%s-dashboard", shop.Name)
}

// desiredDashboardConfigMap returns an empty ConfigMap with name/namespace set.
func (r *ShopReconciler) desiredDashboardConfigMap(shop *shopopsv1.Shop) *corev1.ConfigMap {
	return &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      r.dashboardConfigMapName(shop),
			Namespace: shop.Namespace,
		},
	}
}

// dashboardData holds the template values substituted into dashboardJSONTemplate.
// Namespace/ShopName/OtelService/UID are all derived from shop.Name, a
// DNS-1123 k8s object name (safe to inline into JSON/PromQL without
// escaping). TitleJSON is the one field sourced from the user-facing
// ShopSpec.Name display string, which may contain arbitrary characters
// (quotes, backslashes) — it is pre-encoded via json.Marshal, including its
// surrounding quotes, so the template can splice it in raw.
type dashboardData struct {
	UID         string
	TitleJSON   string
	Namespace   string
	ShopName    string
	OtelService string
}

// dashboardJSON renders the per-shop Grafana dashboard: HTTP request volume
// and success/error split, p95 latency, CPU/RAM/FS/network per pod (spec
// §4.1's per-app metrics), plus Loki-derived unique visitors / 404s and
// nginx-derived traffic volume (A6). Values are baked in as literals at
// generation time — this is one ConfigMap per shop, not a templated
// dashboard shared across shops via a Grafana variable.
func (r *ShopReconciler) dashboardJSON(shop *shopopsv1.Shop) (string, error) {
	titleJSON, err := json.Marshal(fmt.Sprintf("Shop: %s", r.displayName(shop)))
	if err != nil {
		return "", err
	}

	data := dashboardData{
		UID:         fmt.Sprintf("shop-%s", shop.Name),
		TitleJSON:   string(titleJSON),
		Namespace:   shop.Namespace,
		ShopName:    shop.Name,
		OtelService: fmt.Sprintf("shop-%s", shop.Name),
	}

	var buf bytes.Buffer
	if err := dashboardJSONTemplate.Execute(&buf, data); err != nil {
		return "", err
	}
	return buf.String(), nil
}

// reconcileDashboard emits the per-shop Grafana dashboard ConfigMap. Labeled
// grafana_dashboard=1 so the kube-prometheus-stack Grafana sidecar (configured
// with searchNamespace: ALL in kube-state) auto-discovers it regardless of
// which namespace the shop lives in.
func (r *ShopReconciler) reconcileDashboard(ctx context.Context, shop *shopopsv1.Shop) error {
	rendered, err := r.dashboardJSON(shop)
	if err != nil {
		return err
	}

	cm := r.desiredDashboardConfigMap(shop)
	_, err = controllerutil.CreateOrUpdate(ctx, r.Client, cm, func() error {
		if err := controllerutil.SetControllerReference(shop, cm, r.Scheme); err != nil {
			return err
		}

		labels := cm.GetLabels()
		if labels == nil {
			labels = map[string]string{}
		}
		maps.Copy(labels, r.labelsForShop(shop))
		labels["grafana_dashboard"] = "1"
		cm.SetLabels(labels)

		cm.Data = map[string]string{
			"dashboard.json": rendered,
		}
		return nil
	})
	return err
}

var dashboardJSONTemplate = template.Must(template.New("dashboard").Parse(`{
  "uid": "{{.UID}}",
  "title": {{.TitleJSON}},
  "tags": ["shopops", "per-shop"],
  "timezone": "browser",
  "schemaVersion": 39,
  "refresh": "30s",
  "time": { "from": "now-24h", "to": "now" },
  "panels": [
    {
      "id": 1, "title": "Total HTTP Requests (24h)", "type": "stat",
      "datasource": {"type": "prometheus"},
      "gridPos": {"h": 4, "w": 6, "x": 0, "y": 0},
      "fieldConfig": {"defaults": {"decimals": 0}},
      "targets": [{"expr": "sum(increase(http_requests_total{namespace=\"{{.Namespace}}\"}[24h])) or vector(0)", "legendFormat": "requests"}]
    },
    {
      "id": 2, "title": "Successful 2xx/3xx (24h)", "type": "stat",
      "datasource": {"type": "prometheus"},
      "gridPos": {"h": 4, "w": 6, "x": 6, "y": 0},
      "fieldConfig": {"defaults": {"decimals": 0}},
      "targets": [{"expr": "sum(increase(http_requests_total{namespace=\"{{.Namespace}}\",status=~\"2..|3..\"}[24h])) or vector(0)", "legendFormat": "2xx/3xx"}]
    },
    {
      "id": 3, "title": "Failed 4xx/5xx (24h)", "type": "stat",
      "datasource": {"type": "prometheus"},
      "gridPos": {"h": 4, "w": 6, "x": 12, "y": 0},
      "fieldConfig": {"defaults": {"decimals": 0}},
      "targets": [{"expr": "sum(increase(http_requests_total{namespace=\"{{.Namespace}}\",status=~\"4..|5..\"}[24h])) or vector(0)", "legendFormat": "4xx/5xx"}]
    },
    {
      "id": 4, "title": "p95 Latency", "type": "stat",
      "datasource": {"type": "prometheus"},
      "gridPos": {"h": 4, "w": 6, "x": 18, "y": 0},
      "fieldConfig": {"defaults": {"unit": "s"}},
      "targets": [{"expr": "histogram_quantile(0.95, sum(rate(http_request_duration_seconds_bucket{namespace=\"{{.Namespace}}\"}[5m])) by (le))", "legendFormat": "p95"}]
    },
    {
      "id": 5, "title": "Request Rate by Route/Status", "type": "timeseries",
      "datasource": {"type": "prometheus"},
      "gridPos": {"h": 8, "w": 12, "x": 0, "y": 4},
      "targets": [{"expr": "sum(rate(http_requests_total{namespace=\"{{.Namespace}}\"}[5m])) by (route, status)", "legendFormat": "{{"{{"}}route{{"}}"}} {{"{{"}}status{{"}}"}}"}]
    },
    {
      "id": 6, "title": "Latency (p50/p95/p99)", "type": "timeseries",
      "datasource": {"type": "prometheus"},
      "gridPos": {"h": 8, "w": 12, "x": 12, "y": 4},
      "fieldConfig": {"defaults": {"unit": "s"}},
      "targets": [
        {"expr": "histogram_quantile(0.50, sum(rate(http_request_duration_seconds_bucket{namespace=\"{{.Namespace}}\"}[5m])) by (le))", "legendFormat": "p50"},
        {"expr": "histogram_quantile(0.95, sum(rate(http_request_duration_seconds_bucket{namespace=\"{{.Namespace}}\"}[5m])) by (le))", "legendFormat": "p95"},
        {"expr": "histogram_quantile(0.99, sum(rate(http_request_duration_seconds_bucket{namespace=\"{{.Namespace}}\"}[5m])) by (le))", "legendFormat": "p99"}
      ]
    },
    {
      "id": 7, "title": "CPU Usage by Pod", "type": "timeseries",
      "datasource": {"type": "prometheus"},
      "gridPos": {"h": 8, "w": 12, "x": 0, "y": 12},
      "fieldConfig": {"defaults": {"unit": "short"}},
      "targets": [{"expr": "sum(rate(container_cpu_usage_seconds_total{namespace=\"{{.Namespace}}\",container!=\"\"}[5m])) by (pod)", "legendFormat": "{{"{{"}}pod{{"}}"}}"}]
    },
    {
      "id": 8, "title": "Memory Usage by Pod", "type": "timeseries",
      "datasource": {"type": "prometheus"},
      "gridPos": {"h": 8, "w": 12, "x": 12, "y": 12},
      "fieldConfig": {"defaults": {"unit": "bytes"}},
      "targets": [{"expr": "sum(container_memory_working_set_bytes{namespace=\"{{.Namespace}}\",container!=\"\"}) by (pod)", "legendFormat": "{{"{{"}}pod{{"}}"}}"}]
    },
    {
      "id": 9, "title": "Filesystem Usage by Pod", "type": "timeseries",
      "datasource": {"type": "prometheus"},
      "gridPos": {"h": 8, "w": 12, "x": 0, "y": 20},
      "fieldConfig": {"defaults": {"unit": "bytes"}},
      "targets": [{"expr": "sum(container_fs_usage_bytes{namespace=\"{{.Namespace}}\",container!=\"\"}) by (pod)", "legendFormat": "{{"{{"}}pod{{"}}"}}"}]
    },
    {
      "id": 10, "title": "Network I/O by Pod", "type": "timeseries",
      "datasource": {"type": "prometheus"},
      "gridPos": {"h": 8, "w": 12, "x": 12, "y": 20},
      "fieldConfig": {"defaults": {"unit": "Bps"}},
      "targets": [
        {"expr": "sum(rate(container_network_receive_bytes_total{namespace=\"{{.Namespace}}\"}[5m])) by (pod)", "legendFormat": "{{"{{"}}pod{{"}}"}} rx"},
        {"expr": "sum(rate(container_network_transmit_bytes_total{namespace=\"{{.Namespace}}\"}[5m])) by (pod)", "legendFormat": "{{"{{"}}pod{{"}}"}} tx"}
      ]
    },
    {
      "id": 11, "title": "Pod Status", "type": "table",
      "datasource": {"type": "prometheus"},
      "gridPos": {"h": 6, "w": 8, "x": 0, "y": 28},
      "targets": [{"expr": "kube_pod_status_phase{namespace=\"{{.Namespace}}\"} == 1", "format": "table", "instant": true}]
    },
    {
      "id": 12, "title": "Total Traffic (GB, 24h, edge)", "type": "stat",
      "datasource": {"type": "prometheus"},
      "gridPos": {"h": 6, "w": 8, "x": 8, "y": 28},
      "fieldConfig": {"defaults": {"unit": "decgbytes"}},
      "targets": [{"expr": "sum(increase(nginx_ingress_controller_response_size_sum{exported_namespace=\"{{.Namespace}}\"}[24h])) / 1e9 or vector(0)", "legendFormat": "GB"}]
    },
    {
      "id": 13, "title": "Unique Visitors (24h)", "type": "stat",
      "datasource": {"type": "loki", "uid": "loki"},
      "gridPos": {"h": 6, "w": 8, "x": 16, "y": 28},
      "targets": [{"expr": "count(count by (req_ip, req_userAgent) (count_over_time({namespace=\"{{.Namespace}}\"} | json | req_ip != \"\" [24h]))) or vector(0)"}]
    },
    {
      "id": 14, "title": "Top 404 Endpoints (24h)", "type": "table",
      "datasource": {"type": "loki", "uid": "loki"},
      "gridPos": {"h": 8, "w": 12, "x": 0, "y": 34},
      "targets": [{"expr": "topk(10, sum by (req_url) (count_over_time({namespace=\"{{.Namespace}}\"} | json | res_statusCode = \"404\" [24h])))", "format": "table"}]
    },
    {
      "id": 15, "title": "Traces", "type": "text",
      "gridPos": {"h": 8, "w": 12, "x": 12, "y": 34},
      "options": {
        "mode": "markdown",
        "content": "Open **Explore -> Tempo** and search by service name '{{.OtelService}}' to view request traces for this shop's API."
      }
    }
  ]
}
`))
