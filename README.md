# shop-operator
A custom Kubernetes Operator that manages the lifecycle of Shop deployments, databases, and Discord notification channels.

For each Shop, the controller also emits a `ServiceMonitor`, `AlertmanagerConfig`, `PrometheusRule` (5xx rate, latency, pod down), and a Grafana dashboard `ConfigMap` — all owned by the Shop CR. See `kube-state`'s README for how to access the resulting dashboards and alerts.
