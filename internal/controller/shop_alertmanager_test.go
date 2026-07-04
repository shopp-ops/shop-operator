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
)

func TestDesiredAlertmanagerConfigIdentity(t *testing.T) {
	r := &ShopReconciler{}
	shop := testShop()
	ac := r.desiredAlertmanagerConfig(shop)

	if gvk := ac.GroupVersionKind(); gvk != alertmanagerConfigGVK {
		t.Errorf("GVK = %v, want %v", gvk, alertmanagerConfigGVK)
	}
	if want := "acme-alerts"; ac.GetName() != want {
		t.Errorf("name = %q, want %q", ac.GetName(), want)
	}
	if ac.GetNamespace() != shop.Namespace {
		t.Errorf("namespace = %q, want %q", ac.GetNamespace(), shop.Namespace)
	}
}

func TestAlertmanagerConfigSpecRoutesNamespaceToDiscordSecret(t *testing.T) {
	r := &ShopReconciler{}
	shop := testShop()
	secretName := "discord-acme-alerts"

	spec := r.alertmanagerConfigSpec(shop, secretName)

	route, ok := spec["route"].(map[string]any)
	if !ok {
		t.Fatalf("spec.route missing or wrong type: %#v", spec["route"])
	}
	if route["receiver"] != "discord" {
		t.Errorf("route.receiver = %v, want discord", route["receiver"])
	}

	matchers, ok := route["matchers"].([]any)
	if !ok || len(matchers) != 1 {
		t.Fatalf("route.matchers = %#v, want one matcher", route["matchers"])
	}
	m := matchers[0].(map[string]any)
	if m["name"] != "namespace" || m["value"] != shop.Namespace {
		t.Errorf("matcher = %#v, want namespace=%q", m, shop.Namespace)
	}

	receivers, ok := spec["receivers"].([]any)
	if !ok || len(receivers) != 1 {
		t.Fatalf("spec.receivers = %#v, want one receiver", spec["receivers"])
	}
	recv := receivers[0].(map[string]any)
	if recv["name"] != "discord" {
		t.Errorf("receiver.name = %v, want discord", recv["name"])
	}
	discordConfigs, ok := recv["discordConfigs"].([]any)
	if !ok || len(discordConfigs) != 1 {
		t.Fatalf("receiver.discordConfigs = %#v, want one config", recv["discordConfigs"])
	}
	apiURL := discordConfigs[0].(map[string]any)["apiURL"].(map[string]any)
	if apiURL["name"] != secretName || apiURL["key"] != "webhook-url" {
		t.Errorf("apiURL = %#v, want {name: %q, key: webhook-url}", apiURL, secretName)
	}
}
