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
	"net/http"
	"time"

	corev1 "k8s.io/api/core/v1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	shopopsv1 "github.com/shopp-ops/shop-operator/api/v1"
)

// DiscordChannelReconciler reconciles a DiscordChannel object
type DiscordChannelReconciler struct {
	client.Client
	Scheme     *runtime.Scheme
	HTTPCliend *http.Client
}

// +kubebuilder:rbac:groups=shopops.com,resources=discordchannels,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=shopops.com,resources=discordchannels/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=shopops.com,resources=discordchannels/finalizers,verbs=update

// Reconcile is part of the main kubernetes reconciliation loop which aims to
// move the current state of the cluster closer to the desired state.
// TODO(user): Modify the Reconcile function to compare the state specified by
// the DiscordChannel object against the actual cluster state, and then
// perform operations to make the cluster state reflect the state specified by
// the user.
//
// For more details, check Reconcile and its Result here:
// - https://pkg.go.dev/sigs.k8s.io/controller-runtime@v0.23.3/pkg/reconcile
func (r *DiscordChannelReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := logf.FromContext(ctx)

	dc := &shopopsv1.DiscordChannel{}
	if err := r.Get(ctx, req.NamespacedName, dc); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	if err := r.validateWebhook(dc.Spec.WebHookURL); err != nil {
		logger.Error(err, "invalid webhook URL")
		return ctrl.Result{}, r.setCondition(ctx, dc, metav1.ConditionFalse, "WebHookInvalid", err.Error())
	}

	if err := r.reconcileSecret(ctx, dc); err != nil {
		logger.Error(err, "failed to reconcile secret")
		return ctrl.Result{}, r.setCondition(ctx, dc, metav1.ConditionFalse, "Secret Failed", err.Error())
	}

	return ctrl.Result{}, r.setCondition(ctx, dc, metav1.ConditionTrue, "WebhookValidated", "webhook validated and secret created")
}

func (r *DiscordChannelReconciler) validateWebhook(webHookUrl string) error {
	httpClient := r.HTTPCliend
	if httpClient == nil {
		httpClient = &http.Client{Timeout: time.Second * 10}
	}

	resp, err := httpClient.Get(webHookUrl)
	if err != nil {
		return fmt.Errorf("cannot reach Discord API: %w", err)
	}

	defer func() {
		_ = resp.Body.Close()
	}()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("discord API returned status code %d", resp.StatusCode)
	}
	return nil
}

func (r *DiscordChannelReconciler) reconcileSecret(ctx context.Context, dc *shopopsv1.DiscordChannel) error {
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      fmt.Sprintf("discord-%s", dc.Name),
			Namespace: dc.Namespace,
		},
	}

	_, err := controllerutil.CreateOrUpdate(ctx, r.Client, secret, func() error {
		secret.StringData = map[string]string{
			"webhook_url": dc.Spec.WebHookURL,
		}
		return controllerutil.SetControllerReference(dc, secret, r.Scheme)
	})
	return err
}

func (r *DiscordChannelReconciler) setCondition(ctx context.Context, dc *shopopsv1.DiscordChannel, status metav1.ConditionStatus, reason, message string) error {
	condition := metav1.Condition{
		Type:               "Ready",
		Status:             status,
		Reason:             reason,
		Message:            message,
		LastTransitionTime: metav1.Now(),
	}
	apimeta.SetStatusCondition(&dc.Status.Conditions, condition)
	return r.Status().Update(ctx, dc)
}

// SetupWithManager sets up the controller with the Manager.
func (r *DiscordChannelReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&shopopsv1.DiscordChannel{}).
		Named("discordchannel").
		Complete(r)
}
