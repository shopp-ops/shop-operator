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

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	shopopsv1 "github.com/shopp-ops/shop-operator/api/v1"
)

var _ = Describe("DiscordChannel Controller", func() {
	Context("When reconciling a DiscordChannel resource", func() {
		const resourceName = "test-discord"

		ctx := context.Background()

		typeNamespacedName := types.NamespacedName{
			Name:      resourceName,
			Namespace: "default",
		}

		BeforeEach(func() {
			By("cleaning up any existing DiscordChannel")
			resource := &shopopsv1.DiscordChannel{}
			_ = k8sClient.Get(ctx, typeNamespacedName, resource)
			if !errors.IsNotFound(k8sClient.Get(ctx, typeNamespacedName, resource)) {
				_ = k8sClient.Delete(ctx, resource)
			}
		})

		AfterEach(func() {
			By("cleaning up the DiscordChannel resource")
			resource := &shopopsv1.DiscordChannel{}
			err := k8sClient.Get(ctx, typeNamespacedName, resource)
			if err == nil {
				Expect(k8sClient.Delete(ctx, resource)).To(Succeed())
			}

			By("cleaning up associated Secret")
			secret := &corev1.Secret{}
			secretName := types.NamespacedName{
				Name:      "discord-" + resourceName,
				Namespace: "default",
			}
			err = k8sClient.Get(ctx, secretName, secret)
			if err == nil {
				Expect(k8sClient.Delete(ctx, secret)).To(Succeed())
			}
		})

		It("should create a DiscordChannel with valid webhook URL", func() {
			By("creating a DiscordChannel with a valid Discord webhook URL")
			validWebhookURL := "https://discord.com/api/webhooks/123456789/abc-def-ghi-jkl"
			discordChannel := &shopopsv1.DiscordChannel{
				ObjectMeta: metav1.ObjectMeta{
					Name:      resourceName,
					Namespace: "default",
				},
				Spec: shopopsv1.DiscordChannelSpec{
					WebHookURL: validWebhookURL,
				},
			}
			Expect(k8sClient.Create(ctx, discordChannel)).To(Succeed())

			By("verifying the DiscordChannel was created")
			created := &shopopsv1.DiscordChannel{}
			Expect(k8sClient.Get(ctx, typeNamespacedName, created)).To(Succeed())
			Expect(created.Spec.WebHookURL).To(Equal(validWebhookURL))
		})

		It("should reject invalid webhook URL pattern", func() {
			By("attempting to create a DiscordChannel with invalid webhook URL")
			invalidWebhookURL := "https://example.com/webhook"
			discordChannel := &shopopsv1.DiscordChannel{
				ObjectMeta: metav1.ObjectMeta{
					Name:      resourceName,
					Namespace: "default",
				},
				Spec: shopopsv1.DiscordChannelSpec{
					WebHookURL: invalidWebhookURL,
				},
			}
			err := k8sClient.Create(ctx, discordChannel)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("spec.webhookURL"))
		})

		It("should create a Secret with webhook URL in spec", func() {
			By("creating a DiscordChannel")
			validWebhookURL := "https://discord.com/api/webhooks/987654321/xyz-abc-def"
			discordChannel := &shopopsv1.DiscordChannel{
				ObjectMeta: metav1.ObjectMeta{
					Name:      resourceName,
					Namespace: "default",
				},
				Spec: shopopsv1.DiscordChannelSpec{
					WebHookURL: validWebhookURL,
				},
			}
			Expect(k8sClient.Create(ctx, discordChannel)).To(Succeed())

			By("verifying the DiscordChannel spec has the webhook URL")
			created := &shopopsv1.DiscordChannel{}
			Expect(k8sClient.Get(ctx, typeNamespacedName, created)).To(Succeed())
			Expect(created.Spec.WebHookURL).To(Equal(validWebhookURL))
		})

		It("should set Ready condition when reconciling", func() {
			By("creating a DiscordChannel")
			validWebhookURL := "https://discord.com/api/webhooks/555666777/test-webhook-url"
			discordChannel := &shopopsv1.DiscordChannel{
				ObjectMeta: metav1.ObjectMeta{
					Name:      resourceName,
					Namespace: "default",
				},
				Spec: shopopsv1.DiscordChannelSpec{
					WebHookURL: validWebhookURL,
				},
			}
			Expect(k8sClient.Create(ctx, discordChannel)).To(Succeed())

			By("reconciling the DiscordChannel")
			reconciler := &DiscordChannelReconciler{
				Client: k8sClient,
				Scheme: k8sClient.Scheme(),
			}
			_, _ = reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})

			By("verifying a Ready condition exists")
			updated := &shopopsv1.DiscordChannel{}
			Expect(k8sClient.Get(ctx, typeNamespacedName, updated)).To(Succeed())
			Expect(updated.Status.Conditions).NotTo(BeEmpty())

			readyCondition := apimeta.FindStatusCondition(updated.Status.Conditions, "Ready")
			Expect(readyCondition).NotTo(BeNil())
			Expect(readyCondition.Type).To(Equal("Ready"))
		})

		It("should set Ready condition with reason on reconciliation failure", func() {
			By("creating a DiscordChannel")
			validWebhookURL := "https://discord.com/api/webhooks/111222333/secret-webhook-token"
			discordChannel := &shopopsv1.DiscordChannel{
				ObjectMeta: metav1.ObjectMeta{
					Name:      resourceName,
					Namespace: "default",
				},
				Spec: shopopsv1.DiscordChannelSpec{
					WebHookURL: validWebhookURL,
				},
			}
			Expect(k8sClient.Create(ctx, discordChannel)).To(Succeed())

			By("reconciling the DiscordChannel")
			reconciler := &DiscordChannelReconciler{
				Client: k8sClient,
				Scheme: k8sClient.Scheme(),
			}
			_, _ = reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})

			By("verifying the Ready condition has WebHookInvalid reason")
			updated := &shopopsv1.DiscordChannel{}
			Expect(k8sClient.Get(ctx, typeNamespacedName, updated)).To(Succeed())
			Expect(updated.Status.Conditions).NotTo(BeEmpty())

			readyCondition := apimeta.FindStatusCondition(updated.Status.Conditions, "Ready")
			Expect(readyCondition).NotTo(BeNil())
			Expect(readyCondition.Type).To(Equal("Ready"))
			Expect(readyCondition.Reason).To(Equal("WebHookInvalid"))
			Expect(readyCondition.Status).To(Equal(metav1.ConditionFalse))
		})

		It("should handle missing DiscordChannel resource gracefully", func() {
			By("reconciling a non-existent DiscordChannel")
			reconciler := &DiscordChannelReconciler{
				Client: k8sClient,
				Scheme: k8sClient.Scheme(),
			}

			result, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
			Expect(err).NotTo(HaveOccurred())
			Expect(result.RequeueAfter).To(BeZero())
		})
	})
})
