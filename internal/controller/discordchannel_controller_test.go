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
	"fmt"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/bwmarrin/discordgo"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	shopopsv1 "github.com/shopp-ops/shop-operator/api/v1"
)

// fakeDiscord is an in-memory implementation of DiscordAPI so the controller can
// be exercised with no live Discord server. It records how many times each
// mutating call was made, to assert idempotency.
type fakeDiscord struct {
	channels           map[string]*discordgo.Channel
	webhooks           map[string][]*discordgo.Webhook
	createChannelCalls int
	createWebhookCalls int
	executeCalls       int
	deletedChannelIDs  []string
}

func newFakeDiscord() *fakeDiscord {
	return &fakeDiscord{
		channels: map[string]*discordgo.Channel{},
		webhooks: map[string][]*discordgo.Webhook{},
	}
}

func (f *fakeDiscord) Channel(channelID string, _ ...discordgo.RequestOption) (*discordgo.Channel, error) {
	if ch, ok := f.channels[channelID]; ok {
		return ch, nil
	}
	return nil, &discordgo.RESTError{Message: &discordgo.APIErrorMessage{Code: discordgo.ErrCodeUnknownChannel}}
}

func (f *fakeDiscord) GuildChannels(_ string, _ ...discordgo.RequestOption) ([]*discordgo.Channel, error) {
	out := make([]*discordgo.Channel, 0, len(f.channels))
	for _, ch := range f.channels {
		out = append(out, ch)
	}
	return out, nil
}

func (f *fakeDiscord) GuildChannelCreate(_, name string, ctype discordgo.ChannelType, _ ...discordgo.RequestOption) (*discordgo.Channel, error) {
	f.createChannelCalls++
	id := fmt.Sprintf("chan-%d", len(f.channels)+1)
	ch := &discordgo.Channel{ID: id, Name: name, Type: ctype}
	f.channels[id] = ch
	return ch, nil
}

func (f *fakeDiscord) ChannelWebhooks(channelID string, _ ...discordgo.RequestOption) ([]*discordgo.Webhook, error) {
	return f.webhooks[channelID], nil
}

func (f *fakeDiscord) WebhookCreate(channelID, name, _ string, _ ...discordgo.RequestOption) (*discordgo.Webhook, error) {
	f.createWebhookCalls++
	h := &discordgo.Webhook{ID: fmt.Sprintf("hook-%s", channelID), Token: "tok", ChannelID: channelID, Name: name}
	f.webhooks[channelID] = append(f.webhooks[channelID], h)
	return h, nil
}

func (f *fakeDiscord) WebhookExecute(_, _ string, _ bool, _ *discordgo.WebhookParams, _ ...discordgo.RequestOption) (*discordgo.Message, error) {
	f.executeCalls++
	return &discordgo.Message{}, nil
}

func (f *fakeDiscord) ChannelDelete(channelID string, _ ...discordgo.RequestOption) (*discordgo.Channel, error) {
	f.deletedChannelIDs = append(f.deletedChannelIDs, channelID)
	delete(f.channels, channelID)
	return &discordgo.Channel{ID: channelID}, nil
}

var _ = Describe("DiscordChannel Controller", func() {
	const (
		channelCRName = "acme-x1y2-alerts"
		shopName      = "acme-x1y2"
	)

	var (
		fake       *fakeDiscord
		reconciler *DiscordChannelReconciler
		nn         types.NamespacedName
	)

	// reconcileToReady drives the reconciler until the finalizer is added and the
	// channel is provisioned (the first reconcile only adds the finalizer).
	reconcileToReady := func() {
		for i := 0; i < 2; i++ {
			_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: nn})
			Expect(err).NotTo(HaveOccurred())
		}
	}

	BeforeEach(func() {
		fake = newFakeDiscord()
		reconciler = &DiscordChannelReconciler{
			Client:         k8sClient,
			Scheme:         k8sClient.Scheme(),
			DiscordSession: fake,
			GuildID:        "guild-1",
		}
		nn = types.NamespacedName{Name: channelCRName, Namespace: "default"}

		Expect(k8sClient.Create(ctx, &shopopsv1.DiscordChannel{
			ObjectMeta: metav1.ObjectMeta{Name: channelCRName, Namespace: "default"},
			Spec:       shopopsv1.DiscordChannelSpec{ShopName: shopName},
		})).To(Succeed())
	})

	AfterEach(func() {
		dc := &shopopsv1.DiscordChannel{ObjectMeta: metav1.ObjectMeta{Name: channelCRName, Namespace: "default"}}
		_ = k8sClient.Delete(ctx, dc)
		// Drain the finalizer so the object is actually removed between specs.
		_, _ = reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: nn})
		_ = k8sClient.Delete(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "discord-" + channelCRName, Namespace: "default"}})
	})

	It("creates a channel and webhook secret, and reports Ready", func() {
		reconcileToReady()

		Expect(fake.createChannelCalls).To(Equal(1))
		Expect(fake.createWebhookCalls).To(Equal(1))
		Expect(fake.executeCalls).To(Equal(1)) // creation notification, once

		By("naming the Discord channel after the shop (no prefix, no hash)")
		var created *discordgo.Channel
		for _, ch := range fake.channels {
			created = ch
		}
		Expect(created).NotTo(BeNil())
		Expect(created.Name).To(Equal(shopName))

		By("writing the webhook URL into the discord-<name> Secret")
		secret := &corev1.Secret{}
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: "discord-" + channelCRName, Namespace: "default"}, secret)).To(Succeed())
		Expect(secret.Data).To(HaveKey("webhook-url"))
		Expect(string(secret.Data["webhook-url"])).To(ContainSubstring("discord.com/api/webhooks/"))

		By("recording the channel ID and a Ready condition")
		dc := &shopopsv1.DiscordChannel{}
		Expect(k8sClient.Get(ctx, nn, dc)).To(Succeed())
		Expect(dc.Status.ChannelID).NotTo(BeEmpty())
		ready := apimeta.FindStatusCondition(dc.Status.Conditions, "Ready")
		Expect(ready).NotTo(BeNil())
		Expect(ready.Status).To(Equal(metav1.ConditionTrue))
	})

	It("is idempotent: repeated reconciles do not recreate the channel", func() {
		reconcileToReady()
		Expect(fake.createChannelCalls).To(Equal(1))

		for i := 0; i < 3; i++ {
			_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: nn})
			Expect(err).NotTo(HaveOccurred())
		}

		Expect(fake.createChannelCalls).To(Equal(1))
		Expect(fake.createWebhookCalls).To(Equal(1))
		Expect(fake.executeCalls).To(Equal(1)) // no repeat notification
	})

	It("deletes the Discord channel on deletion and removes the finalizer", func() {
		reconcileToReady()
		dc := &shopopsv1.DiscordChannel{}
		Expect(k8sClient.Get(ctx, nn, dc)).To(Succeed())
		channelID := dc.Status.ChannelID
		Expect(channelID).NotTo(BeEmpty())

		Expect(k8sClient.Delete(ctx, dc)).To(Succeed())
		_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: nn})
		Expect(err).NotTo(HaveOccurred())

		Expect(fake.deletedChannelIDs).To(ContainElement(channelID))

		err = k8sClient.Get(ctx, nn, dc)
		Expect(errors.IsNotFound(err)).To(BeTrue())
	})
})
