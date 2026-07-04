package controller

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"

	corev1 "k8s.io/api/core/v1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	shopopsv1 "github.com/shopp-ops/shop-operator/api/v1"
	"github.com/shopp-ops/shop-operator/internal/utils"

	"github.com/bwmarrin/discordgo"
)

const discordChannelFinalizer = "shopops.com/discord-channel-finalizer"

// DiscordChannelReconciler reconciles a DiscordChannel object
type DiscordChannelReconciler struct {
	client.Client
	Scheme         *runtime.Scheme
	DiscordSession *discordgo.Session
	GuildID        string
	ChannelPrefix  string
}

// +kubebuilder:rbac:groups=shopops.com,resources=discordchannels,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=shopops.com,resources=discordchannels/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=shopops.com,resources=discordchannels/finalizers,verbs=update
// +kubebuilder:rbac:groups="",resources=secrets,verbs=get;list;watch;create;update;patch;delete

func (r *DiscordChannelReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	dc := &shopopsv1.DiscordChannel{}
	if err := r.Get(ctx, req.NamespacedName, dc); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	if !dc.DeletionTimestamp.IsZero() {
		return r.handleDeletion(ctx, dc)
	}

	if !controllerutil.ContainsFinalizer(dc, discordChannelFinalizer) {
		controllerutil.AddFinalizer(dc, discordChannelFinalizer)
		if err := r.Update(ctx, dc); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{Requeue: true}, nil
	}

	channelID := dc.Status.ChannelID
	isNewChannel := false

	hashVal := utils.ShortHash(dc.Namespace + "/" + dc.Spec.ShopName)

	channelName := r.ChannelPrefix + "-" + dc.Spec.ShopName + "-alerts-" + hashVal

	channelID, isNewChannel, err := r.ensureChannel(
		dc.Status.ChannelID,
		channelName,
	)
	if err != nil {
		log.Error(err, "failed to ensure Discord channel")
		return ctrl.Result{}, r.setCondition(
			ctx,
			dc,
			metav1.ConditionFalse,
			"ChannelCreateFailed",
			err.Error(),
		)
	}

	dc.Status.ChannelID = channelID

	if err := r.reconcileWebhookSecret(ctx, dc, dc.Status.ChannelID); err != nil {
		log.Error(err, "failed to reconcile webhook secret")
		_ = r.setCondition(ctx, dc, metav1.ConditionFalse, "WebhookFailed", err.Error())
		return ctrl.Result{}, err
	}

	if isNewChannel {
		webhookURL, err := r.getWebhookURL(ctx, dc)
		if err != nil {
			log.Error(err, "failed to get webhook URL for notification")
		} else {
			if err := r.sendDiscordMessage(webhookURL, fmt.Sprintf("Shop **%s** has been created!", dc.Spec.ShopName)); err != nil {
				log.Error(err, "failed to send creation notification")
			}
		}
	}

	return ctrl.Result{}, r.setCondition(ctx, dc, metav1.ConditionTrue, "ChannelReady", "Discord channel and webhook are ready")
}

func (r *DiscordChannelReconciler) reconcileWebhookSecret(ctx context.Context, dc *shopopsv1.DiscordChannel, channelID string) error {
	hooks, err := r.DiscordSession.ChannelWebhooks(channelID)
	if err != nil {
		return fmt.Errorf("failed to list webhooks: %w", err)
	}

	var webhookURL string
	if len(hooks) > 0 {
		h := hooks[0]
		webhookURL = fmt.Sprintf("https://discord.com/api/webhooks/%s/%s", h.ID, h.Token)
	} else {
		hook, err := r.DiscordSession.WebhookCreate(channelID, dc.Spec.ShopName, "")
		if err != nil {
			return fmt.Errorf("failed to create webhook: %w", err)
		}
		webhookURL = fmt.Sprintf("https://discord.com/api/webhooks/%s/%s", hook.ID, hook.Token)
	}

	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      fmt.Sprintf("discord-%s", dc.Name),
			Namespace: dc.Namespace,
		},
	}
	_, err = controllerutil.CreateOrUpdate(ctx, r.Client, secret, func() error {
		secret.StringData = map[string]string{
			"webhook-url": webhookURL,
		}
		return controllerutil.SetControllerReference(dc, secret, r.Scheme)
	})
	return err
}

func (r *DiscordChannelReconciler) handleDeletion(ctx context.Context, dc *shopopsv1.DiscordChannel) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	if controllerutil.ContainsFinalizer(dc, discordChannelFinalizer) {
		if dc.Status.ChannelID != "" {
			if _, err := r.DiscordSession.ChannelDelete(dc.Status.ChannelID); err != nil {
				log.Error(err, "failed to delete Discord channel, will retry", "channelID", dc.Status.ChannelID)
			} else {
				log.Info("deleted Discord channel", "channelID", dc.Status.ChannelID)
			}
		}
		controllerutil.RemoveFinalizer(dc, discordChannelFinalizer)
		if err := r.Update(ctx, dc); err != nil {
			return ctrl.Result{}, err
		}
	}

	return ctrl.Result{}, nil
}

func (r *DiscordChannelReconciler) getWebhookURL(ctx context.Context, dc *shopopsv1.DiscordChannel) (string, error) {
	secret := &corev1.Secret{}
	if err := r.Get(ctx, client.ObjectKey{
		Name:      fmt.Sprintf("discord-%s", dc.Name),
		Namespace: dc.Namespace,
	}, secret); err != nil {
		return "", err
	}
	url := string(secret.Data["webhook-url"])
	if url == "" {
		return "", fmt.Errorf("webhook-url missing from secret")
	}
	return url, nil
}

func (r *DiscordChannelReconciler) ensureChannel(channelID, channelName string) (string, bool, error) {
	if channelID != "" {
		ch, err := r.DiscordSession.Channel(channelID)
		if err == nil {
			return ch.ID, false, nil
		}

		if restErr, ok := err.(*discordgo.RESTError); ok {
			if restErr.Message == nil || restErr.Message.Code != discordgo.ErrCodeUnknownChannel {
				return "", false, err
			}
		} else {
			return "", false, err
		}
	}

	existing, err := r.findChannelByName(channelName)
	if err != nil {
		return "", false, err
	}

	if existing != nil {
		return existing.ID, false, nil
	}

	ch, err := r.DiscordSession.GuildChannelCreate(
		r.GuildID,
		channelName,
		discordgo.ChannelTypeGuildText,
	)
	if err != nil {
		return "", false, err
	}

	return ch.ID, true, nil
}

func (r *DiscordChannelReconciler) findChannelByName(name string) (*discordgo.Channel, error) {
	channels, err := r.DiscordSession.GuildChannels(r.GuildID)
	if err != nil {
		return nil, err
	}

	for _, ch := range channels {
		if ch.Type == discordgo.ChannelTypeGuildText &&
			ch.Name == name {
			return ch, nil
		}
	}

	return nil, nil
}

func (r *DiscordChannelReconciler) sendDiscordMessage(webhookURL, message string) error {
	payload, err := json.Marshal(map[string]string{
		"content": message,
	})
	if err != nil {
		return err
	}

	resp, err := http.Post(webhookURL, "application/json", bytes.NewReader(payload))
	if err != nil {
		return fmt.Errorf("failed to send Discord message: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusNoContent {
		return fmt.Errorf("Discord API returned unexpected status %d", resp.StatusCode)
	}
	return nil
}

func (r *DiscordChannelReconciler) setCondition(ctx context.Context, dc *shopopsv1.DiscordChannel, status metav1.ConditionStatus, reason, message string) error {
	apimeta.SetStatusCondition(&dc.Status.Conditions, metav1.Condition{
		Type:               "Ready",
		Status:             status,
		Reason:             reason,
		Message:            message,
		LastTransitionTime: metav1.Now(),
	})
	return r.Status().Update(ctx, dc)
}

func (r *DiscordChannelReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&shopopsv1.DiscordChannel{}).
		Owns(&corev1.Secret{}).
		Named("discordchannel").
		Complete(r)
}
