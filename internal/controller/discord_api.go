package controller

import "github.com/bwmarrin/discordgo"

// DiscordAPI is the subset of *discordgo.Session the DiscordChannel controller
// uses. Depending on this interface (rather than the concrete session) lets the
// controller be unit-tested against a fake, with no live Discord in CI.
//
// The method signatures mirror *discordgo.Session exactly (including the
// variadic RequestOption), so a real session satisfies this interface directly.
type DiscordAPI interface {
	Channel(channelID string, options ...discordgo.RequestOption) (*discordgo.Channel, error)
	GuildChannels(guildID string, options ...discordgo.RequestOption) ([]*discordgo.Channel, error)
	GuildChannelCreate(guildID, name string, ctype discordgo.ChannelType, options ...discordgo.RequestOption) (*discordgo.Channel, error)
	ChannelWebhooks(channelID string, options ...discordgo.RequestOption) ([]*discordgo.Webhook, error)
	WebhookCreate(channelID, name, avatar string, options ...discordgo.RequestOption) (*discordgo.Webhook, error)
	WebhookExecute(webhookID, token string, wait bool, data *discordgo.WebhookParams, options ...discordgo.RequestOption) (*discordgo.Message, error)
	ChannelDelete(channelID string, options ...discordgo.RequestOption) (*discordgo.Channel, error)
}
