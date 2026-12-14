package push

import (
	"net/http"
	"net/url"
	"strings"
	"time"
)

const (
	DefaultBarkServer      = "https://api.day.app"
	DefaultNtfyServer      = "https://ntfy.sh"
	DefaultTelegramAPIBase = "https://api.telegram.org"
	DefaultDingTalkBase    = "https://oapi.dingtalk.com/robot/send"

	MaxShortTextFileBytes = 4 * 1024
	MaxDiscordFileBytes   = 25 * 1024 * 1024
	MaxTelegramFileBytes  = 50 * 1024 * 1024
)

// PeerID constants for virtual targets.
const (
	PeerTelegram = "telegram"
	PeerBark     = "bark"
	PeerNtfy     = "ntfy"
	PeerFeishu   = "feishu"
	PeerDiscord  = "discord"
	PeerSlack    = "slack"
	PeerDingTalk = "dingtalk"
	PeerWebhook  = "webhook"
	PeerAll      = "all"
	PeerSetup    = "setup"
)

// PeerSpec describes one virtual peer emitted to NekoDrop.
type PeerSpec struct {
	ID    string
	Name  string
	Model string
}

// Config holds the 18 plugin settings received in the NPP-User "config" command.
type Config struct {
	TelegramEnabled bool
	TelegramToken   string
	TelegramChatID  string

	BarkEnabled bool
	BarkServer  string
	BarkKey     string

	NtfyEnabled bool
	NtfyServer  string
	NtfyTopic   string
	NtfyToken   string

	FeishuEnabled    bool
	FeishuWebhook    string
	FeishuSignSecret string

	DiscordWebhook  string
	SlackWebhook    string
	DingtalkWebhook string
	CustomWebhook   string

	IncludeDeviceName bool
}

// Endpoints allows injecting mock base URLs and HTTP clients in tests.
type Endpoints struct {
	TelegramAPIBase string
	HTTPClient      *http.Client
}

func (e Endpoints) telegramAPIBase() string {
	if strings.TrimSpace(e.TelegramAPIBase) != "" {
		return strings.TrimRight(strings.TrimSpace(e.TelegramAPIBase), "/")
	}
	return DefaultTelegramAPIBase
}

func (e Endpoints) httpClient() *http.Client {
	if e.HTTPClient != nil {
		return e.HTTPClient
	}
	return &http.Client{Timeout: 60 * time.Second}
}

// ParseConfig decodes the "values" map from a "config" command.
func ParseConfig(values map[string]any) Config {
	cfg := Config{
		BarkServer:        DefaultBarkServer,
		NtfyServer:        DefaultNtfyServer,
		IncludeDeviceName: true,
	}
	if values == nil {
		return cfg
	}

	cfg.TelegramEnabled = getBool(values, "telegramEnabled", false)
	cfg.TelegramToken = getString(values, "telegramToken")
	cfg.TelegramChatID = getString(values, "telegramChatId")

	cfg.BarkEnabled = getBool(values, "barkEnabled", false)
	if s := getString(values, "barkServer"); s != "" {
		cfg.BarkServer = strings.TrimRight(s, "/")
	}
	cfg.BarkKey = getString(values, "barkKey")

	cfg.NtfyEnabled = getBool(values, "ntfyEnabled", false)
	if s := getString(values, "ntfyServer"); s != "" {
		cfg.NtfyServer = strings.TrimRight(s, "/")
	}
	cfg.NtfyTopic = strings.Trim(getString(values, "ntfyTopic"), "/")
	cfg.NtfyToken = getString(values, "ntfyToken")

	cfg.FeishuEnabled = getBool(values, "feishuEnabled", false)
	cfg.FeishuWebhook = getString(values, "feishuWebhook")
	cfg.FeishuSignSecret = getString(values, "feishuSignSecret")

	cfg.DiscordWebhook = getString(values, "discordWebhook")
	cfg.SlackWebhook = getString(values, "slackWebhook")
	cfg.DingtalkWebhook = getString(values, "dingtalkWebhook")
	cfg.CustomWebhook = getString(values, "customWebhook")

	cfg.IncludeDeviceName = getBool(values, "includeDeviceName", true)
	return cfg
}

// SecretValues returns all sensitive strings from Config for redaction.
func (c Config) SecretValues() []string {
	return []string{
		c.TelegramToken,
		c.BarkKey,
		c.NtfyToken,
		c.FeishuWebhook,
		c.FeishuSignSecret,
		c.DiscordWebhook,
		c.SlackWebhook,
		c.DingtalkWebhook,
		c.CustomWebhook,
	}
}

// ActiveTargets returns the ordered list of configured individual target IDs.
func (c Config) ActiveTargets() []string {
	var out []string
	if c.TelegramEnabled && c.TelegramToken != "" && c.TelegramChatID != "" {
		out = append(out, PeerTelegram)
	}
	if c.BarkEnabled && c.BarkKey != "" {
		out = append(out, PeerBark)
	}
	if c.NtfyEnabled && c.NtfyTopic != "" {
		out = append(out, PeerNtfy)
	}
	if c.FeishuEnabled && c.FeishuWebhook != "" {
		out = append(out, PeerFeishu)
	}
	if c.DiscordWebhook != "" {
		out = append(out, PeerDiscord)
	}
	if c.SlackWebhook != "" {
		out = append(out, PeerSlack)
	}
	if c.DingtalkWebhook != "" {
		out = append(out, PeerDingTalk)
	}
	if c.CustomWebhook != "" {
		out = append(out, PeerWebhook)
	}
	return out
}

// VirtualPeers returns all virtual peers that should currently be advertised.
func (c Config) VirtualPeers() []PeerSpec {
	targets := c.ActiveTargets()
	if len(targets) == 0 {
		return []PeerSpec{{
			ID:    PeerSetup,
			Name:  "Push Setup…",
			Model: "Push · Not Configured",
		}}
	}

	specs := make([]PeerSpec, 0, len(targets)+1)
	if len(targets) >= 2 {
		specs = append(specs, PeerSpec{
			ID:    PeerAll,
			Name:  "All Push Targets",
			Model: "Push · Broadcast",
		})
	}
	for _, id := range targets {
		specs = append(specs, peerSpecForTarget(id))
	}
	return specs
}

func peerSpecForTarget(id string) PeerSpec {
	switch id {
	case PeerTelegram:
		return PeerSpec{ID: PeerTelegram, Name: "Telegram", Model: "Push · Telegram"}
	case PeerBark:
		return PeerSpec{ID: PeerBark, Name: "Bark", Model: "Push · Bark"}
	case PeerNtfy:
		return PeerSpec{ID: PeerNtfy, Name: "ntfy", Model: "Push · ntfy"}
	case PeerFeishu:
		return PeerSpec{ID: PeerFeishu, Name: "Feishu / Lark", Model: "Push · Feishu"}
	case PeerDiscord:
		return PeerSpec{ID: PeerDiscord, Name: "Discord", Model: "Push · Discord"}
	case PeerSlack:
		return PeerSpec{ID: PeerSlack, Name: "Slack", Model: "Push · Slack"}
	case PeerDingTalk:
		return PeerSpec{ID: PeerDingTalk, Name: "DingTalk", Model: "Push · DingTalk"}
	case PeerWebhook:
		return PeerSpec{ID: PeerWebhook, Name: "Custom Webhook", Model: "Push · Webhook"}
	default:
		return PeerSpec{ID: id, Name: id, Model: "Push"}
	}
}

// ParseDingTalkWebhook extracts base URL, access_token, and optional secret from
// either a full DingTalk webhook URL or a raw access_token string.
func ParseDingTalkWebhook(raw string) (endpointBase, token, secret string) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return DefaultDingTalkBase, "", ""
	}
	if strings.HasPrefix(raw, "http://") || strings.HasPrefix(raw, "https://") {
		u, err := url.Parse(raw)
		if err != nil {
			return DefaultDingTalkBase, "", ""
		}
		q := u.Query()
		token = strings.TrimSpace(q.Get("access_token"))
		secret = strings.TrimSpace(q.Get("secret"))
		u.RawQuery = ""
		u.Fragment = ""
		return strings.TrimRight(u.String(), "?"), token, secret
	}
	return DefaultDingTalkBase, raw, ""
}

func getString(m map[string]any, key string) string {
	v, ok := m[key]
	if !ok || v == nil {
		return ""
	}
	s, ok := v.(string)
	if !ok {
		return ""
	}
	return strings.TrimSpace(s)
}

func getBool(m map[string]any, key string, fallback bool) bool {
	v, ok := m[key]
	if !ok || v == nil {
		return fallback
	}
	b, ok := v.(bool)
	if !ok {
		return fallback
	}
	return b
}
