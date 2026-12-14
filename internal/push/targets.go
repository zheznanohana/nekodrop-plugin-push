package push

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"html"
	"io"
	"mime/multipart"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	golark "github.com/go-lark/lark"
	tgbotapi "github.com/go-telegram-bot-api/telegram-bot-api"
	"github.com/nikoksr/notify"
	barksvc "github.com/nikoksr/notify/service/bark"
	"github.com/nikoksr/notify/service/dingding"
	httpservice "github.com/nikoksr/notify/service/http"
	larksvc "github.com/nikoksr/notify/service/lark"
	tgsvc "github.com/nikoksr/notify/service/telegram"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

type countingReader struct {
	r      io.Reader
	onRead func(int64)
}

func newCountingReader(r io.Reader, onRead func(int64)) io.Reader {
	if onRead == nil {
		return r
	}
	return &countingReader{r: r, onRead: onRead}
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	if n > 0 && c.onRead != nil {
		c.onRead(int64(n))
	}
	return n, err
}

// notifierAdapter wraps a function into a notify.Notifier so notify.New() can fan out across all services.
type notifierAdapter func(ctx context.Context, subject, message string) error

func (fn notifierAdapter) Send(ctx context.Context, subject, message string) error {
	return fn(ctx, subject, message)
}

func telegramHTTPClient(apiBase string, baseClient *http.Client) *http.Client {
	if apiBase == "" || apiBase == DefaultTelegramAPIBase {
		return baseClient
	}
	parsedBase, err := url.Parse(apiBase)
	if err != nil {
		return baseClient
	}
	transport := baseClient.Transport
	if transport == nil {
		transport = http.DefaultTransport
	}
	return &http.Client{
		Timeout: baseClient.Timeout,
		Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			clone := req.Clone(req.Context())
			clone.URL.Scheme = parsedBase.Scheme
			clone.URL.Host = parsedBase.Host
			if parsedBase.Path != "" && parsedBase.Path != "/" {
				clone.URL.Path = strings.TrimRight(parsedBase.Path, "/") + clone.URL.Path
			}
			clone.Host = parsedBase.Host
			return transport.RoundTrip(clone)
		}),
	}
}

func newTelegramNotifier(cfg Config, ep Endpoints) notify.Notifier {
	return notifierAdapter(func(ctx context.Context, subject, message string) error {
		if cfg.TelegramToken == "" || cfg.TelegramChatID == "" {
			return errors.New("telegram token or chat id is missing")
		}
		if chatID, err := strconv.ParseInt(cfg.TelegramChatID, 10, 64); err == nil {
			svc := &tgsvc.Telegram{}
			svc.SetClient(&tgbotapi.BotAPI{
				Token:  cfg.TelegramToken,
				Client: telegramHTTPClient(ep.telegramAPIBase(), ep.httpClient()),
				Buffer: 100,
			})
			svc.AddReceivers(chatID)
			return svc.Send(ctx, html.EscapeString(subject), html.EscapeString(message))
		}
		// Non-numeric @channel username fallback via direct Bot API sendMessage.
		endpoint := fmt.Sprintf("%s/bot%s/sendMessage", ep.telegramAPIBase(), url.PathEscape(cfg.TelegramToken))
		payload := map[string]any{
			"chat_id": cfg.TelegramChatID,
			"text":    formatSubjectMessage(subject, message),
		}
		respBody, err := postJSON(ctx, ep.httpClient(), endpoint, payload)
		if err != nil {
			return err
		}
		return checkTelegramAPIResponse(respBody)
	})
}

func sendTelegramFile(ctx context.Context, cfg Config, ep Endpoints, title, filePath string, onRead func(int64)) error {
	f, err := os.Open(filePath)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	st, err := f.Stat()
	if err != nil {
		return err
	}
	if st.Size() > MaxTelegramFileBytes {
		return errors.New("Telegram Bot API supports files up to 50 MB")
	}

	endpoint := fmt.Sprintf("%s/bot%s/sendDocument", ep.telegramAPIBase(), url.PathEscape(cfg.TelegramToken))
	pr, pw := io.Pipe()
	mw := multipart.NewWriter(pw)

	errCh := make(chan error, 1)
	go func() {
		var werr error
		defer func() {
			if cerr := mw.Close(); cerr != nil && werr == nil {
				werr = cerr
			}
			if werr != nil {
				_ = pw.CloseWithError(werr)
			} else {
				_ = pw.Close()
			}
			errCh <- werr
		}()

		if werr = mw.WriteField("chat_id", cfg.TelegramChatID); werr != nil {
			return
		}
		if title != "" {
			if werr = mw.WriteField("caption", title); werr != nil {
				return
			}
		}
		part, err := mw.CreateFormFile("document", filepath.Base(filePath))
		if err != nil {
			werr = err
			return
		}
		_, werr = io.Copy(part, newCountingReader(f, onRead))
	}()

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, pr)
	if err != nil {
		_ = pr.Close()
		return err
	}
	req.Header.Set("Content-Type", mw.FormDataContentType())

	resp, err := ep.httpClient().Do(req)
	if err != nil {
		_ = pr.Close()
		<-errCh
		return fmt.Errorf("telegram sendDocument failed: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 8192))
	if werr := <-errCh; werr != nil {
		return werr
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("telegram returned HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	return checkTelegramAPIResponse(body)
}

func checkTelegramAPIResponse(body []byte) error {
	if len(bytes.TrimSpace(body)) == 0 {
		return nil
	}
	var res struct {
		OK          bool   `json:"ok"`
		Description string `json:"description"`
	}
	if err := json.Unmarshal(body, &res); err == nil {
		if !res.OK {
			if res.Description != "" {
				return fmt.Errorf("telegram API error: %s", res.Description)
			}
			return errors.New("telegram API returned ok=false")
		}
	}
	return nil
}

func newBarkNotifier(cfg Config, ep Endpoints, primaryURL string) notify.Notifier {
	server := strings.TrimRight(cfg.BarkServer, "/")
	if server == "" {
		server = DefaultBarkServer
	}
	if !strings.HasPrefix(server, "http://") && !strings.HasPrefix(server, "https://") {
		server = "https://" + server
	}
	if primaryURL != "" {
		// Bark URL push uses JSON POST to <barkServer>/<barkKey> with url + copy fields.
		return notifierAdapter(func(ctx context.Context, subject, message string) error {
			endpoint := fmt.Sprintf("%s/%s", server, url.PathEscape(cfg.BarkKey))
			payload := map[string]any{
				"title": subject,
				"body":  message,
				"url":   primaryURL,
				"copy":  message,
			}
			body, err := postJSON(ctx, ep.httpClient(), endpoint, payload)
			if err != nil {
				return err
			}
			var res struct {
				Code    int    `json:"code"`
				Message string `json:"message"`
			}
			if len(body) > 0 && json.Unmarshal(body, &res) == nil && res.Code != 0 && res.Code != 200 {
				return fmt.Errorf("bark returned code %d: %s", res.Code, res.Message)
			}
			return nil
		})
	}
	return barksvc.NewWithServers(cfg.BarkKey, server)
}

type silentLarkLogger struct{}

func (silentLarkLogger) Log(context.Context, golark.LogLevel, string) {}
func (silentLarkLogger) SetOutput(io.Writer)                          {}

func newFeishuNotifier(cfg Config, ep Endpoints, urls []string) notify.Notifier {
	if cfg.FeishuSignSecret == "" {
		// Unsigned webhook: nikoksr/notify/service/lark.
		svc := larksvc.NewWebhookService(cfg.FeishuWebhook)
		return notifierAdapter(func(ctx context.Context, subject, message string) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			return svc.Send(ctx, subject, message)
		})
	}

	// Signed webhook: go-lark/lark with HMAC-SHA256 timestamp + sign.
	return notifierAdapter(func(ctx context.Context, subject, message string) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		bot := golark.NewNotificationBot(cfg.FeishuWebhook)
		bot.SetClient(ep.httpClient())
		bot.SetLogger(silentLarkLogger{})
		bot = bot.WithContext(ctx)

		pb := golark.NewPostBuilder().Title(subject)
		if len(urls) > 0 {
			for i, u := range urls {
				if i > 0 {
					pb.TextTag("\n", 1, false)
				}
				pb.LinkTag(u, u)
			}
		} else {
			pb.TextTag(message, 1, false)
		}

		msg := golark.NewMsgBuffer(golark.MsgPost).
			Post(pb.Render()).
			WithSign(cfg.FeishuSignSecret, time.Now().Unix())
		res, err := bot.PostNotificationV2(msg.Build())
		if err != nil {
			return fmt.Errorf("feishu webhook failed: %w", err)
		}
		if res != nil && (res.Code != 0 || res.StatusCode != 0) {
			msgText := res.Msg
			if msgText == "" {
				msgText = res.StatusMessage
			}
			return fmt.Errorf("feishu error (code=%d status=%d): %s", res.Code, res.StatusCode, msgText)
		}
		return nil
	})
}

func newDiscordNotifier(cfg Config, ep Endpoints) notify.Notifier {
	svc := httpservice.New()
	svc.WithClient(ep.httpClient())
	svc.AddReceivers(&httpservice.Webhook{
		URL:         cfg.DiscordWebhook,
		Method:      http.MethodPost,
		ContentType: "application/json; charset=utf-8",
		Header:      http.Header{},
		BuildPayload: func(subject, message string) any {
			return map[string]string{
				"content": formatSubjectMessage(subject, message),
			}
		},
	})
	return svc
}

func sendDiscordFile(ctx context.Context, cfg Config, ep Endpoints, title, filePath string, onRead func(int64)) error {
	f, err := os.Open(filePath)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	st, err := f.Stat()
	if err != nil {
		return err
	}
	if st.Size() > MaxDiscordFileBytes {
		return errors.New("Discord webhooks support files up to 25 MB")
	}

	pr, pw := io.Pipe()
	mw := multipart.NewWriter(pw)
	errCh := make(chan error, 1)

	go func() {
		var werr error
		defer func() {
			if cerr := mw.Close(); cerr != nil && werr == nil {
				werr = cerr
			}
			if werr != nil {
				_ = pw.CloseWithError(werr)
			} else {
				_ = pw.Close()
			}
			errCh <- werr
		}()

		if title != "" {
			payloadJSON, err := json.Marshal(map[string]string{"content": title})
			if err != nil {
				werr = err
				return
			}
			if werr = mw.WriteField("payload_json", string(payloadJSON)); werr != nil {
				return
			}
		}
		part, err := mw.CreateFormFile("files[0]", filepath.Base(filePath))
		if err != nil {
			werr = err
			return
		}
		_, werr = io.Copy(part, newCountingReader(f, onRead))
	}()

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, cfg.DiscordWebhook, pr)
	if err != nil {
		_ = pr.Close()
		return err
	}
	req.Header.Set("Content-Type", mw.FormDataContentType())

	resp, err := ep.httpClient().Do(req)
	if err != nil {
		_ = pr.Close()
		<-errCh
		return fmt.Errorf("discord upload failed: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	if werr := <-errCh; werr != nil {
		return werr
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("discord returned HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	return nil
}

func newSlackNotifier(cfg Config, ep Endpoints) notify.Notifier {
	svc := httpservice.New()
	svc.WithClient(ep.httpClient())
	svc.AddReceivers(&httpservice.Webhook{
		URL:         cfg.SlackWebhook,
		Method:      http.MethodPost,
		ContentType: "application/json; charset=utf-8",
		Header:      http.Header{},
		BuildPayload: func(subject, message string) any {
			return map[string]string{
				"text": formatSubjectMessage(subject, message),
			}
		},
	})
	return svc
}

func newDingTalkNotifier(cfg Config, ep Endpoints) notify.Notifier {
	endpointBase, token, secret := ParseDingTalkWebhook(cfg.DingtalkWebhook)
	if token == "" {
		return notifierAdapter(func(context.Context, string, string) error {
			return errors.New("DingTalk webhook is missing access_token")
		})
	}
	// Use nikoksr/notify/service/dingding when secret is provided and targeting official endpoint
	// (blinkbean/dingtalk panics on empty secret and hardcodes oapi.dingtalk.com).
	if secret != "" && endpointBase == DefaultDingTalkBase && ep.HTTPClient == nil {
		return dingding.New(&dingding.Config{
			Token:  token,
			Secret: secret,
		})
	}

	svc := httpservice.New()
	svc.WithClient(ep.httpClient())
	svc.PreSend(func(req *http.Request) error {
		q := req.URL.Query()
		q.Set("access_token", token)
		if secret != "" {
			ts := time.Now().UnixMilli()
			q.Set("timestamp", strconv.FormatInt(ts, 10))
			q.Set("sign", signDingTalk(ts, secret))
		}
		req.URL.RawQuery = q.Encode()
		return nil
	})
	svc.PostSend(func(_ *http.Request, resp *http.Response) error {
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return nil
		}
		body, err := io.ReadAll(io.LimitReader(resp.Body, 4096))
		if err != nil || len(bytes.TrimSpace(body)) == 0 {
			return nil
		}
		var res struct {
			ErrCode int    `json:"errcode"`
			ErrMsg  string `json:"errmsg"`
		}
		if json.Unmarshal(body, &res) == nil && res.ErrCode != 0 {
			return fmt.Errorf("dingtalk API error %d: %s", res.ErrCode, res.ErrMsg)
		}
		return nil
	})
	svc.AddReceivers(&httpservice.Webhook{
		URL:         endpointBase,
		Method:      http.MethodPost,
		ContentType: "application/json; charset=utf-8",
		Header:      http.Header{},
		BuildPayload: func(subject, message string) any {
			return map[string]any{
				"msgtype": "text",
				"text": map[string]string{
					"content": formatSubjectMessage(subject, message),
				},
			}
		},
	})
	return svc
}

func signDingTalk(timestampMs int64, secret string) string {
	strToSign := fmt.Sprintf("%d\n%s", timestampMs, secret)
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write([]byte(strToSign))
	return base64.StdEncoding.EncodeToString(mac.Sum(nil))
}

func newCustomWebhookNotifier(cfg Config, ep Endpoints) notify.Notifier {
	svc := httpservice.New()
	svc.WithClient(ep.httpClient())
	svc.AddReceiversURLs(cfg.CustomWebhook)
	return svc
}

func postJSON(ctx context.Context, client *http.Client, endpoint string, payload any) ([]byte, error) {
	raw, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(raw))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json; charset=utf-8")

	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 8192))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return body, fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	return body, nil
}

func formatSubjectMessage(subject, message string) string {
	subject = strings.TrimSpace(subject)
	message = strings.TrimSpace(message)
	if subject == "" {
		return message
	}
	if message == "" {
		return subject
	}
	return subject + "\n" + message
}
