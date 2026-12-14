package push

import (
	"context"
	"encoding/base64"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"

	"github.com/nikoksr/notify"
)

// NtfyService is a custom notify.Notifier implementation for ntfy.sh and self-hosted ntfy servers.
type NtfyService struct {
	server   string
	topic    string
	token    string
	clickURL string
	client   *http.Client
}

var _ notify.Notifier = (*NtfyService)(nil)

// NewNtfyService creates a new ntfy notifier for server/topic with optional auth token.
func NewNtfyService(server, topic, token string, client *http.Client) *NtfyService {
	server = strings.TrimRight(strings.TrimSpace(server), "/")
	if server == "" {
		server = DefaultNtfyServer
	}
	if !strings.HasPrefix(server, "http://") && !strings.HasPrefix(server, "https://") {
		server = "https://" + server
	}
	if client == nil {
		client = http.DefaultClient
	}
	return &NtfyService{
		server: server,
		topic:  strings.Trim(strings.TrimSpace(topic), "/"),
		token:  strings.TrimSpace(token),
		client: client,
	}
}

// WithClickURL sets an optional Click URL header on text/URL pushes.
func (n *NtfyService) WithClickURL(clickURL string) *NtfyService {
	n.clickURL = strings.TrimSpace(clickURL)
	return n
}

func (n *NtfyService) targetURL() string {
	return n.server + "/" + url.PathEscape(n.topic)
}

func (n *NtfyService) applyAuth(req *http.Request) {
	if n.token == "" {
		return
	}
	if strings.HasPrefix(n.token, "Bearer ") || strings.HasPrefix(n.token, "Basic ") {
		req.Header.Set("Authorization", n.token)
		return
	}
	if strings.Contains(n.token, ":") {
		encoded := base64.StdEncoding.EncodeToString([]byte(n.token))
		req.Header.Set("Authorization", "Basic "+encoded)
		return
	}
	req.Header.Set("Authorization", "Bearer "+n.token)
}

// Send implements notify.Notifier for text and URL pushes.
func (n *NtfyService) Send(ctx context.Context, subject, message string) error {
	if n.topic == "" {
		return fmt.Errorf("ntfy topic is empty")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, n.targetURL(), strings.NewReader(message))
	if err != nil {
		return fmt.Errorf("create ntfy request: %w", err)
	}
	req.Header.Set("Content-Type", "text/plain; charset=utf-8")
	if clean := sanitizeHeader(subject); clean != "" {
		req.Header.Set("Title", clean)
	}
	if cleanClick := sanitizeHeader(n.clickURL); cleanClick != "" {
		req.Header.Set("Click", cleanClick)
	}
	n.applyAuth(req)

	resp, err := n.client.Do(req)
	if err != nil {
		return fmt.Errorf("ntfy send failed: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("ntfy returned HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	return nil
}

// SendFile streams a file directly via HTTP PUT to <server>/<topic> with Filename and Title headers.
func (n *NtfyService) SendFile(ctx context.Context, title, filePath string, onRead func(int64)) error {
	if n.topic == "" {
		return fmt.Errorf("ntfy topic is empty")
	}
	f, err := os.Open(filePath)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()

	st, err := f.Stat()
	if err != nil {
		return err
	}
	var reader io.Reader = http.NoBody
	if st.Size() > 0 {
		reader = newCountingReader(f, onRead)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, n.targetURL(), reader)
	if err != nil {
		return fmt.Errorf("create ntfy upload request: %w", err)
	}
	req.ContentLength = st.Size()
	req.Header.Set("Filename", sanitizeHeader(filepath.Base(filePath)))
	if clean := sanitizeHeader(title); clean != "" {
		req.Header.Set("Title", clean)
	}
	n.applyAuth(req)

	resp, err := n.client.Do(req)
	if err != nil {
		return fmt.Errorf("ntfy file upload failed: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("ntfy returned HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	return nil
}

func sanitizeHeader(s string) string {
	return strings.TrimSpace(strings.NewReplacer("\r", "", "\n", " ").Replace(s))
}
