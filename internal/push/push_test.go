package push

import (
	"bufio"
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/zheznanohana/nekodrop-plugin-push/internal/protocol"
)

type recordedEvent struct {
	Event  string `json:"event"`
	Call   string `json:"call"`
	Seq    int64  `json:"seq"`
	ID     string `json:"id"`
	Name   string `json:"name"`
	Model  string `json:"model"`
	State  string `json:"state"`
	Done   int64  `json:"done"`
	Total  int64  `json:"total"`
	Reason string `json:"reason"`
	Title  string `json:"title"`
	Text   string `json:"text"`
}

func parseEvents(t *testing.T, raw string) []recordedEvent {
	t.Helper()
	var out []recordedEvent
	for _, line := range strings.Split(strings.TrimSpace(raw), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		var ev recordedEvent
		if err := json.Unmarshal([]byte(line), &ev); err != nil {
			t.Fatalf("invalid NDJSON line %q: %v", line, err)
		}
		out = append(out, ev)
	}
	return out
}

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buf.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buf.String()
}

func (s *syncBuffer) Reset() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.buf.Reset()
}

func newTestHarness(t *testing.T, ep Endpoints) (*Dispatcher, *syncBuffer, *syncBuffer, *protocol.Bridge) {
	t.Helper()
	var outBuf, errBuf syncBuffer
	inR, inW := io.Pipe()
	outR, outW := io.Pipe()

	red := protocol.NewRedactor(&errBuf)
	bridge := protocol.NewBridge(inR, io.MultiWriter(&outBuf, outW), red)
	go func() {
		_ = bridge.ReadCommands(nil)
	}()
	go func() {
		sc := bufio.NewScanner(outR)
		for sc.Scan() {
			var msg map[string]any
			if json.Unmarshal(sc.Bytes(), &msg) != nil {
				continue
			}
			callName, _ := msg["call"].(string)
			if callName == "notify" || callName == "show_dialog" {
				seq := int64(msg["seq"].(float64))
				rep, _ := json.Marshal(map[string]any{
					"do":     "reply",
					"seq":    seq,
					"ok":     true,
					"button": 0,
					"error":  nil,
					"text":   nil,
				})
				_, _ = inW.Write(append(rep, '\n'))
			}
		}
	}()
	t.Cleanup(func() {
		bridge.Stop()
		_ = inW.Close()
		_ = outW.Close()
	})
	disp := NewDispatcher(bridge, red, "TestPC", ep)
	return disp, &outBuf, &errBuf, bridge
}

func writeTempFile(t *testing.T, name string, data []byte) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(p, data, 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestTelegramNumericChannelAndDocument(t *testing.T) {
	var mu sync.Mutex
	var gotSendMsg []string
	var gotDocFilename string
	var gotDocBytes []byte
	var gotChatID string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasSuffix(r.URL.Path, "/sendMessage"):
			ct := r.Header.Get("Content-Type")
			if strings.Contains(ct, "application/json") {
				var body map[string]any
				_ = json.NewDecoder(r.Body).Decode(&body)
				gotSendMsg = append(gotSendMsg, fmt.Sprintf("json:%v:%v", body["chat_id"], body["text"]))
			} else {
				_ = r.ParseForm()
				gotSendMsg = append(gotSendMsg, fmt.Sprintf("form:%s:%s", r.FormValue("chat_id"), r.FormValue("text")))
			}
			_, _ = w.Write([]byte(`{"ok":true,"result":{"message_id":1}}`))
		case strings.HasSuffix(r.URL.Path, "/sendDocument"):
			if err := r.ParseMultipartForm(10 << 20); err != nil {
				http.Error(w, err.Error(), 400)
				return
			}
			gotChatID = r.FormValue("chat_id")
			f, hdr, err := r.FormFile("document")
			if err != nil {
				http.Error(w, err.Error(), 400)
				return
			}
			defer func() { _ = f.Close() }()
			gotDocFilename = hdr.Filename
			gotDocBytes, _ = io.ReadAll(f)
			_, _ = w.Write([]byte(`{"ok":true,"result":{"message_id":2}}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	disp, outBuf, _, _ := newTestHarness(t, Endpoints{TelegramAPIBase: srv.URL})
	disp.ApplyConfig(map[string]any{
		"telegramEnabled":   true,
		"telegramToken":     "111:TG_SECRET_TOKEN",
		"telegramChatId":    "-1001234567890",
		"includeDeviceName": true,
	})

	disp.SendURLs("u1", PeerTelegram, []string{"https://example.com?a=1&b=2"})

	binData := []byte{0x00, 0x89, 'P', 'N', 'G', 0x0d, 0x0a}
	filePath := writeTempFile(t, "photo.png", binData)
	disp.SendFiles("f1", PeerTelegram, []string{filePath})

	// Test @channel fallback as well.
	disp.ApplyConfig(map[string]any{
		"telegramEnabled": true,
		"telegramToken":   "111:TG_SECRET_TOKEN",
		"telegramChatId":  "@nekodrop_chan",
	})
	disp.SendURLs("u2", PeerTelegram, []string{"https://nekodrop.test"})

	mu.Lock()
	defer mu.Unlock()
	if len(gotSendMsg) != 2 {
		t.Fatalf("expected 2 sendMessage calls, got %d: %v", len(gotSendMsg), gotSendMsg)
	}
	if !strings.HasPrefix(gotSendMsg[0], "form:-1001234567890:") || !strings.Contains(gotSendMsg[0], "a=1&amp;b=2") {
		t.Fatalf("unexpected numeric telegram payload: %q", gotSendMsg[0])
	}
	if !strings.HasPrefix(gotSendMsg[1], "json:@nekodrop_chan:") || !strings.Contains(gotSendMsg[1], "https://nekodrop.test") {
		t.Fatalf("unexpected @channel telegram payload: %q", gotSendMsg[1])
	}
	if gotChatID != "-1001234567890" || gotDocFilename != "photo.png" || !bytes.Equal(gotDocBytes, binData) {
		t.Fatalf("unexpected sendDocument capture: chat=%q file=%q bytes=%v", gotChatID, gotDocFilename, gotDocBytes)
	}

	evs := parseEvents(t, outBuf.String())
	assertTerminalState(t, evs, "u1", "sent")
	assertTerminalState(t, evs, "f1", "sent")
	assertTerminalState(t, evs, "u2", "sent")
}

func TestBarkURLTextAndBinaryRejection(t *testing.T) {
	var mu sync.Mutex
	var urlPayload map[string]any
	var pushPayload map[string]any

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/bark_secret_key":
			_ = json.NewDecoder(r.Body).Decode(&urlPayload)
			_, _ = w.Write([]byte(`{"code":200,"message":"success"}`))
		case "/push":
			_ = json.NewDecoder(r.Body).Decode(&pushPayload)
			_, _ = w.Write([]byte(`{"code":200,"message":"success"}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	disp, outBuf, _, _ := newTestHarness(t, Endpoints{})
	disp.ApplyConfig(map[string]any{
		"barkEnabled":       true,
		"barkServer":        srv.URL,
		"barkKey":           "bark_secret_key",
		"includeDeviceName": true,
	})

	disp.SendURLs("u1", PeerBark, []string{"https://example.org/item"})

	txtPath := writeTempFile(t, "note.txt", []byte("hello bark"))
	disp.SendFiles("f1", PeerBark, []string{txtPath})

	binPath := writeTempFile(t, "archive.bin", []byte{0x00, 0x01, 0x02, 0x03})
	disp.SendFiles("f2", PeerBark, []string{binPath})

	mu.Lock()
	defer mu.Unlock()
	if urlPayload["url"] != "https://example.org/item" || urlPayload["copy"] != "https://example.org/item" {
		t.Fatalf("Bark URL payload missing url/copy: %+v", urlPayload)
	}
	if pushPayload["device_key"] != "bark_secret_key" || pushPayload["body"] != "hello bark" {
		t.Fatalf("Bark short-text push payload unexpected: %+v", pushPayload)
	}

	evs := parseEvents(t, outBuf.String())
	assertTerminalState(t, evs, "u1", "sent")
	assertTerminalState(t, evs, "f1", "sent")
	f2 := assertTerminalState(t, evs, "f2", "failed")
	if !strings.Contains(f2.Reason, "Bark only supports URLs and short text files") {
		t.Fatalf("unexpected Bark binary error reason: %q", f2.Reason)
	}
}

func TestNtfyURLAndStreamingPutFile(t *testing.T) {
	var mu sync.Mutex
	var gotMethod, gotAuth, gotClick, gotTitle, gotFilename string
	var gotContentLength int64
	var gotTransferEncoding []string
	var gotBody []byte

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if r.URL.Path != "/mytopic" {
			http.NotFound(w, r)
			return
		}
		gotMethod = r.Method
		gotAuth = r.Header.Get("Authorization")
		gotClick = r.Header.Get("Click")
		gotTitle = r.Header.Get("Title")
		gotFilename = r.Header.Get("Filename")
		gotContentLength = r.ContentLength
		gotTransferEncoding = append([]string(nil), r.TransferEncoding...)
		gotBody, _ = io.ReadAll(r.Body)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	disp, outBuf, _, _ := newTestHarness(t, Endpoints{})
	disp.ApplyConfig(map[string]any{
		"ntfyEnabled": true,
		"ntfyServer":  srv.URL,
		"ntfyTopic":   "mytopic",
		"ntfyToken":   "tk_my_ntfy_token",
	})

	disp.SendURLs("u1", PeerNtfy, []string{"https://ntfy.example/doc"})
	mu.Lock()
	if gotMethod != http.MethodPost || gotAuth != "Bearer tk_my_ntfy_token" || gotClick != "https://ntfy.example/doc" {
		mu.Unlock()
		t.Fatalf("unexpected ntfy URL request: method=%s auth=%s click=%s", gotMethod, gotAuth, gotClick)
	}
	mu.Unlock()

	payload := bytes.Repeat([]byte("AB"), 1024)
	filePath := writeTempFile(t, "report.pdf", payload)
	disp.SendFiles("f1", PeerNtfy, []string{filePath})

	mu.Lock()
	if gotMethod != http.MethodPut || gotFilename != "report.pdf" || gotAuth != "Bearer tk_my_ntfy_token" || gotContentLength != int64(len(payload)) || !bytes.Equal(gotBody, payload) {
		mu.Unlock()
		t.Fatalf("unexpected ntfy PUT upload: method=%s file=%s auth=%s title=%s contentLength=%d len=%d", gotMethod, gotFilename, gotAuth, gotTitle, gotContentLength, len(gotBody))
	}
	mu.Unlock()

	emptyPath := writeTempFile(t, "empty.bin", []byte{})
	disp.SendFiles("f2", PeerNtfy, []string{emptyPath})

	mu.Lock()
	defer mu.Unlock()
	if gotMethod != http.MethodPut || gotFilename != "empty.bin" || gotContentLength != 0 || len(gotTransferEncoding) != 0 || len(gotBody) != 0 {
		t.Fatalf("unexpected 0-byte ntfy PUT upload: method=%s file=%s contentLength=%d transferEncoding=%v len=%d", gotMethod, gotFilename, gotContentLength, gotTransferEncoding, len(gotBody))
	}

	evs := parseEvents(t, outBuf.String())
	assertTerminalState(t, evs, "u1", "sent")
	assertTerminalState(t, evs, "f1", "sent")
	assertTerminalState(t, evs, "f2", "sent")
}

func TestFeishuUnsignedAndSignedHMAC(t *testing.T) {
	var mu sync.Mutex
	var bodies []map[string]any
	secret := "feishu_hmac_secret_123"

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		bodies = append(bodies, body)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"code":0,"msg":"success","StatusCode":0,"StatusMessage":"success"}`))
	}))
	defer srv.Close()

	disp, outBuf, _, _ := newTestHarness(t, Endpoints{})
	// Unsigned via nikoksr/notify/service/lark.
	disp.ApplyConfig(map[string]any{
		"feishuEnabled": true,
		"feishuWebhook": srv.URL,
	})
	disp.SendURLs("u1", PeerFeishu, []string{"https://feishu.example/unsigned"})

	// Signed via go-lark/lark WithSign.
	disp.ApplyConfig(map[string]any{
		"feishuEnabled":    true,
		"feishuWebhook":    srv.URL,
		"feishuSignSecret": secret,
	})
	disp.SendURLs("u2", PeerFeishu, []string{"https://feishu.example/signed"})

	// Binary file rejected cleanly.
	binPath := writeTempFile(t, "bin.dat", []byte{0xff, 0x00, 0xfe})
	disp.SendFiles("f1", PeerFeishu, []string{binPath})

	mu.Lock()
	defer mu.Unlock()
	if len(bodies) != 2 {
		t.Fatalf("expected 2 feishu webhook calls, got %d", len(bodies))
	}
	if _, hasSign := bodies[0]["sign"]; hasSign {
		t.Fatalf("unsigned feishu call unexpectedly had sign: %+v", bodies[0])
	}
	signed := bodies[1]
	tsStr, _ := signed["timestamp"].(string)
	gotSign, _ := signed["sign"].(string)
	if tsStr == "" || gotSign == "" {
		t.Fatalf("signed feishu call missing timestamp/sign: %+v", signed)
	}
	mac := hmac.New(sha256.New, []byte(tsStr+"\n"+secret))
	wantSign := base64.StdEncoding.EncodeToString(mac.Sum(nil))
	if gotSign != wantSign {
		t.Fatalf("feishu sign mismatch: got %q want %q", gotSign, wantSign)
	}

	evs := parseEvents(t, outBuf.String())
	assertTerminalState(t, evs, "u1", "sent")
	assertTerminalState(t, evs, "u2", "sent")
	assertTerminalState(t, evs, "f1", "failed")
}

func TestDiscordSlackDingTalkAndCustomWebhook(t *testing.T) {
	var mu sync.Mutex
	var discordJSON map[string]any
	var discordFileBytes []byte
	var discordFileName string
	var slackJSON map[string]any
	var dingQuery string
	var dingJSON map[string]any
	var customJSON map[string]any

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		switch r.URL.Path {
		case "/discord":
			if strings.Contains(r.Header.Get("Content-Type"), "multipart/form-data") {
				_ = r.ParseMultipartForm(10 << 20)
				f, hdr, err := r.FormFile("files[0]")
				if err != nil {
					http.Error(w, err.Error(), 400)
					return
				}
				defer func() { _ = f.Close() }()
				discordFileName = hdr.Filename
				discordFileBytes, _ = io.ReadAll(f)
			} else {
				_ = json.NewDecoder(r.Body).Decode(&discordJSON)
			}
			w.WriteHeader(http.StatusNoContent)
		case "/slack":
			_ = json.NewDecoder(r.Body).Decode(&slackJSON)
			_, _ = w.Write([]byte("ok"))
		case "/ding/robot/send":
			dingQuery = r.URL.RawQuery
			_ = json.NewDecoder(r.Body).Decode(&dingJSON)
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"errcode":0,"errmsg":"ok"}`))
		case "/custom":
			_ = json.NewDecoder(r.Body).Decode(&customJSON)
			w.WriteHeader(http.StatusOK)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	disp, outBuf, _, _ := newTestHarness(t, Endpoints{})
	disp.ApplyConfig(map[string]any{
		"discordWebhook":  srv.URL + "/discord",
		"slackWebhook":    srv.URL + "/slack",
		"dingtalkWebhook": srv.URL + "/ding/robot/send?access_token=DT_TOKEN_XYZ&secret=DT_SEC_XYZ",
		"customWebhook":   srv.URL + "/custom",
	})

	disp.SendURLs("u_discord", PeerDiscord, []string{"https://discord.test/1"})
	binData := []byte{0x00, 0x01, 'D', 'I', 'S', 'C'}
	binPath := writeTempFile(t, "clip.bin", binData)
	disp.SendFiles("f_discord", PeerDiscord, []string{binPath})

	txtPath := writeTempFile(t, "snippet.txt", []byte("short text note"))
	disp.SendURLs("u_slack", PeerSlack, []string{"https://slack.test/1"})
	disp.SendFiles("f_slack_txt", PeerSlack, []string{txtPath})
	disp.SendFiles("f_slack_bin", PeerSlack, []string{binPath})

	disp.SendURLs("u_ding", PeerDingTalk, []string{"https://ding.test/1"})
	disp.SendURLs("u_custom", PeerWebhook, []string{"https://custom.test/1"})

	// Also verify unsigned DingTalk raw token never panics.
	tok, sec := "", ""
	_, tok, sec = ParseDingTalkWebhook("raw_token_only")
	if tok != "raw_token_only" || sec != "" {
		t.Fatalf("ParseDingTalkWebhook failed for raw token: tok=%q sec=%q", tok, sec)
	}

	mu.Lock()
	defer mu.Unlock()
	if !strings.Contains(fmt.Sprint(discordJSON["content"]), "https://discord.test/1") {
		t.Fatalf("unexpected discord JSON: %+v", discordJSON)
	}
	if discordFileName != "clip.bin" || !bytes.Equal(discordFileBytes, binData) {
		t.Fatalf("unexpected discord file upload: name=%q bytes=%v", discordFileName, discordFileBytes)
	}
	if !strings.Contains(fmt.Sprint(slackJSON["text"]), "short text note") {
		t.Fatalf("unexpected slack JSON: %+v", slackJSON)
	}
	if !strings.Contains(dingQuery, "access_token=DT_TOKEN_XYZ") || !strings.Contains(dingQuery, "sign=") {
		t.Fatalf("unexpected dingtalk query: %q", dingQuery)
	}
	if dingJSON["msgtype"] != "text" {
		t.Fatalf("unexpected dingtalk JSON: %+v", dingJSON)
	}
	if customJSON["message"] != "https://custom.test/1" {
		t.Fatalf("unexpected custom webhook JSON: %+v", customJSON)
	}

	evs := parseEvents(t, outBuf.String())
	assertTerminalState(t, evs, "u_discord", "sent")
	assertTerminalState(t, evs, "f_discord", "sent")
	assertTerminalState(t, evs, "u_slack", "sent")
	assertTerminalState(t, evs, "f_slack_txt", "sent")
	assertTerminalState(t, evs, "f_slack_bin", "failed")
	assertTerminalState(t, evs, "u_ding", "sent")
	assertTerminalState(t, evs, "u_custom", "sent")
}

func TestBroadcastAllAndSetupDialogAndCancelAndRedaction(t *testing.T) {
	var mu sync.Mutex
	var hits int
	blockCh := make(chan struct{})

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/slow":
			select {
			case <-r.Context().Done():
				return
			case <-blockCh:
				w.WriteHeader(200)
			}
		case "/fail/SECRET_WEBHOOK_PART":
			http.Error(w, "bad SECRET_WEBHOOK_PART", http.StatusBadGateway)
		default:
			mu.Lock()
			hits++
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"ok":true}`))
		}
	}))
	defer srv.Close()
	defer close(blockCh)

	// 1. Setup peer when unconfigured + dialog call.
	disp, outBuf, errBuf, _ := newTestHarness(t, Endpoints{TelegramAPIBase: srv.URL})
	disp.ApplyConfig(map[string]any{})

	evs := parseEvents(t, outBuf.String())
	if len(evs) != 1 || evs[0].Event != "peer" || evs[0].ID != PeerSetup {
		t.Fatalf("expected setup peer when unconfigured, got %+v", evs)
	}
	outBuf.Reset()

	disp.SendURLs("setup1", PeerSetup, []string{"https://example.com"})
	evs = parseEvents(t, outBuf.String())
	hasDialog := false
	for _, ev := range evs {
		if ev.Call == "show_dialog" {
			hasDialog = true
		}
	}
	if !hasDialog {
		t.Fatalf("expected show_dialog call when sending to setup peer, got %+v", evs)
	}
	assertTerminalState(t, evs, "setup1", "failed")

	// 2. Broadcast "all" across 3 targets.
	outBuf.Reset()
	disp.ApplyConfig(map[string]any{
		"telegramEnabled": true,
		"telegramToken":   "999:TG_TOK_ALL",
		"telegramChatId":  "12345",
		"ntfyEnabled":     true,
		"ntfyServer":      srv.URL,
		"ntfyTopic":       "alltopic",
		"discordWebhook":  srv.URL + "/discord",
	})
	evs = parseEvents(t, outBuf.String())
	seenPeers := map[string]bool{}
	for _, ev := range evs {
		if ev.Event == "peer" {
			seenPeers[ev.ID] = true
		}
	}
	for _, want := range []string{PeerAll, PeerTelegram, PeerNtfy, PeerDiscord} {
		if !seenPeers[want] {
			t.Fatalf("missing virtual peer %q in %+v", want, seenPeers)
		}
	}

	outBuf.Reset()
	disp.SendURLs("all_urls", PeerAll, []string{"https://example.com/all"})
	mu.Lock()
	if hits != 3 {
		mu.Unlock()
		t.Fatalf("expected 3 hits for all broadcast, got %d", hits)
	}
	mu.Unlock()
	assertTerminalState(t, parseEvents(t, outBuf.String()), "all_urls", "sent")

	// 3. Cancellation and secret redaction on failure.
	outBuf.Reset()
	errBuf.Reset()
	disp.ApplyConfig(map[string]any{
		"customWebhook": srv.URL + "/slow",
	})
	doneCh := make(chan struct{})
	go func() {
		disp.SendURLs("cancel_me", PeerWebhook, []string{"https://example.com/slow"})
		close(doneCh)
	}()
	time.Sleep(80 * time.Millisecond)
	disp.Cancel("cancel_me")
	<-doneCh
	assertTerminalState(t, parseEvents(t, outBuf.String()), "cancel_me", "cancelled")

	// 4. Error redaction.
	outBuf.Reset()
	errBuf.Reset()
	disp.ApplyConfig(map[string]any{
		"customWebhook": srv.URL + "/fail/SECRET_WEBHOOK_PART",
	})
	disp.SendURLs("fail_secret", PeerWebhook, []string{"https://example.com/fail"})
	failEv := assertTerminalState(t, parseEvents(t, outBuf.String()), "fail_secret", "failed")
	if strings.Contains(failEv.Reason, "SECRET_WEBHOOK_PART") || strings.Contains(errBuf.String(), "SECRET_WEBHOOK_PART") {
		t.Fatalf("secret leaked in failure reason or stderr! reason=%q stderr=%q", failEv.Reason, errBuf.String())
	}
}

func assertTerminalState(t *testing.T, evs []recordedEvent, id, wantState string) recordedEvent {
	t.Helper()
	var terminals []recordedEvent
	for _, ev := range evs {
		if ev.Event == "send" && ev.ID == id && (ev.State == "sent" || ev.State == "failed" || ev.State == "cancelled" || ev.State == "declined") {
			terminals = append(terminals, ev)
		}
	}
	if len(terminals) != 1 {
		t.Fatalf("expected 1 terminal send event for %q, got %d (%+v)", id, len(terminals), evs)
	}
	if terminals[0].State != wantState {
		t.Fatalf("transfer %q terminal state = %q (reason=%q), want %q", id, terminals[0].State, terminals[0].Reason, wantState)
	}
	return terminals[0]
}
