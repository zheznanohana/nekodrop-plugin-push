package push

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/nikoksr/notify"

	"github.com/zheznanohana/nekodrop-plugin-push/internal/protocol"
)

// Dispatcher routes NPP-User send / send_urls / cancel / config commands to push targets.
type Dispatcher struct {
	bridge     *protocol.Bridge
	redactor   *protocol.Redactor
	deviceName string
	endpoints  Endpoints

	baseCtx    context.Context
	baseCancel context.CancelFunc

	mu        sync.Mutex
	cfg       Config
	knownPeer map[string]bool
	transfers map[string]context.CancelFunc
}

// NewDispatcher creates a Dispatcher bound to bridge.
func NewDispatcher(bridge *protocol.Bridge, redactor *protocol.Redactor, deviceName string, ep Endpoints) *Dispatcher {
	baseCtx, baseCancel := context.WithCancel(context.Background())
	return &Dispatcher{
		bridge:     bridge,
		redactor:   redactor,
		deviceName: strings.TrimSpace(deviceName),
		endpoints:  ep,
		baseCtx:    baseCtx,
		baseCancel: baseCancel,
		cfg:        ParseConfig(nil),
		knownPeer:  make(map[string]bool),
		transfers:  make(map[string]context.CancelFunc),
	}
}

// ApplyConfig updates active settings, refreshes redactor secrets, and syncs virtual peers.
func (d *Dispatcher) ApplyConfig(values map[string]any) {
	cfg := ParseConfig(values)
	d.redactor.SetSecrets(cfg.SecretValues()...)

	d.mu.Lock()
	d.cfg = cfg
	d.mu.Unlock()

	d.SyncPeers()
	go d.publishUI()
}

// SyncPeers emits peer / peer_gone events so NekoDrop reflects currently active virtual targets.
func (d *Dispatcher) SyncPeers() {
	d.mu.Lock()
	cfg := d.cfg
	prev := make(map[string]bool, len(d.knownPeer))
	for k, v := range d.knownPeer {
		prev[k] = v
	}
	specs := cfg.VirtualPeers()
	next := make(map[string]bool, len(specs))
	for _, s := range specs {
		next[s.ID] = true
	}
	d.knownPeer = next
	d.mu.Unlock()

	for id := range prev {
		if !next[id] {
			_ = d.bridge.EmitPeerGone(id)
		}
	}
	for _, s := range specs {
		_ = d.bridge.EmitPeer(s.ID, s.Name, s.Model)
	}
}

// Cancel cancels an active send or send_urls transfer by id.
func (d *Dispatcher) Cancel(id string) {
	d.mu.Lock()
	cancel := d.transfers[id]
	d.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

// CancelAll cancels all in-flight transfers (used during quit).
func (d *Dispatcher) CancelAll() {
	d.baseCancel()
	d.mu.Lock()
	cancels := make([]context.CancelFunc, 0, len(d.transfers))
	for _, fn := range d.transfers {
		cancels = append(cancels, fn)
	}
	d.mu.Unlock()
	for _, fn := range cancels {
		fn()
	}
}

func (d *Dispatcher) notifySuccess(text string) {
	ctx, cancel := context.WithTimeout(d.baseCtx, 3*time.Second)
	defer cancel()
	_ = d.bridge.CallNotify(ctx, "Push Sent", text)
}

func (d *Dispatcher) registerTransfer(id string) (context.Context, func()) {
	ctx, cancel := context.WithCancel(d.baseCtx)
	d.mu.Lock()
	if old := d.transfers[id]; old != nil {
		old()
	}
	d.transfers[id] = cancel
	d.mu.Unlock()

	cleanup := func() {
		cancel()
		d.mu.Lock()
		delete(d.transfers, id)
		d.mu.Unlock()
	}
	return ctx, cleanup
}

func (d *Dispatcher) title(cfg Config) string {
	if cfg.IncludeDeviceName && d.deviceName != "" {
		return "NekoDrop · " + d.deviceName
	}
	return "NekoDrop"
}

// SendURLs dispatches one or more URLs to the selected virtual peer.
func (d *Dispatcher) SendURLs(id, peer string, urls []string) {
	ctx, cleanup := d.registerTransfer(id)
	defer cleanup()

	d.mu.Lock()
	cfg := d.cfg
	d.mu.Unlock()

	if peer == PeerSetup {
		d.showSetupDialog(ctx)
		_ = d.bridge.EmitSend(id, "failed", 0, 1, "No push targets configured")
		return
	}

	if len(urls) == 0 {
		_ = d.bridge.EmitSend(id, "failed", 0, 0, "No URLs provided")
		return
	}

	targets, err := resolveTargets(cfg, peer)
	if err != nil {
		_ = d.bridge.EmitSend(id, "failed", 0, int64(len(urls)), err.Error())
		return
	}

	total := int64(len(urls))
	_ = d.bridge.EmitSend(id, "sending", 0, total, "")

	subject := d.title(cfg)
	message := strings.Join(urls, "\n")
	primaryURL := urls[0]

	n := notify.New()
	for _, t := range targets {
		n.UseServices(d.notifierForTarget(cfg, t, primaryURL, urls))
	}
	if err := n.Send(ctx, subject, message); err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(ctx.Err(), context.Canceled) {
			_ = d.bridge.EmitSend(id, "cancelled", 0, total, "Cancelled")
			return
		}
		d.redactor.Logf("send_urls failed (%s -> %s): %v", id, peer, err)
		_ = d.bridge.EmitSend(id, "failed", 0, total, err.Error())
		return
	}

	_ = d.bridge.EmitSend(id, "sent", total, total, "")
	d.notifySuccess(fmt.Sprintf("Pushed %d URL(s) to %s", len(urls), peerDisplayName(peer)))
}

// SendFiles dispatches files to the selected virtual peer.
func (d *Dispatcher) SendFiles(id, peer string, files []string) {
	ctx, cleanup := d.registerTransfer(id)
	defer cleanup()

	d.mu.Lock()
	cfg := d.cfg
	d.mu.Unlock()

	if peer == PeerSetup {
		d.showSetupDialog(ctx)
		_ = d.bridge.EmitSend(id, "failed", 0, 1, "No push targets configured")
		return
	}

	if len(files) == 0 {
		_ = d.bridge.EmitSend(id, "failed", 0, 0, "No files provided")
		return
	}

	targets, err := resolveTargets(cfg, peer)
	if err != nil {
		_ = d.bridge.EmitSend(id, "failed", 0, 0, err.Error())
		return
	}

	var totalBytes int64
	for _, f := range files {
		st, err := os.Stat(f)
		if err != nil {
			_ = d.bridge.EmitSend(id, "failed", 0, 0, fmt.Sprintf("cannot access %s: %v", filepath.Base(f), err))
			return
		}
		if st.IsDir() {
			_ = d.bridge.EmitSend(id, "failed", 0, 0, fmt.Sprintf("directories are not supported (%s)", filepath.Base(f)))
			return
		}
		totalBytes += st.Size()
	}

	_ = d.bridge.EmitSend(id, "sending", 0, totalBytes, "")

	title := d.title(cfg)
	tracker := protocol.NewProgressTracker(d.bridge, id, totalBytes)
	targetCount := int64(len(targets))
	var accumMu sync.Mutex
	var accumBytes int64
	reportBytes := func(n int64) {
		if n <= 0 {
			return
		}
		accumMu.Lock()
		prevScaled := accumBytes / targetCount
		accumBytes += n
		nextScaled := accumBytes / targetCount
		accumMu.Unlock()
		if delta := nextScaled - prevScaled; delta > 0 {
			tracker.Add(delta)
		}
	}

	var wg sync.WaitGroup
	var errMu sync.Mutex
	var errs []string

	for _, t := range targets {
		target := t
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := d.sendFilesToTarget(ctx, cfg, target, title, files, reportBytes); err != nil {
				errMu.Lock()
				errs = append(errs, fmt.Sprintf("%s: %v", target, err))
				errMu.Unlock()
			}
		}()
	}
	wg.Wait()

	if len(errs) > 0 {
		if errors.Is(ctx.Err(), context.Canceled) {
			_ = d.bridge.EmitSend(id, "cancelled", 0, totalBytes, "Cancelled")
			return
		}
		joined := strings.Join(errs, "; ")
		d.redactor.Logf("send failed (%s -> %s): %s", id, peer, joined)
		_ = d.bridge.EmitSend(id, "failed", 0, totalBytes, joined)
		return
	}

	_ = d.bridge.EmitSend(id, "sent", totalBytes, totalBytes, "")
	d.notifySuccess(fmt.Sprintf("Pushed %d file(s) to %s", len(files), peerDisplayName(peer)))
}

func (d *Dispatcher) sendFilesToTarget(ctx context.Context, cfg Config, target, title string, files []string, onRead func(int64)) error {
	for _, filePath := range files {
		if err := ctx.Err(); err != nil {
			return err
		}
		switch target {
		case PeerTelegram:
			if err := sendTelegramFile(ctx, cfg, d.endpoints, title, filePath, onRead); err != nil {
				return err
			}
		case PeerNtfy:
			ntfySvc := NewNtfyService(cfg.NtfyServer, cfg.NtfyTopic, cfg.NtfyToken, d.endpoints.httpClient())
			if err := ntfySvc.SendFile(ctx, title, filePath, onRead); err != nil {
				return err
			}
		case PeerDiscord:
			if err := sendDiscordFile(ctx, cfg, d.endpoints, title, filePath, onRead); err != nil {
				return err
			}
		case PeerBark, PeerSlack, PeerFeishu, PeerDingTalk, PeerWebhook:
			textBody, size, ok, err := readShortTextFile(filePath)
			if err != nil {
				return err
			}
			if !ok {
				return unsupportedBinaryError(target)
			}
			if onRead != nil && size > 0 {
				onRead(size)
			}
			subject := fmt.Sprintf("%s · %s", title, filepath.Base(filePath))
			n := notify.NewWithServices(d.notifierForTarget(cfg, target, "", nil))
			if err := n.Send(ctx, subject, textBody); err != nil {
				return err
			}
		default:
			return fmt.Errorf("unknown push target %q", target)
		}
	}
	return nil
}

func (d *Dispatcher) notifierForTarget(cfg Config, target, primaryURL string, allURLs []string) notify.Notifier {
	switch target {
	case PeerTelegram:
		return newTelegramNotifier(cfg, d.endpoints)
	case PeerBark:
		return newBarkNotifier(cfg, d.endpoints, primaryURL)
	case PeerNtfy:
		svc := NewNtfyService(cfg.NtfyServer, cfg.NtfyTopic, cfg.NtfyToken, d.endpoints.httpClient())
		if primaryURL != "" {
			svc.WithClickURL(primaryURL)
		}
		return svc
	case PeerFeishu:
		return newFeishuNotifier(cfg, d.endpoints, allURLs)
	case PeerDiscord:
		return newDiscordNotifier(cfg, d.endpoints)
	case PeerSlack:
		return newSlackNotifier(cfg, d.endpoints)
	case PeerDingTalk:
		return newDingTalkNotifier(cfg, d.endpoints)
	case PeerWebhook:
		return newCustomWebhookNotifier(cfg, d.endpoints)
	default:
		return notifierAdapter(func(context.Context, string, string) error {
			return fmt.Errorf("unknown push target %q", target)
		})
	}
}

func (d *Dispatcher) publishUI() {
	ctx, cancel := context.WithTimeout(d.baseCtx, 2*time.Second)
	defer cancel()

	d.mu.Lock()
	active := d.cfg.ActiveTargets()
	d.mu.Unlock()

	if len(active) == 0 {
		_ = d.bridge.CallSetBar(ctx, true, "No push targets configured", "warn", []protocol.BarAction{
			{ID: "setup", Label: "Setup Guide", Primary: true},
		})
		_ = d.bridge.CallSetMenu(ctx, []protocol.MenuItem{
			{ID: "setup", Label: "Configure push targets…"},
		}, []protocol.MenuItem{})
		return
	}

	_ = d.bridge.CallSetBar(ctx, true, fmt.Sprintf("%d push target(s) ready", len(active)), "ok", []protocol.BarAction{
		{ID: "test", Label: "Test Push"},
		{ID: "setup", Label: "Guide"},
	})
	_ = d.bridge.CallSetMenu(ctx, []protocol.MenuItem{
		{ID: "test", Label: "Send test push"},
		{ID: "setup", Label: "Push setup guide"},
	}, []protocol.MenuItem{
		{ID: "test_peer", Label: "Send test message"},
	})
}

// HandleUIAction handles user clicks from the interactive bar, tray menu, or device menu.
func (d *Dispatcher) HandleUIAction(source, id, peer string) {
	ctx, cancel := context.WithTimeout(d.baseCtx, 30*time.Second)
	defer cancel()

	switch id {
	case "setup":
		d.showSetupDialog(ctx)
	case "test", "test_peer":
		d.mu.Lock()
		cfg := d.cfg
		d.mu.Unlock()
		targetPeer := PeerAll
		if id == "test_peer" && peer != "" {
			targetPeer = peer
		}
		targets, err := resolveTargets(cfg, targetPeer)
		if err != nil {
			d.showSetupDialog(ctx)
			return
		}
		n := notify.New()
		msg := fmt.Sprintf("Test message from %s", d.title(cfg))
		for _, t := range targets {
			n.UseServices(d.notifierForTarget(cfg, t, "", nil))
		}
		if err := n.Send(ctx, d.title(cfg), msg); err != nil {
			_ = d.bridge.CallNotify(ctx, "Push Test Failed", d.redactor.Redact(err.Error()))
			return
		}
		d.notifySuccess(fmt.Sprintf("Test sent to %s", peerDisplayName(targetPeer)))
	}
}

func (d *Dispatcher) showSetupDialog(ctx context.Context) {
	_, _ = d.bridge.CallShowDialog(
		ctx,
		"Push Setup Required",
		"No chat or notification targets are configured yet.\n\nOpen NekoDrop Settings → Plugins → Chat & Notification Push to enable Telegram, Bark, ntfy, Feishu/Lark, Discord, Slack, DingTalk, or a custom webhook.",
		[]string{"OK"},
		nil,
	)
}

func resolveTargets(cfg Config, peer string) ([]string, error) {
	active := cfg.ActiveTargets()
	if len(active) == 0 {
		return nil, errors.New("no push targets configured")
	}
	if peer == PeerAll {
		return active, nil
	}
	for _, a := range active {
		if a == peer {
			return []string{a}, nil
		}
	}
	return nil, fmt.Errorf("push target %q is not configured or enabled", peer)
}

func peerDisplayName(peer string) string {
	if peer == PeerAll {
		return "All Push Targets"
	}
	return peerSpecForTarget(peer).Name
}

func readShortTextFile(path string) (content string, size int64, isShortText bool, err error) {
	st, err := os.Stat(path)
	if err != nil {
		return "", 0, false, err
	}
	if st.Size() > MaxShortTextFileBytes {
		return "", st.Size(), false, nil
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return "", 0, false, err
	}
	if len(data) > MaxShortTextFileBytes || bytes.Contains(data, []byte{0}) || !utf8.Valid(data) {
		return "", int64(len(data)), false, nil
	}
	if len(data) == 0 {
		return "(empty file)", 0, true, nil
	}
	return string(data), int64(len(data)), true, nil
}

func unsupportedBinaryError(target string) error {
	switch target {
	case PeerBark:
		return errors.New("Bark only supports URLs and short text files (<4 KB)")
	case PeerSlack:
		return errors.New("Slack incoming webhooks only support URLs and short text files (<4 KB)")
	case PeerFeishu:
		return errors.New("Feishu webhooks only support URLs and short text files (<4 KB)")
	case PeerDingTalk:
		return errors.New("DingTalk webhooks only support URLs and short text files (<4 KB)")
	case PeerWebhook:
		return errors.New("Custom webhooks only support URLs and short text files (<4 KB)")
	default:
		return errors.New("Target only supports URLs and short text files (<4 KB)")
	}
}
