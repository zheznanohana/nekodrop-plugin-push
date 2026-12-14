package protocol

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"
)

// Command represents one NDJSON line sent from NekoDrop host to the plugin on stdin.
type Command struct {
	Do      string         `json:"do"`
	Values  map[string]any `json:"values,omitempty"`
	On      bool           `json:"on,omitempty"`
	Address string         `json:"address,omitempty"`
	Prefix  int            `json:"prefix,omitempty"`
	ID      string         `json:"id,omitempty"`
	Source  string         `json:"source,omitempty"`
	Peer    string         `json:"peer,omitempty"`
	Files   []string       `json:"files,omitempty"`
	URLs    []string       `json:"urls,omitempty"`
	Accept  bool           `json:"accept,omitempty"`

	Seq    int64   `json:"seq,omitempty"`
	OK     bool    `json:"ok,omitempty"`
	Error  *string `json:"error,omitempty"`
	Text   *string `json:"text,omitempty"`
	Button *int    `json:"button,omitempty"`
}

// Reply is the decoded host answer to a plugin call.
type Reply struct {
	Seq    int64
	OK     bool
	Error  string
	Text   string
	Button *int
}

// BarAction describes one button in a `set_bar` call.
type BarAction struct {
	ID      string `json:"id"`
	Label   string `json:"label"`
	Primary bool   `json:"primary,omitempty"`
	Enabled *bool  `json:"enabled,omitempty"`
}

// MenuItem describes one entry in a `set_menu` call.
type MenuItem struct {
	ID      string `json:"id"`
	Label   string `json:"label"`
	Checked bool   `json:"checked,omitempty"`
	Enabled *bool  `json:"enabled,omitempty"`
}

// DialogInput describes an optional text input field for show_dialog.
type DialogInput struct {
	Label     string `json:"label"`
	Value     string `json:"value,omitempty"`
	MaxLength int    `json:"maxLength,omitempty"`
}

// Bridge manages UTF-8 NDJSON I/O between NekoDrop and the plugin.
type Bridge struct {
	in       io.Reader
	out      io.Writer
	redactor *Redactor

	writeMu sync.Mutex
	seqGen  atomic.Int64

	pendingMu sync.Mutex
	pending   map[int64]chan Reply

	stopOnce sync.Once
	stopCh   chan struct{}
}

// NewBridge creates a Bridge reading commands from in and writing events/calls to out.
func NewBridge(in io.Reader, out io.Writer, redactor *Redactor) *Bridge {
	if redactor == nil {
		redactor = NewRedactor(nil)
	}
	return &Bridge{
		in:       in,
		out:      out,
		redactor: redactor,
		pending:  make(map[int64]chan Reply),
		stopCh:   make(chan struct{}),
	}
}

// Stop signals ReadCommands to exit after the current command finishes.
func (b *Bridge) Stop() {
	b.stopOnce.Do(func() {
		close(b.stopCh)
	})
}

func (b *Bridge) writeJSON(v any) error {
	data, err := json.Marshal(v)
	if err != nil {
		return err
	}
	data = append(data, '\n')
	b.writeMu.Lock()
	defer b.writeMu.Unlock()
	_, err = b.out.Write(data)
	return err
}

// EmitPeer emits an NPP-User "peer" event.
func (b *Bridge) EmitPeer(id, name, model string) error {
	if id == "" || len(id) > 200 {
		return fmt.Errorf("invalid peer id length")
	}
	return b.writeJSON(struct {
		Event string `json:"event"`
		ID    string `json:"id"`
		Name  string `json:"name"`
		Model string `json:"model"`
	}{
		Event: "peer",
		ID:    id,
		Name:  name,
		Model: model,
	})
}

// EmitPeerGone emits an NPP-User "peer_gone" event.
func (b *Bridge) EmitPeerGone(id string) error {
	if id == "" {
		return nil
	}
	return b.writeJSON(struct {
		Event string `json:"event"`
		ID    string `json:"id"`
	}{
		Event: "peer_gone",
		ID:    id,
	})
}

// EmitSend emits an NPP-User "send" event, redacting any secret material from reason.
func (b *Bridge) EmitSend(id, state string, done, total int64, reason string) error {
	if reason != "" {
		reason = b.redactor.Redact(reason)
		reason = truncateRunes(reason, 400)
	}
	payload := struct {
		Event  string `json:"event"`
		ID     string `json:"id"`
		State  string `json:"state"`
		Done   int64  `json:"done"`
		Total  int64  `json:"total"`
		Reason string `json:"reason,omitempty"`
	}{
		Event:  "send",
		ID:     id,
		State:  state,
		Done:   done,
		Total:  total,
		Reason: reason,
	}
	return b.writeJSON(payload)
}

func (b *Bridge) doCall(ctx context.Context, payload map[string]any) (Reply, error) {
	seq := b.seqGen.Add(1)
	payload["seq"] = seq

	ch := make(chan Reply, 1)
	b.pendingMu.Lock()
	b.pending[seq] = ch
	b.pendingMu.Unlock()

	defer func() {
		b.pendingMu.Lock()
		delete(b.pending, seq)
		b.pendingMu.Unlock()
	}()

	if err := b.writeJSON(payload); err != nil {
		return Reply{}, err
	}

	select {
	case <-ctx.Done():
		return Reply{}, ctx.Err()
	case <-b.stopCh:
		return Reply{}, context.Canceled
	case rep := <-ch:
		return rep, nil
	}
}

// CallNotify invokes the host "notify" call, ignoring rate-limit and permission refusals gracefully.
func (b *Bridge) CallNotify(ctx context.Context, title, text string) error {
	title = truncateRunes(b.redactor.Redact(title), 64)
	text = truncateRunes(b.redactor.Redact(text), 256)
	rep, err := b.doCall(ctx, map[string]any{
		"call":  "notify",
		"title": title,
		"text":  text,
	})
	if err != nil {
		return err
	}
	if !rep.OK {
		if isIgnorableNotifyError(rep.Error) {
			return nil
		}
		return errors.New(b.redactor.Redact(rep.Error))
	}
	return nil
}

func isIgnorableNotifyError(errMsg string) bool {
	return errMsg == "too often" ||
		strings.HasPrefix(errMsg, "permission: ") ||
		strings.HasPrefix(errMsg, "not shown:")
}

// CallShowDialog invokes the host "show_dialog" call.
func (b *Bridge) CallShowDialog(ctx context.Context, title, text string, buttons []string, input *DialogInput) (Reply, error) {
	title = truncateRunes(b.redactor.Redact(title), 64)
	text = truncateRunes(b.redactor.Redact(text), 1000)

	cleanButtons := make([]string, 0, len(buttons))
	for _, btn := range buttons {
		if len(cleanButtons) >= 3 {
			break
		}
		cleanButtons = append(cleanButtons, truncateRunes(b.redactor.Redact(btn), 24))
	}
	payload := map[string]any{
		"call":  "show_dialog",
		"title": title,
		"text":  text,
	}
	if len(cleanButtons) > 0 {
		payload["buttons"] = cleanButtons
	}
	if input != nil {
		in := *input
		in.Label = truncateRunes(b.redactor.Redact(in.Label), 64)
		in.Value = b.redactor.Redact(in.Value)
		payload["input"] = in
	}

	rep, err := b.doCall(ctx, payload)
	if err != nil {
		return Reply{}, err
	}
	if !rep.OK {
		return rep, errors.New(b.redactor.Redact(rep.Error))
	}
	return rep, nil
}

// CallSetBar updates the plugin's interactive bar in the main panel (permission `ui-bar`).
func (b *Bridge) CallSetBar(ctx context.Context, visible bool, text, tone string, actions []BarAction) error {
	payload := map[string]any{
		"call":    "set_bar",
		"visible": visible,
	}
	if visible {
		payload["text"] = truncateRunes(b.redactor.Redact(text), 80)
		if tone != "" {
			payload["tone"] = tone
		}
		if len(actions) > 0 {
			payload["actions"] = actions
		}
	}
	rep, err := b.doCall(ctx, payload)
	if err != nil {
		return err
	}
	if !rep.OK && !strings.HasPrefix(rep.Error, "permission:") {
		return errors.New(b.redactor.Redact(rep.Error))
	}
	return nil
}

// CallSetMenu registers tray and device menu items (permission `ui-menu`).
func (b *Bridge) CallSetMenu(ctx context.Context, tray, peer []MenuItem) error {
	payload := map[string]any{
		"call": "set_menu",
		"tray": tray,
		"peer": peer,
	}
	rep, err := b.doCall(ctx, payload)
	if err != nil {
		return err
	}
	if !rep.OK && !strings.HasPrefix(rep.Error, "permission:") {
		return errors.New(b.redactor.Redact(rep.Error))
	}
	return nil
}

// DispatchReply routes a host "reply" command to the waiting caller.
func (b *Bridge) DispatchReply(cmd Command) {
	seq := cmd.Seq
	if seq == 0 && cmd.ID != "" {
		if parsed, err := strconv.ParseInt(cmd.ID, 10, 64); err == nil {
			seq = parsed
		}
	}
	if seq == 0 {
		return
	}
	rep := Reply{
		Seq:    seq,
		OK:     cmd.OK,
		Button: cmd.Button,
	}
	if cmd.Error != nil {
		rep.Error = *cmd.Error
	}
	if cmd.Text != nil {
		rep.Text = *cmd.Text
	}

	b.pendingMu.Lock()
	ch := b.pending[seq]
	b.pendingMu.Unlock()
	if ch != nil {
		select {
		case ch <- rep:
		default:
		}
	}
}

// ReadCommands reads NDJSON commands from stdin until EOF or error, invoking handler for non-reply commands.
// Replies are dispatched automatically so synchronous calls inside handlers don't deadlock.
func (b *Bridge) ReadCommands(handler func(Command)) error {
	scanner := bufio.NewScanner(b.in)
	scanner.Buffer(make([]byte, 64*1024), 4*1024*1024)
	for scanner.Scan() {
		line := strings.TrimSpace(strings.TrimPrefix(scanner.Text(), "\ufeff"))
		if line == "" {
			continue
		}
		var cmd Command
		if err := json.Unmarshal([]byte(line), &cmd); err != nil {
			b.redactor.Logf("invalid stdin json: %v", err)
			continue
		}
		if cmd.Do == "reply" {
			b.DispatchReply(cmd)
			continue
		}
		if handler != nil {
			handler(cmd)
		}
		select {
		case <-b.stopCh:
			return nil
		default:
		}
	}
	return scanner.Err()
}

// ProgressTracker throttles "sending" progress events to ~200 ms or >= 1% delta.
type ProgressTracker struct {
	bridge   *Bridge
	id       string
	total    int64
	mu       sync.Mutex
	done     int64
	lastSent int64
	lastAt   time.Time
}

// NewProgressTracker creates a ProgressTracker for transfer id.
func NewProgressTracker(bridge *Bridge, id string, total int64) *ProgressTracker {
	return &ProgressTracker{
		bridge: bridge,
		id:     id,
		total:  total,
	}
}

// Add increments done bytes and emits a throttled "sending" event if threshold elapsed.
func (p *ProgressTracker) Add(n int64) {
	if n <= 0 {
		return
	}
	p.mu.Lock()
	p.done += n
	done := p.done
	total := p.total
	now := time.Now()

	shouldEmit := false
	if total <= 0 {
		if now.Sub(p.lastAt) >= 200*time.Millisecond {
			shouldEmit = true
		}
	} else {
		pctDelta := float64(done-p.lastSent) / float64(total)
		if now.Sub(p.lastAt) >= 200*time.Millisecond || pctDelta >= 0.01 {
			shouldEmit = true
		}
	}
	if shouldEmit {
		p.lastSent = done
		p.lastAt = now
	}
	p.mu.Unlock()

	if shouldEmit {
		_ = p.bridge.EmitSend(p.id, "sending", done, total, "")
	}
}

func truncateRunes(s string, max int) string {
	if max <= 0 || utf8.RuneCountInString(s) <= max {
		return s
	}
	runes := []rune(s)
	return string(runes[:max])
}
