package protocol

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"strings"
	"testing"
	"time"
)

func TestParseArgsIgnoresUnknownFlags(t *testing.T) {
	opts := ParseArgs([]string{
		"--unknown-flag",
		"--address", "192.168.1.10",
		"--extra", "ignored-val",
		"--name", "Workstation",
		"--folder", `E:\nekodrop`,
		"--prefix", "24",
		"--data", `C:\temp\data`,
	})
	if opts.Address != "192.168.1.10" {
		t.Fatalf("Address = %q, want 192.168.1.10", opts.Address)
	}
	if opts.DeviceName != "Workstation" {
		t.Fatalf("DeviceName = %q, want Workstation", opts.DeviceName)
	}
	if opts.Folder != `E:\nekodrop` {
		t.Fatalf("Folder = %q, want E:\\nekodrop", opts.Folder)
	}
	if opts.Prefix != 24 {
		t.Fatalf("Prefix = %d, want 24", opts.Prefix)
	}
	if opts.DataFolder != `C:\temp\data` {
		t.Fatalf("DataFolder = %q, want C:\\temp\\data", opts.DataFolder)
	}
}

func TestRedactorScrubsSecretsFromLogsAndEvents(t *testing.T) {
	var errBuf bytes.Buffer
	var outBuf bytes.Buffer
	red := NewRedactor(&errBuf)
	red.SetSecrets(
		"123456:SECRET_TG_TOKEN",
		"bark-secret-key",
		"tk_ntfy_secret",
		"https://discord.com/api/webhooks/999/DISC_SECRET",
		"https://oapi.dingtalk.com/robot/send?access_token=DING_TOK&secret=DING_SEC",
	)

	red.Logf("failed calling https://discord.com/api/webhooks/999/DISC_SECRET and bot123456:SECRET_TG_TOKEN")
	if strings.Contains(errBuf.String(), "DISC_SECRET") || strings.Contains(errBuf.String(), "SECRET_TG_TOKEN") {
		t.Fatalf("stderr leaked secret: %s", errBuf.String())
	}
	if !strings.Contains(errBuf.String(), "[REDACTED]") {
		t.Fatalf("expected [REDACTED] in stderr: %s", errBuf.String())
	}

	b := NewBridge(strings.NewReader(""), &outBuf, red)
	err := b.EmitSend("tx1", "failed", 0, 10, "Post \"https://oapi.dingtalk.com/robot/send?access_token=DING_TOK&secret=DING_SEC\": DING_SEC bark-secret-key tk_ntfy_secret")
	if err != nil {
		t.Fatal(err)
	}
	line := outBuf.String()
	for _, secret := range []string{"DING_TOK", "DING_SEC", "bark-secret-key", "tk_ntfy_secret"} {
		if strings.Contains(line, secret) {
			t.Fatalf("stdout send event leaked %q: %s", secret, line)
		}
	}
}

func TestBridgeDialogAndNotifyWithNullReplyFields(t *testing.T) {
	inR, inW := io.Pipe()
	outR, outW := io.Pipe()
	var errBuf bytes.Buffer
	red := NewRedactor(&errBuf)

	b := NewBridge(inR, outW, red)
	readDone := make(chan error, 1)
	go func() {
		readDone <- b.ReadCommands(func(cmd Command) {
			if cmd.Do == "quit" {
				b.Stop()
			}
		})
	}()

	var captured []string
	hostDone := make(chan struct{})
	go func() {
		defer close(hostDone)
		defer func() { _ = inW.Close() }()
		sc := bufio.NewScanner(outR)
		for sc.Scan() {
			line := sc.Text()
			captured = append(captured, line)
			var msg map[string]any
			if err := json.Unmarshal([]byte(line), &msg); err != nil {
				continue
			}
			seq := int64(msg["seq"].(float64))
			switch seq {
			case 1:
				_, _ = io.WriteString(inW, `{"do":"reply","seq":1,"ok":true,"error":null,"text":null,"button":null}`+"\n")
			case 2:
				_, _ = io.WriteString(inW, `{"do":"reply","seq":2,"ok":false,"error":"too often","text":null,"button":null}`+"\n")
			case 3:
				_, _ = io.WriteString(inW, `{"do":"reply","seq":3,"ok":true,"error":null,"text":"hello","button":0}`+"\n")
				_, _ = io.WriteString(inW, `{"do":"quit"}`+"\n")
				return
			}
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	if err := b.CallNotify(ctx, "Title", "Body"); err != nil {
		t.Fatalf("CallNotify seq 1 failed: %v", err)
	}
	// seq 2 returns "too often" -> CallNotify must ignore gracefully.
	if err := b.CallNotify(ctx, "Title2", "Body2"); err != nil {
		t.Fatalf("CallNotify seq 2 should ignore too often, got: %v", err)
	}
	rep, err := b.CallShowDialog(ctx, "Setup", "Configure targets", []string{"OK"}, nil)
	if err != nil {
		t.Fatalf("CallShowDialog seq 3 failed: %v", err)
	}
	if !rep.OK || rep.Text != "hello" || rep.Button == nil || *rep.Button != 0 {
		t.Fatalf("unexpected dialog reply: %+v", rep)
	}
	_ = outW.Close()
	<-hostDone
	if err := <-readDone; err != nil {
		t.Fatalf("ReadCommands returned error: %v", err)
	}

	if len(captured) != 3 {
		t.Fatalf("expected 3 calls written, got %d: %v", len(captured), captured)
	}
	var first map[string]any
	if err := json.Unmarshal([]byte(captured[0]), &first); err != nil {
		t.Fatal(err)
	}
	if first["call"] != "notify" {
		t.Fatalf("expected notify call, got %v", first["call"])
	}
}
