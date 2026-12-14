package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestRunNDJSONLifecycle(t *testing.T) {
	var hit bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hit = true
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	inR, inW := io.Pipe()
	outR, outW := io.Pipe()
	var stderr bytes.Buffer

	exitCh := make(chan int, 1)
	go func() {
		exitCh <- run([]string{"--address", "", "--name", "DeskPC", "--folder", "", "--prefix", "0", "--data", t.TempDir()},
			inR, outW, &stderr)
		_ = outW.Close()
	}()

	var lines []string
	readDone := make(chan struct{})
	go func() {
		defer close(readDone)
		sc := bufio.NewScanner(outR)
		for sc.Scan() {
			line := sc.Text()
			lines = append(lines, line)
			if strings.Contains(line, `"call":"notify"`) {
				var msg map[string]any
				if json.Unmarshal([]byte(line), &msg) == nil {
					seq := int64(msg["seq"].(float64))
					rep, _ := json.Marshal(map[string]any{"do": "reply", "seq": seq, "ok": true, "error": nil})
					_, _ = inW.Write(append(rep, '\n'))
				}
			}
			if strings.Contains(line, `"state":"sent"`) {
				_, _ = io.WriteString(inW, `{"do":"quit"}`+"\n")
			}
		}
	}()

	cfgJSON, _ := json.Marshal(map[string]any{
		"do": "config",
		"values": map[string]any{
			"ntfyEnabled":       true,
			"ntfyServer":        srv.URL,
			"ntfyTopic":         "e2e",
			"includeDeviceName": true,
		},
	})
	_, _ = inW.Write(append(cfgJSON, '\n'))
	_, _ = io.WriteString(inW, `{"do":"look","on":true}`+"\n")
	_, _ = io.WriteString(inW, `{"do":"network","address":"192.168.1.50","prefix":24}`+"\n")
	_, _ = io.WriteString(inW, `{"do":"send_urls","id":"tx-e2e","peer":"ntfy","urls":["https://example.org"]}`+"\n")

	code := <-exitCh
	_ = inW.Close()
	<-readDone

	if code != 0 {
		t.Fatalf("run exited with %d, stderr=%s", code, stderr.String())
	}
	if !hit {
		t.Fatalf("expected ntfy mock server hit during send_urls")
	}
	joined := strings.Join(lines, "\n")
	if !strings.Contains(joined, `"event":"peer"`) || !strings.Contains(joined, `"id":"ntfy"`) {
		t.Fatalf("missing ntfy peer in stdout: %s", joined)
	}
	if !strings.Contains(joined, `"state":"sent"`) {
		t.Fatalf("missing sent event in stdout: %s", joined)
	}
}
