package main

import (
	"io"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/zheznanohana/nekodrop-plugin-push/internal/protocol"
	"github.com/zheznanohana/nekodrop-plugin-push/internal/push"
)

func main() {
	code := run(os.Args[1:], os.Stdin, os.Stdout, os.Stderr)
	_ = os.Stdout.Sync()
	os.Exit(code)
}

func run(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	opts := protocol.ParseArgs(args)
	redactor := protocol.NewRedactor(stderr)
	bridge := protocol.NewBridge(stdin, stdout, redactor)

	httpClient := &http.Client{
		Timeout: 60 * time.Second,
	}
	disp := push.NewDispatcher(bridge, redactor, opts.DeviceName, push.Endpoints{
		HTTPClient: httpClient,
	})

	var inflight sync.WaitGroup

	err := bridge.ReadCommands(func(cmd protocol.Command) {
		switch cmd.Do {
		case "config":
			disp.ApplyConfig(cmd.Values)
		case "look":
			if cmd.On {
				disp.SyncPeers()
			}
		case "network":
			httpClient.CloseIdleConnections()
			redactor.Logf("network updated: address=%q prefix=%d", cmd.Address, cmd.Prefix)
		case "send":
			inflight.Add(1)
			go func(c protocol.Command) {
				defer inflight.Done()
				disp.SendFiles(c.ID, c.Peer, c.Files)
			}(cmd)
		case "send_urls":
			inflight.Add(1)
			go func(c protocol.Command) {
				defer inflight.Done()
				disp.SendURLs(c.ID, c.Peer, c.URLs)
			}(cmd)
		case "cancel":
			disp.Cancel(cmd.ID)
		case "ui_action":
			inflight.Add(1)
			go func(c protocol.Command) {
				defer inflight.Done()
				disp.HandleUIAction(c.Source, c.ID, c.Peer)
			}(cmd)
		case "quit":
			disp.CancelAll()
			bridge.Stop()
		}
	})

	if err != nil {
		redactor.Logf("stdin read error: %v", err)
	}

	disp.CancelAll()
	done := make(chan struct{})
	go func() {
		inflight.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(750 * time.Millisecond):
	}
	return 0
}
