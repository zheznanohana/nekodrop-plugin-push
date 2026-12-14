package protocol

import (
	"fmt"
	"io"
	"net/url"
	"os"
	"sort"
	"strings"
	"sync"
)

const redactedMarker = "[REDACTED]"

// Redactor scrubs configured secrets (tokens, keys, webhook URLs) from logs,
// notifications, dialogs, and failure reason strings.
type Redactor struct {
	mu       sync.RWMutex
	replacer *strings.Replacer
	errOut   io.Writer
}

// NewRedactor creates a Redactor writing diagnostic logs to errOut (defaults to os.Stderr).
func NewRedactor(errOut io.Writer) *Redactor {
	if errOut == nil {
		errOut = os.Stderr
	}
	return &Redactor{errOut: errOut}
}

// SetSecrets updates the list of secret strings that must never appear in logs or events.
func (r *Redactor) SetSecrets(secrets ...string) {
	seen := make(map[string]struct{})
	add := func(s string) {
		s = strings.TrimSpace(s)
		if len(s) < 3 {
			return
		}
		seen[s] = struct{}{}
	}

	for _, raw := range secrets {
		s := strings.TrimSpace(raw)
		if s == "" {
			continue
		}
		add(s)
		if esc := url.QueryEscape(s); esc != s {
			add(esc)
		}
		if esc := url.PathEscape(s); esc != s {
			add(esc)
		}
		if u, err := url.Parse(s); err == nil && (u.Scheme == "http" || u.Scheme == "https") {
			q := u.Query()
			if tok := q.Get("access_token"); tok != "" {
				add(tok)
			}
			if sec := q.Get("secret"); sec != "" {
				add(sec)
			}
			if u.User != nil {
				if pw, ok := u.User.Password(); ok && pw != "" {
					add(pw)
				}
			}
		}
	}

	list := make([]string, 0, len(seen))
	for s := range seen {
		list = append(list, s)
	}
	// Replace longest secrets first so full webhook URLs are redacted before query substrings.
	sort.Slice(list, func(i, j int) bool {
		if len(list[i]) != len(list[j]) {
			return len(list[i]) > len(list[j])
		}
		return list[i] < list[j]
	})

	var replacer *strings.Replacer
	if len(list) > 0 {
		pairs := make([]string, 0, len(list)*2)
		for _, s := range list {
			pairs = append(pairs, s, redactedMarker)
		}
		replacer = strings.NewReplacer(pairs...)
	}

	r.mu.Lock()
	r.replacer = replacer
	r.mu.Unlock()
}

// Redact replaces all registered secrets in text with [REDACTED].
func (r *Redactor) Redact(text string) string {
	if r == nil || text == "" {
		return text
	}
	r.mu.RLock()
	rep := r.replacer
	r.mu.RUnlock()
	if rep == nil {
		return text
	}
	return rep.Replace(text)
}

// Logf writes a single redacted log line to stderr.
func (r *Redactor) Logf(format string, args ...any) {
	if r == nil {
		return
	}
	msg := fmt.Sprintf(format, args...)
	msg = r.Redact(strings.TrimRight(msg, "\r\n"))
	r.mu.RLock()
	w := r.errOut
	r.mu.RUnlock()
	if w != nil {
		_, _ = fmt.Fprintln(w, msg)
	}
}
