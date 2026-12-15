// SPDX-FileCopyrightText: 2026 CERN
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"io"
	"log/slog"
	"path/filepath"
	"strings"
	"testing"

	"cvmfs.io/prepub/pkg/observe"
)

// Every refusal returns before anything is opened or bound, so a listener that
// is ever moved above them fails this test.
func TestRunRefusals(t *testing.T) {
	obs := &observe.Provider{Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	type args struct{ site, ws, cert, key, control, tokens, revoked, master string }
	base := func(t *testing.T) args {
		return args{
			site: "cern", ws: ":0", cert: "cert.pem", key: "key.pem", control: "127.0.0.1:0",
			tokens: "pairing.json", revoked: filepath.Join(t.TempDir(), "revoked.json"),
			master: "bits-admin",
		}
	}
	for _, tc := range []struct {
		name   string
		mutate func(*args)
		want   string
	}{
		{"no site", func(a *args) { a.site = "" }, "site id is required"},
		{"a site that is not a topic segment", func(a *args) { a.site = "a/b" }, "site id"},
		{"no master", func(a *args) { a.master = "" }, "master node id is required"},
		{"a master that is not a topic segment", func(a *args) { a.master = "a/b" }, "master node id"},
		{"no certificate", func(a *args) { a.cert = "" }, "tls-cert"},
		{"no key", func(a *args) { a.key = "" }, "tls-key"},
		{"no pairing tokens", func(a *args) { a.tokens = "" }, "enroll-tokens"},
		{"no revocation list", func(a *args) { a.revoked = "" }, "revoked"},
	} {
		a := base(t)
		tc.mutate(&a)
		t.Setenv("BITS_CONTROL_TOKEN_SECRET", "0123456789abcdef0123456789abcdef")
		err := run(a.site, a.ws, a.cert, a.key, a.control, a.tokens, a.revoked, a.master, obs)
		if err == nil {
			t.Errorf("%s: must be refused", tc.name)
			continue
		}
		if !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: error should mention %q: %v", tc.name, tc.want, err)
		}
	}

	// The token secret is checked too, after the paths.
	a := base(t)
	t.Setenv("BITS_CONTROL_TOKEN_SECRET", "tooshort")
	if err := run(a.site, a.ws, a.cert, a.key, a.control, a.tokens, a.revoked, a.master, obs); err == nil ||
		!strings.Contains(err.Error(), "BITS_CONTROL_TOKEN_SECRET") {
		t.Errorf("a short token secret must be refused: %v", err)
	}
}
