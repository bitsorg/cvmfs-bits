// SPDX-FileCopyrightText: 2026 CERN
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"cvmfs.io/prepub/internal/controlplane"
)

func discardLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func writeTokens(t *testing.T, body string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "pairing.json")
	if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

const goodKey = "00112233445566778899aabbccddeeff" // 16 bytes

func TestLoadEnrollTokens(t *testing.T) {
	p := writeTokens(t, `{"h1":"`+goodKey+`","h2":"`+goodKey+`"}`)
	store, err := loadEnrollTokens(p, "bits-admin", controlplane.NewRevocation(), discardLogger())
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := store.Key("h1"); !ok {
		t.Error("a provisioned host must have a key")
	}
	if _, ok := store.Key("h3"); ok {
		t.Error("an unprovisioned host must have none")
	}
}

func TestLoadEnrollTokensRefusals(t *testing.T) {
	for _, tc := range []struct{ name, body, want string }{
		// Whoever held this would enrol as the administrator.
		{"the administrator", `{"bits-admin":"` + goodKey + `"}`, "administrator"},
		{"a malformed host id", `{"h1/#":"` + goodKey + `"}`, "topic segment"},
		{"a key that is not hex", `{"h1":"nothex"}`, "not hex"},
		{"a key that is too short", `{"h1":"0011"}`, "bytes"},
		{"a file that is not an object", `["h1"]`, "pairing tokens"},
	} {
		_, err := loadEnrollTokens(writeTokens(t, tc.body), "bits-admin", controlplane.NewRevocation(), discardLogger())
		if err == nil {
			t.Errorf("%s: must be refused", tc.name)
			continue
		}
		if !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: error should say %q: %v", tc.name, tc.want, err)
		}
	}
	if _, err := loadEnrollTokens(filepath.Join(t.TempDir(), "absent.json"), "bits-admin", controlplane.NewRevocation(), discardLogger()); err == nil {
		t.Error("a missing file must be refused, not read as empty")
	}
}

// The store refuses the administrator and a revoked host on every lookup, so
// the gate survives a file that never named them.
func TestEnrollStoreGate(t *testing.T) {
	revoc := controlplane.NewRevocation()
	p := writeTokens(t, `{"h1":"`+goodKey+`","h2":"`+goodKey+`"}`)
	store, err := loadEnrollTokens(p, "bits-admin", revoc, discardLogger())
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := store.Key("bits-admin"); ok {
		t.Error("the administrator must never be served a pairing key")
	}
	if _, ok := store.Key(""); ok {
		t.Error("an empty node must never be served a pairing key")
	}
	if _, ok := store.Key("h1"); !ok {
		t.Fatal("a provisioned host must be served")
	}
	if err := revoc.Revoke("h1"); err != nil {
		t.Fatal(err)
	}
	if _, ok := store.Key("h1"); ok {
		t.Error("a revoked host must not be able to enrol again")
	}
	if _, ok := store.Key("h2"); !ok {
		t.Error("revoking one host must not affect another")
	}
}
