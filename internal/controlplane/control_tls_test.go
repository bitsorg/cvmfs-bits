// SPDX-FileCopyrightText: 2026 CERN
// SPDX-License-Identifier: Apache-2.0

package controlplane

import (
	"crypto/tls"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"cvmfs.io/prepub/internal/distribute/credential"
)

// TestRevokeHandlerAuth locks in the admin gate: only a publisher-minted token
// may revoke; no token or a receiver token is forbidden; the publisher cannot
// be revoked.
func TestRevokeHandlerAuth(t *testing.T) {
	secret := []byte("test-secret-at-least-32-bytes-long!!")
	m := credential.NewMinter(secret)
	revoc := NewRevocation()
	h := adminOnly(credential.NewVerifier(secret), "publisher", RevokeHandler(revoc, nil, nil, "publisher", discardLogger(), false))

	post := func(tok, body string) int {
		r := httptest.NewRequest(http.MethodPost, "/control/revoke", strings.NewReader(body))
		if tok != "" {
			r.Header.Set("Authorization", "Bearer "+tok)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w.Code
	}

	pubTok, _, _ := m.Mint("publisher", "control", "n1", time.Minute)
	recvTok, _, _ := m.Mint("stratum1-a", "control", "n2", time.Minute)

	if code := post("", `{"node":"stratum1-a"}`); code != http.StatusForbidden {
		t.Errorf("no token => want 403, got %d", code)
	}
	if code := post(recvTok, `{"node":"stratum1-b"}`); code != http.StatusForbidden {
		t.Errorf("receiver token must not revoke => want 403, got %d", code)
	}
	if revoc.IsRevoked("stratum1-a") || revoc.IsRevoked("stratum1-b") {
		t.Fatal("forbidden requests must not revoke anything")
	}
	if code := post(pubTok, `{"node":"stratum1-a"}`); code != http.StatusOK {
		t.Errorf("publisher token => want 200, got %d", code)
	}
	if !revoc.IsRevoked("stratum1-a") {
		t.Error("stratum1-a must be revoked after a valid admin revoke")
	}
	if code := post(pubTok, `{"node":"publisher"}`); code != http.StatusBadRequest {
		t.Errorf("revoking the publisher must be rejected => want 400, got %d", code)
	}
}

// The administrator is whoever the caller names, not a fixed identity: a token
// for another node is refused, and the named one may not be revoked.
func TestRevokeHandlerAdminIsNamed(t *testing.T) {
	secret := []byte("test-secret-at-least-32-bytes-long!!")
	m := credential.NewMinter(secret)
	revoc := NewRevocation()
	h := adminOnly(credential.NewVerifier(secret), "bits-admin",
		RevokeHandler(revoc, nil, nil, "bits-admin", discardLogger(), false))

	post := func(tok, body string) int {
		r := httptest.NewRequest(http.MethodPost, "/control/revoke", strings.NewReader(body))
		r.Header.Set("Authorization", "Bearer "+tok)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w.Code
	}

	adminTok, _, _ := m.Mint("bits-admin", "control", "n1", time.Minute)
	otherTok, _, _ := m.Mint("publisher", "control", "n2", time.Minute)

	if code := post(otherTok, `{"node":"host-a"}`); code != http.StatusForbidden {
		t.Errorf("a token for another node => want 403, got %d", code)
	}
	if revoc.IsRevoked("host-a") {
		t.Fatal("a forbidden request must not revoke anything")
	}
	if code := post(adminTok, `{"node":"host-a"}`); code != http.StatusOK {
		t.Errorf("the named administrator => want 200, got %d", code)
	}
	if code := post(adminTok, `{"node":"bits-admin"}`); code != http.StatusBadRequest {
		t.Errorf("revoking the named administrator must be rejected => want 400, got %d", code)
	}
}

// TestRevokeCoreSharedDenylist: the API route's handler revokes in the same
// persisted denylist whichever mount serves it.
func TestRevokeCoreSharedDenylist(t *testing.T) {
	path := filepath.Join(t.TempDir(), "revoked-nodes.json")
	revoc, err := LoadRevocation(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	rec := httptest.NewRecorder()
	RevokeHandler(revoc, nil, nil, "publisher", discardLogger(), false).ServeHTTP(rec,
		httptest.NewRequest(http.MethodPost, "/control/revoke", strings.NewReader(`{"node":"stratum1-a"}`)))
	if rec.Code != http.StatusOK {
		t.Fatalf("got %d: %s", rec.Code, rec.Body.String())
	}
	reloaded, err := LoadRevocation(path, nil)
	if err != nil || !reloaded.IsRevoked("stratum1-a") {
		t.Errorf("revocation not persisted: %v", err)
	}
}

// TestRevokeCoreUndoAndValidation: a node name that is not a valid node id or
// a body with other fields is refused, and the unrevoke handler lifts a
// persisted revocation.
func TestRevokeCoreUndoAndValidation(t *testing.T) {
	path := filepath.Join(t.TempDir(), "revoked-nodes.json")
	revoc, err := LoadRevocation(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	post := func(undo bool, body string) int {
		rec := httptest.NewRecorder()
		RevokeHandler(revoc, nil, nil, "publisher", discardLogger(), undo).ServeHTTP(rec,
			httptest.NewRequest(http.MethodPost, "/control/revoke", strings.NewReader(body)))
		return rec.Code
	}
	for _, body := range []string{`{"node":"a/b"}`, `{"node":"x","nodes":["y","z"]}`, `{"node":"x","undo":true}`} {
		if code := post(false, body); code != http.StatusBadRequest {
			t.Errorf("%s: code %d, want 400", body, code)
		}
	}
	if revoc.IsRevoked("a/b") || revoc.IsRevoked("x") {
		t.Error("a refused request revoked a node")
	}
	if code := post(false, `{"node":"stratum1-a"}`); code != http.StatusOK {
		t.Fatalf("revoke: %d", code)
	}
	if code := post(true, `{"node":"stratum1-a"}`); code != http.StatusOK {
		t.Fatalf("unrevoke: %d", code)
	}
	reloaded, err := LoadRevocation(path, nil)
	if err != nil || reloaded.IsRevoked("stratum1-a") || revoc.IsRevoked("stratum1-a") {
		t.Errorf("unrevoke not applied and persisted: %v", err)
	}
}

// With no administrator named the guard cannot fire, so the handler refuses to
// serve rather than leaving that identity revocable.
func TestRevokeHandlerRefusesWithoutAdmin(t *testing.T) {
	revoc := NewRevocation()
	h := RevokeHandler(revoc, nil, nil, "", discardLogger(), false)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/control/revoke",
		strings.NewReader(`{"node":"publisher"}`)))
	if w.Code != http.StatusInternalServerError {
		t.Errorf("want 500, got %d: %s", w.Code, w.Body.String())
	}
	if revoc.IsRevoked("publisher") {
		t.Error("a disabled revoke endpoint must not revoke anything")
	}
}

// Everything the endpoints dereference is required, so a missing one is a
// startup error naming the field, not a panic in a handler later.
func TestControlTLSConfigValidate(t *testing.T) {
	secret := []byte("test-secret-at-least-32-bytes-long!!")
	full := func() ControlTLSConfig {
		return ControlTLSConfig{
			Addr: ":0", TLSConfig: &tls.Config{}, Enroll: &credential.EnrollServer{},
			Verifier: credential.NewVerifier(secret), AdminNode: "bits-admin",
			Revocation: NewRevocation(), Logger: discardLogger(),
		}
	}
	if err := full().Validate(); err != nil {
		t.Fatalf("a complete config must validate: %v", err)
	}
	// Hook, Broker and RateLimit stay optional.
	c := full()
	c.Hook, c.Broker, c.RateLimit = nil, nil, nil
	if err := c.Validate(); err != nil {
		t.Errorf("Hook, Broker and RateLimit must stay optional: %v", err)
	}
	for _, tc := range []struct {
		field  string
		mutate func(*ControlTLSConfig)
	}{
		{"Addr", func(c *ControlTLSConfig) { c.Addr = "" }},
		{"TLSConfig", func(c *ControlTLSConfig) { c.TLSConfig = nil }},
		{"Enroll", func(c *ControlTLSConfig) { c.Enroll = nil }},
		{"Verifier", func(c *ControlTLSConfig) { c.Verifier = nil }},
		{"AdminNode", func(c *ControlTLSConfig) { c.AdminNode = "" }},
		{"Revocation", func(c *ControlTLSConfig) { c.Revocation = nil }},
		{"Logger", func(c *ControlTLSConfig) { c.Logger = nil }},
	} {
		c := full()
		tc.mutate(&c)
		err := c.Validate()
		if err == nil {
			t.Errorf("a config without %s must not validate", tc.field)
			continue
		}
		if !strings.Contains(err.Error(), tc.field) {
			t.Errorf("the error for a missing %s must name it: %v", tc.field, err)
		}
	}
}

// StartControlTLS validates before it listens, so a bad config opens nothing.
func TestStartControlTLSRefusesInvalidConfig(t *testing.T) {
	stop, err := StartControlTLS(ControlTLSConfig{Addr: ":0"})
	if err == nil {
		t.Fatal("an incomplete config must be refused")
	}
	if stop != nil {
		t.Error("nothing must be opened when the config is refused")
	}
}
