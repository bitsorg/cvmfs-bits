// SPDX-FileCopyrightText: 2026 CERN
// SPDX-License-Identifier: Apache-2.0

package controlplane

import (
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
	h := adminOnly(credential.NewVerifier(secret), RevokeHandler(revoc, nil, nil, discardObs(), false))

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

// TestRevokeCoreSharedDenylist: the API route's handler revokes in the same
// persisted denylist whichever mount serves it.
func TestRevokeCoreSharedDenylist(t *testing.T) {
	path := filepath.Join(t.TempDir(), "revoked-nodes.json")
	revoc, err := LoadRevocation(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	rec := httptest.NewRecorder()
	RevokeHandler(revoc, nil, nil, discardObs(), false).ServeHTTP(rec,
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
		RevokeHandler(revoc, nil, nil, discardObs(), undo).ServeHTTP(rec,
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
