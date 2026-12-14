// SPDX-FileCopyrightText: 2026 CERN
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"io"
	"strings"
	"testing"
	"time"

	"cvmfs.io/prepub/internal/api"
	"cvmfs.io/prepub/internal/httpsig"
)

// TestRevokeViaAPIRequest: `prepub revoke --api-url` sends a request the API
// auth accepts (HMAC-signed with PREPUB_API_TOKEN, body bound) to RevokePath.
func TestRevokeViaAPIRequest(t *testing.T) {
	t.Setenv("PREPUB_API_TOKEN", "api-token")
	req, err := buildRevokeRequest("stratum1-a", false, "", "http://s0:8080/")
	if err != nil {
		t.Fatal(err)
	}
	if req.URL.Path != api.RevokePath || req.Header.Get("Authorization") != "" {
		t.Fatalf("path %q, Authorization %q", req.URL.Path, req.Header.Get("Authorization"))
	}
	sig, err := httpsig.Parse(req.Header.Get(httpsig.HeaderName))
	if err != nil {
		t.Fatal(err)
	}
	if err := sig.Verify([]byte("api-token"), req.Method, req.URL.RequestURI(), time.Now(), httpsig.DefaultSkew); err != nil {
		t.Fatalf("signature: %v", err)
	}
	body, _ := io.ReadAll(req.Body)
	if sig.KeyID != api.SigningKeyID || sig.BodyHash != httpsig.BodyDigest(body) || !strings.Contains(string(body), "stratum1-a") {
		t.Errorf("key %q, body %q not bound by the signature", sig.KeyID, body)
	}

	t.Setenv("PREPUB_API_TOKEN", "")
	if _, err := buildRevokeRequest("stratum1-a", false, "", "http://s0:8080"); err == nil {
		t.Error("--api-url without PREPUB_API_TOKEN must fail")
	}
}

// TestUnrevokeRequestAndResponse: --undo targets the unrevoke routes, and the
// CLI accepts only a response that confirms the un-revoke -- an older
// publisher's 404, or a body confirming something else, is a failure.
func TestUnrevokeRequestAndResponse(t *testing.T) {
	t.Setenv("PREPUB_API_TOKEN", "x")
	t.Setenv("PREPUB_HMAC_SECRET", "0123456789abcdef0123")
	req, err := buildRevokeRequest("stratum1-a", true, "", "http://s0:8080")
	if err != nil || req.URL.Path != api.UnrevokePath {
		t.Fatalf("api: %v %v", req, err)
	}
	if req, err = buildRevokeRequest("stratum1-a", true, "https://s0:8443", ""); err != nil || req.URL.Path != "/control/unrevoke" {
		t.Fatalf("tls: %v %v", req, err)
	}

	for _, tc := range []struct {
		status int
		body   string
		undo   bool
		ok     bool
	}{
		{200, `{"unrevoked":"stratum1-a"}`, true, true},
		{200, `{"revoked":"stratum1-a","sessions_dropped":0}`, true, false},
		{404, `404 page not found`, true, false},
		{200, `{"unrevoked":"other"}`, true, false},
		{200, `{"revoked":"stratum1-a","sessions_dropped":1}`, false, true},
		{200, `not json`, false, false},
	} {
		if err := checkRevokeResponse(tc.status, []byte(tc.body), "stratum1-a", tc.undo); (err == nil) != tc.ok {
			t.Errorf("%d %s undo=%v: err=%v, want ok=%v", tc.status, tc.body, tc.undo, err, tc.ok)
		}
	}
}
