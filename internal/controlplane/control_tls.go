// SPDX-FileCopyrightText: 2026 CERN
// SPDX-License-Identifier: Apache-2.0

package controlplane

import (
	"crypto/tls"
	"fmt"
	"net"
	"net/http"
	"strings"
	"time"

	mqttbroker "github.com/mochi-mqtt/server/v2"

	"cvmfs.io/prepub/internal/distribute/credential"
	"cvmfs.io/prepub/pkg/observe"
)

// ControlTLSConfig is what the control endpoints need. Hook, Broker and
// RateLimit may be nil — a revoke then drops no live session, and enrolment is
// not rate-limited; every other field is required.
type ControlTLSConfig struct {
	Addr       string // bind address, e.g. ":8443"
	TLSConfig  *tls.Config
	Enroll     *credential.EnrollServer
	RateLimit  func(http.Handler) http.Handler
	Verifier   *credential.Verifier
	AdminNode  string
	Revocation *Revocation
	Hook       *AuthHook
	Broker     *mqttbroker.Server
	Obs        *observe.Provider
}

// Validate reports the first required field that is missing, naming it, so a
// bad configuration is a startup error rather than a panic in a handler.
func (c ControlTLSConfig) Validate() error {
	switch {
	case c.Addr == "":
		return fmt.Errorf("control endpoints: Addr is required")
	case c.TLSConfig == nil:
		return fmt.Errorf("control endpoints: TLSConfig is required")
	case c.Enroll == nil:
		return fmt.Errorf("control endpoints: Enroll is required")
	case c.Verifier == nil:
		return fmt.Errorf("control endpoints: Verifier is required")
	case c.AdminNode == "":
		return fmt.Errorf("control endpoints: AdminNode is required")
	case c.Revocation == nil:
		return fmt.Errorf("control endpoints: Revocation is required")
	case c.Obs == nil:
		return fmt.Errorf("control endpoints: Obs is required")
	}
	return nil
}

// StartControlTLS serves the security-sensitive control endpoints over HTTPS so
// the bearer token returned at enrollment never travels in plaintext:
//
//	GET  /control/challenge, POST /control/enroll  (rate-limited)
//	POST /control/revoke, POST /control/unrevoke   (admin: a token minted for AdminNode)
//
// It reuses the embedded broker's server certificate (TLSConfig) and returns a
// shutdown func. When this is active the plaintext API must NOT also mount the
// enroll routes (the caller nils them out), or the token would still leak.
//
// The gate rests on the caller's EnrollKeyStore refusing AdminNode: the enroll
// route on this listener mints a token for any node the store serves, and such
// a token would be the administrator's.
func StartControlTLS(c ControlTLSConfig) (func(), error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	mux := http.NewServeMux()
	var eh http.Handler = c.Enroll.Handler()
	if c.RateLimit != nil {
		eh = c.RateLimit(eh)
	}
	mux.Handle("/control/challenge", eh)
	mux.Handle("/control/enroll", eh)
	mux.Handle("/control/revoke", adminOnly(c.Verifier, c.AdminNode,
		RevokeHandler(c.Revocation, c.Hook, c.Broker, c.AdminNode, c.Obs, false)))
	mux.Handle("/control/unrevoke", adminOnly(c.Verifier, c.AdminNode,
		RevokeHandler(c.Revocation, c.Hook, c.Broker, c.AdminNode, c.Obs, true)))

	httpSrv := &http.Server{
		Handler:           mux,
		TLSConfig:         c.TLSConfig,
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       120 * time.Second,
	}
	ln, err := net.Listen("tcp", c.Addr)
	if err != nil {
		return nil, err
	}
	go func() {
		if err := httpSrv.ServeTLS(ln, "", ""); err != nil && err != http.ErrServerClosed {
			c.Obs.Logger.Error("control-plane TLS listener error", "error", err)
		}
	}()
	c.Obs.Logger.Info("control-plane: TLS enroll/revoke listener started", "addr", c.Addr)
	return func() { _ = httpSrv.Close() }, nil
}

// adminOnly gates a TLS control endpoint (revoke, unrevoke) behind a token
// minted for adminNode, so only the operator holding the signing secret can
// use it.
func adminOnly(verifier *credential.Verifier, adminNode string, core http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", "POST")
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		claims, err := verifier.Verify(bearerToken(r), "")
		if err != nil || claims.Node != adminNode {
			http.Error(w, "forbidden", http.StatusForbidden)
			return
		}
		core.ServeHTTP(w, r)
	})
}

func bearerToken(r *http.Request) string {
	h := r.Header.Get("Authorization")
	if strings.HasPrefix(h, "Bearer ") {
		return strings.TrimSpace(strings.TrimPrefix(h, "Bearer "))
	}
	return ""
}
