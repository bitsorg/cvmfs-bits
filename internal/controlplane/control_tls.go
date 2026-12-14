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

// StartControlTLS serves the security-sensitive control endpoints over HTTPS so
// the bearer token returned at enrollment never travels in plaintext:
//
//	GET  /control/challenge, POST /control/enroll  (rate-limited)
//	POST /control/revoke, POST /control/unrevoke   (admin: a token minted for adminNode)
//
// It reuses the embedded broker's server certificate (tlsCfg) and returns a
// shutdown func. When this is active the plaintext API must NOT also mount the
// enroll routes (the caller nils them out), or the token would still leak.
//
// The gate rests on the caller's EnrollKeyStore refusing adminNode: the enroll
// route on this listener mints a token for any node the store serves, and such
// a token would be the administrator's.
func StartControlTLS(addr string, tlsCfg *tls.Config, enroll *credential.EnrollServer,
	rateLimit func(http.Handler) http.Handler, verifier *credential.Verifier, adminNode string,
	revoc *Revocation, hook *AuthHook, srv *mqttbroker.Server,
	obs *observe.Provider) (func(), error) {

	if enroll == nil {
		return nil, fmt.Errorf("StartControlTLS: enroll server is required")
	}
	if adminNode == "" {
		return nil, fmt.Errorf("StartControlTLS: an administrator node id is required")
	}
	mux := http.NewServeMux()
	var eh http.Handler = enroll.Handler()
	if rateLimit != nil {
		eh = rateLimit(eh)
	}
	mux.Handle("/control/challenge", eh)
	mux.Handle("/control/enroll", eh)
	mux.Handle("/control/revoke", adminOnly(verifier, adminNode, RevokeHandler(revoc, hook, srv, adminNode, obs, false)))
	mux.Handle("/control/unrevoke", adminOnly(verifier, adminNode, RevokeHandler(revoc, hook, srv, adminNode, obs, true)))

	httpSrv := &http.Server{
		Handler:           mux,
		TLSConfig:         tlsCfg,
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       120 * time.Second,
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	go func() {
		if err := httpSrv.ServeTLS(ln, "", ""); err != nil && err != http.ErrServerClosed {
			obs.Logger.Error("control-plane TLS listener error", "error", err)
		}
	}()
	obs.Logger.Info("control-plane: TLS enroll/revoke listener started", "addr", addr)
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
