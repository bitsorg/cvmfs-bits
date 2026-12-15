// SPDX-FileCopyrightText: 2026 CERN
// SPDX-License-Identifier: Apache-2.0

// bits-messenger carries the control plane's messages: an MQTT broker over
// WebSocket/TLS that hosts connect to, with the enrolment and revocation
// endpoints beside it. It decides nothing: bits-admin signs each message and
// seals its secrets, so a compromised messenger cannot read or forge their
// contents. It does hold the token secret, so it is not outside the trust
// boundary for the transport itself.
package main

import (
	"crypto/tls"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"

	"cvmfs.io/prepub/internal/broker"
	"cvmfs.io/prepub/internal/controlplane"
	"cvmfs.io/prepub/internal/distribute/credential"
	"cvmfs.io/prepub/pkg/observe"
)

// masterNode is bits-admin's control-plane identity: the one the ACL privileges,
// the administrator of the control endpoints, and the one nobody may enrol as.
const masterNode = "bits-admin"

func env(name, def string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return def
}

func main() {
	site := flag.String("site", env("BITS_SITE", ""),
		"Site id, the <site> in bits/control/<site>/... Env: BITS_SITE")
	wsAddr := flag.String("ws-addr", env("BITS_MESSENGER_WS_ADDR", ":8883"),
		"Bind address of the MQTT WebSocket listener hosts connect to")
	tlsCert := flag.String("tls-cert", env("BITS_MESSENGER_TLS_CERT", ""), "PEM server certificate")
	tlsKey := flag.String("tls-key", env("BITS_MESSENGER_TLS_KEY", ""), "PEM private key for --tls-cert")
	controlAddr := flag.String("control-addr", env("BITS_MESSENGER_CONTROL_ADDR", "127.0.0.1:8884"),
		"Bind address of the enrol/revoke endpoints; reachable from the site's services only")
	tokensPath := flag.String("enroll-tokens", env("BITS_MESSENGER_ENROLL_TOKENS", ""),
		"JSON file of host id to hex pairing token")
	revokedPath := flag.String("revoked", env("BITS_MESSENGER_REVOKED", ""),
		"Where the revocation denylist is kept")
	master := flag.String("master", env("BITS_MESSENGER_MASTER", masterNode),
		"Control-plane identity of bits-admin")
	flag.Parse()

	obs, obsShutdown, err := observe.New("bits-messenger")
	if err != nil {
		fmt.Fprintln(os.Stderr, "observability:", err)
		os.Exit(1)
	}
	obs.Logger = slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))

	if err := run(*site, *wsAddr, *tlsCert, *tlsKey, *controlAddr, *tokensPath, *revokedPath, *master, obs); err != nil {
		obs.Logger.Error("bits-messenger", "error", err)
		obsShutdown() // os.Exit runs no deferred call
		os.Exit(1)
	}
	obsShutdown()
}

func run(site, wsAddr, tlsCert, tlsKey, controlAddr, tokensPath, revokedPath, master string,
	obs *observe.Provider) error {

	// The site id goes into every topic, so it has to be a legal segment. It is
	// refused rather than defaulted: a default would put a testbed and the
	// production site on one topic tree.
	if site == "" {
		return fmt.Errorf("a site id is required (--site or BITS_SITE)")
	}
	if err := broker.ValidateNodeID(site); err != nil {
		return fmt.Errorf("site id: %w", err)
	}
	if master == "" {
		return fmt.Errorf("a master node id is required (--master)")
	}
	if err := broker.ValidateNodeID(master); err != nil {
		return fmt.Errorf("master node id: %w", err)
	}
	if tlsCert == "" || tlsKey == "" {
		return fmt.Errorf("--tls-cert and --tls-key are required: hosts connect over wss")
	}
	if tokensPath == "" {
		return fmt.Errorf("--enroll-tokens is required: no host can pair without one")
	}
	if revokedPath == "" {
		return fmt.Errorf("--revoked is required: a revocation must survive a restart")
	}
	if err := os.MkdirAll(filepath.Dir(revokedPath), 0o700); err != nil {
		return fmt.Errorf("revocation list: %w", err)
	}
	secret := []byte(os.Getenv("BITS_CONTROL_TOKEN_SECRET"))
	if len(secret) < 16 {
		return fmt.Errorf("BITS_CONTROL_TOKEN_SECRET (16 bytes or more) is required")
	}

	cert, err := tls.LoadX509KeyPair(tlsCert, tlsKey)
	if err != nil {
		return fmt.Errorf("loading the certificate: %w", err)
	}
	tlsCfg := &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}

	revoc, err := controlplane.LoadRevocation(revokedPath, obs.Logger)
	if err != nil {
		return fmt.Errorf("revocation list: %w", err)
	}
	tokens, err := loadEnrollTokens(tokensPath, master, revoc, obs.Logger)
	if err != nil {
		return err
	}

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)

	minter := credential.NewMinter(secret)
	verifier := credential.NewVerifier(secret)
	hook := controlplane.NewAuthHook(verifier, hostACL(site, master), revoc, obs.Logger)
	if l, lerr := net.Listen("tcp", wsAddr); lerr != nil {
		return fmt.Errorf("the broker cannot bind %s: %w", wsAddr, lerr)
	} else if cerr := l.Close(); cerr != nil {
		return fmt.Errorf("probing %s: %w", wsAddr, cerr)
	}
	closeBroker, srv, err := controlplane.StartBroker(wsAddr, tlsCfg, hook, obs.Logger)
	if err != nil {
		return fmt.Errorf("starting the broker: %w", err)
	}
	defer closeBroker()

	enroll := credential.NewEnrollServer(tokens, minter,
		func(m string, a ...any) { obs.Logger.Info(m, a...) })
	enroll.Scope = "control"
	rl := credential.NewIPRateLimiter(5, 10, 4096, 100, 200) // prepub's values
	closeControl, err := controlplane.StartControlTLS(controlplane.ControlTLSConfig{
		Addr: controlAddr, TLSConfig: tlsCfg, Enroll: enroll, RateLimit: rl.Middleware,
		Verifier: verifier, AdminNode: master,
		Revocation: revoc, Hook: hook, Broker: srv, Logger: obs.Logger})
	if err != nil {
		return fmt.Errorf("starting the control endpoints: %w", err)
	}
	defer closeControl()

	obs.Logger.Info("bits-messenger started", "site", site, "ws_addr", wsAddr,
		"control_addr", controlAddr, "master", master)

	obs.Logger.Info("bits-messenger stopping", "signal", (<-sig).String())
	return nil
}
