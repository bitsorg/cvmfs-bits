// SPDX-FileCopyrightText: 2026 CERN
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"io"
	"log/slog"
	"testing"
	"time"

	mqttbroker "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/packets"

	"cvmfs.io/prepub/internal/controlplane"
	"cvmfs.io/prepub/internal/distribute/credential"
	"cvmfs.io/prepub/pkg/observe"
)

// The publisher may do anything; a receiver may read anything but publish only
// to its own presence topic.
func TestPublisherPresenceACL(t *testing.T) {
	rule := publisherPresenceACL("publisher")
	if !rule("publisher", "cvmfs/repos/r/announce", true) {
		t.Error("publisher must be allowed to publish announce")
	}
	if rule("stratum1-a", "cvmfs/repos/r/announce", true) {
		t.Error("receiver must NOT be allowed to publish announce")
	}
	if rule("stratum1-a", "cvmfs/repos/r/published", true) {
		t.Error("receiver must NOT be allowed to publish published")
	}
	if rule("stratum1-a", "cvmfs/receivers/stratum1-a/ready", true) {
		t.Error("receiver must NOT be allowed to publish ready")
	}
	if !rule("stratum1-a", "cvmfs/receivers/stratum1-a/presence", true) {
		t.Error("receiver must be allowed to publish its presence")
	}
	if rule("stratum1-a", "cvmfs/receivers/stratum1-b/presence", true) {
		t.Error("receiver must NOT be allowed to publish another node's presence")
	}
	if rule("stratum1-a", "cvmfs/repos/r/presence", true) {
		t.Error("receiver must NOT publish a non-presence topic containing /presence")
	}
	if !rule("stratum1-a", "cvmfs/repos/r/announce", false) {
		t.Error("receiver must be allowed to subscribe announce")
	}
	if rule("", "cvmfs/repos/r/announce", true) {
		t.Error("a node with no identity must not be allowed to publish")
	}
	// A malformed node id must be refused before PresenceTopic, which panics on one.
	if rule("a/b", "cvmfs/receivers/a/b/presence", true) {
		t.Error("a malformed node id must not be allowed to publish")
	}
}

// The rule prepub wires into the hook decides real presence topics, so a wrong
// or missing rule at that call site does not pass unnoticed.
func TestPublisherPresenceACLThroughHook(t *testing.T) {
	secret := []byte("test-secret-at-least-32-bytes-long!!")
	obs := &observe.Provider{Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	h := controlplane.NewAuthHook(credential.NewVerifier(secret), publisherPresenceACL("publisher"),
		controlplane.NewRevocation(), obs)
	tok, _, _ := credential.NewMinter(secret).Mint("stratum1-a", "control", "n1", time.Minute)

	cl := &mqttbroker.Client{}
	cl.ID = "recv-1"
	var pk packets.Packet
	pk.Connect.Password = []byte(tok)
	if !h.OnConnectAuthenticate(cl, pk) {
		t.Fatal("a valid receiver token must authenticate")
	}
	if !h.OnACLCheck(cl, "cvmfs/receivers/stratum1-a/presence", true) {
		t.Error("the receiver must be allowed to publish its own presence")
	}
	if h.OnACLCheck(cl, "cvmfs/repos/r/announce", true) {
		t.Error("the receiver must not be allowed to publish announce")
	}
}
