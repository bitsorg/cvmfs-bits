// SPDX-FileCopyrightText: 2026 CERN
// SPDX-License-Identifier: Apache-2.0

package controlplane

import (
	"io"
	"log/slog"
	"testing"
	"time"

	mqttbroker "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/packets"

	"cvmfs.io/prepub/internal/distribute/credential"
	"cvmfs.io/prepub/pkg/observe"
)

func discardObs() *observe.Provider {
	return &observe.Provider{Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
}

// testACL tells the publisher from any other node, and lets a node write only
// under its own prefix. Enough to exercise the hook; prepub's real rule lives
// with prepub.
func testACL(publisher string) ACLRule {
	return func(node, topic string, write bool) bool {
		if node != "" && node == publisher {
			return true
		}
		if !write {
			return true
		}
		return node != "" && topic == "own/"+node
	}
}

func TestAuthHook(t *testing.T) {
	secret := []byte("test-secret-at-least-32-bytes-long!!")
	m := credential.NewMinter(secret)
	h := NewAuthHook(credential.NewVerifier(secret), testACL("publisher"), NewRevocation(), discardObs())

	pubTok, _, _ := m.Mint("publisher", "control", "n1", time.Minute)
	recvTok, _, _ := m.Mint("stratum1-a", "control", "n2", time.Minute)
	expTok, _, _ := m.Mint("stratum1-b", "control", "n3", -time.Minute) // already expired

	// Authentication
	if n, ok := h.authNode(pubTok); !ok || n != "publisher" {
		t.Fatalf("publisher token should authenticate, got %q ok=%v", n, ok)
	}
	if n, ok := h.authNode(recvTok); !ok || n != "stratum1-a" {
		t.Fatalf("receiver token should authenticate, got %q ok=%v", n, ok)
	}
	if _, ok := h.authNode(expTok); ok {
		t.Error("expired token must be rejected")
	}
	if _, ok := h.authNode("garbage.token"); ok {
		t.Error("garbage token must be rejected")
	}

	// Revocation
	h.revoke("stratum1-a")
	if _, ok := h.authNode(recvTok); ok {
		t.Error("revoked node must be rejected even with a valid token")
	}
}

// TestAuthHookConnectionIdentity locks in the fix for the announce-ACL
// race: the authenticated node must be derived from the verified token and
// stored on the connection (cl.Properties.Username), NOT from a client-supplied
// username and NOT from a separate map that OnDisconnect can clear out from
// under an inflight publish on a reconnecting client.
func TestAuthHookConnectionIdentity(t *testing.T) {
	secret := []byte("test-secret-at-least-32-bytes-long!!")
	m := credential.NewMinter(secret)
	h := NewAuthHook(credential.NewVerifier(secret), testACL("publisher"), NewRevocation(), discardObs())

	recvTok, _, _ := m.Mint("stratum1-a", "control", "n1", time.Minute)
	pubTok, _, _ := m.Mint("publisher", "control", "n2", time.Minute)

	// A receiver connects but FORGES the CONNECT username as "publisher".
	recvCl := &mqttbroker.Client{}
	recvCl.ID = "recv-1"
	recvCl.Properties.Username = []byte("publisher") // forged; must be overwritten
	var recvPk packets.Packet
	recvPk.Connect.Password = []byte(recvTok)
	if ok := h.OnConnectAuthenticate(recvCl, recvPk); !ok {
		t.Fatal("valid receiver token must authenticate")
	}
	if got := string(recvCl.Properties.Username); got != "stratum1-a" {
		t.Fatalf("verified node must overwrite forged username: got %q", got)
	}
	// Despite the forged "publisher" username, the receiver must NOT be able to
	// publish announce, and CAN publish its own presence.
	if h.OnACLCheck(recvCl, "cvmfs/repos/r/announce", true) {
		t.Error("receiver (forged username) must NOT be authorized to publish announce")
	}
	if !h.OnACLCheck(recvCl, "own/stratum1-a", true) {
		t.Error("receiver must be authorized to publish under its own prefix")
	}

	// The real publisher authenticates and CAN publish announce — and this still
	// holds after an OnDisconnect of a *different* client id (the old map-race
	// would have cleared shared state).
	pubCl := &mqttbroker.Client{}
	pubCl.ID = "pub-1"
	var pubPk packets.Packet
	pubPk.Connect.Password = []byte(pubTok)
	if ok := h.OnConnectAuthenticate(pubCl, pubPk); !ok {
		t.Fatal("valid publisher token must authenticate")
	}
	h.OnDisconnect(recvCl, nil, true) // unrelated disconnect must not affect pubCl
	if !h.OnACLCheck(pubCl, "cvmfs/repos/r/announce", true) {
		t.Error("publisher must remain authorized to publish announce after an unrelated disconnect")
	}

	// The race itself: the same client id reconnects, then the stale connection's
	// OnDisconnect fires. Reading the node from a shared map would see nothing.
	again := &mqttbroker.Client{}
	again.ID = recvCl.ID
	if ok := h.OnConnectAuthenticate(again, recvPk); !ok {
		t.Fatal("the reconnecting receiver must authenticate")
	}
	h.OnDisconnect(recvCl, nil, true)
	if !h.OnACLCheck(again, "own/stratum1-a", true) {
		t.Error("a reconnected client must keep its rights when the stale session disconnects")
	}
}

// A bad token is refused, and refusing it logs — the path that dereferences the
// observe provider.
func TestAuthHookRejectsBadToken(t *testing.T) {
	secret := []byte("test-secret-at-least-32-bytes-long!!")
	h := NewAuthHook(credential.NewVerifier(secret), testACL("publisher"), NewRevocation(), discardObs())
	cl := &mqttbroker.Client{}
	cl.ID = "recv-bad"
	var pk packets.Packet
	pk.Connect.Password = []byte("garbage.token")
	if h.OnConnectAuthenticate(cl, pk) {
		t.Fatal("a garbage token must not authenticate")
	}
	if got := string(cl.Properties.Username); got != "" {
		t.Errorf("a refused connection must carry no node identity, got %q", got)
	}
}

// A hook with no rule denies every topic, rather than falling open.
func TestAuthHookNoRuleDenies(t *testing.T) {
	secret := []byte("test-secret-at-least-32-bytes-long!!")
	m := credential.NewMinter(secret)
	h := NewAuthHook(credential.NewVerifier(secret), nil, NewRevocation(), discardObs())
	tok, _, _ := m.Mint("publisher", "control", "n1", time.Minute)
	cl := &mqttbroker.Client{}
	cl.ID = "pub-1"
	var pk packets.Packet
	pk.Connect.Password = []byte(tok)
	if !h.OnConnectAuthenticate(cl, pk) {
		t.Fatal("a valid token must still authenticate")
	}
	for _, write := range []bool{false, true} {
		if h.OnACLCheck(cl, "cvmfs/repos/r/announce", write) {
			t.Errorf("write=%v: no rule must mean no access, even for the publisher", write)
		}
	}
}
