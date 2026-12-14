// SPDX-FileCopyrightText: 2026 CERN
// SPDX-License-Identifier: Apache-2.0

package controlplane

import (
	"bytes"
	"sync"

	mqttbroker "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/packets"

	"cvmfs.io/prepub/internal/broker"
	"cvmfs.io/prepub/internal/distribute/credential"
	"cvmfs.io/prepub/pkg/observe"
)

// AuthHook authenticates and authorizes control-plane MQTT clients with
// the credential token scheme — no certificates. A client presents its scoped
// bearer token (obtained via the challenge/response enrollment) as the MQTT
// CONNECT password; the hook verifies the HMAC signature + expiry, records the
// node identity, and enforces per-role topic ACLs. A revocation denylist plus
// active disconnect (in-process broker) gives immediate cut-off.
type AuthHook struct {
	mqttbroker.HookBase
	verifier *credential.Verifier
	acl      ACLRule
	obs      *observe.Provider

	mu      sync.RWMutex
	clients map[string]string // mqtt client-id -> authenticated node id
	revoc   *Revocation       // shared revocation denylist
}

// NewAuthHook builds the hook. obs must not be nil: a refused connection is
// logged, so a nil provider panics on the first bad token, not at startup.
// A nil acl denies every topic.
func NewAuthHook(v *credential.Verifier, acl ACLRule, revoc *Revocation, obs *observe.Provider) *AuthHook {
	if acl == nil {
		obs.Logger.Error("control plane: no ACL rule given; every topic will be denied")
	}
	return &AuthHook{
		verifier: v, acl: acl, obs: obs,
		clients: map[string]string{}, revoc: revoc,
	}
}

func (h *AuthHook) ID() string { return "cvmfs-control-auth" }

func (h *AuthHook) Provides(b byte) bool {
	return bytes.Contains([]byte{
		mqttbroker.OnConnectAuthenticate,
		mqttbroker.OnACLCheck,
		mqttbroker.OnDisconnect,
	}, []byte{b})
}

// authNode verifies a token and returns the authenticated node id. It is the
// pure, testable core of OnConnectAuthenticate.
func (h *AuthHook) authNode(token string) (string, bool) {
	claims, err := h.verifier.Verify(token, "") // scope-agnostic: any valid, unexpired token
	if err != nil {
		return "", false
	}
	if h.revoc.IsRevoked(claims.Node) {
		return "", false
	}
	return claims.Node, true
}

// ACLRule decides whether an authenticated node may read or write a topic;
// each service supplies its own. Called on every publish and subscribe, from
// many goroutines, so it must be fast, non-blocking and must not panic.
type ACLRule func(node, topic string, write bool) bool

// PublisherPresenceACL is prepub's rule: publisherNode may do anything; others may
// SUBSCRIBE freely but may only PUBLISH to their own presence topic — not
// announce/published, nor another node's presence.
func PublisherPresenceACL(publisherNode string) ACLRule {
	return func(node, topic string, write bool) bool {
		if node != "" && node == publisherNode {
			return true
		}
		if !write {
			return true
		}
		if node == "" || broker.ValidateNodeID(node) != nil {
			return false
		}
		return topic == broker.PresenceTopic(node)
	}
}

func (h *AuthHook) OnConnectAuthenticate(cl *mqttbroker.Client, pk packets.Packet) bool {
	node, ok := h.authNode(string(pk.Connect.Password))
	if !ok {
		h.obs.Logger.Warn("broker: connection rejected (bad/expired/revoked token)", "client", cl.ID)
		return false
	}
	h.mu.Lock()
	h.clients[cl.ID] = node
	h.mu.Unlock()
	// Stash the TOKEN-VERIFIED node on the client connection object itself, so
	// authorization is tied to the connection's own lifetime. This overwrites
	// any client-supplied CONNECT username (which is untrusted) with the node
	// proven by the bearer token, so it cannot be forged. OnACLCheck reads it
	// from here rather than from a separate map, which a reconnect/takeover plus
	// OnDisconnect could clear out from under an inflight QoS-1 publish.
	cl.Properties.Username = []byte(node)
	return true
}

func (h *AuthHook) OnACLCheck(cl *mqttbroker.Client, topic string, write bool) bool {
	// The authenticated node is stored on the connection (set from the verified
	// token in OnConnectAuthenticate), so it is correct for the whole connection
	// lifetime and immune to the clients-map / OnDisconnect reconnect race.
	if h.acl == nil { // no rule configured: deny, never allow
		return false
	}
	return h.acl(string(cl.Properties.Username), topic, write)
}

func (h *AuthHook) OnDisconnect(cl *mqttbroker.Client, _ error, _ bool) {
	h.mu.Lock()
	delete(h.clients, cl.ID)
	h.mu.Unlock()
}

// revoke marks a node revoked (future connects refused) without dropping live
// sessions; production goes through Revocation.Revoke, beside the disconnect loop.
func (h *AuthHook) revoke(node string) error { return h.revoc.Revoke(node) }

// ClientsForNode returns the mqtt client-ids currently authenticated as node
// (used by the revoke command to actively disconnect live sessions).
func (h *AuthHook) ClientsForNode(node string) []string {
	h.mu.RLock()
	defer h.mu.RUnlock()
	var ids []string
	for cid, n := range h.clients {
		if n == node {
			ids = append(ids, cid)
		}
	}
	return ids
}
