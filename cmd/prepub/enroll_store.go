// SPDX-FileCopyrightText: 2026 CERN
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"

	"github.com/bitsorg/bits-controlplane/controlplane"
)

// derivedEnrollStore implements credential.EnrollKeyStore by deriving each
// node's enrollment key as HMAC-SHA256(secret, node). This gives per-node keys
// (granular revocation via the shared denylist) with ZERO key distribution —
// both sides derive the same key from the one shared secret. "publisher" is
// reserved (the publisher mints its own token directly; nobody may enroll as it).
type derivedEnrollStore struct {
	secret []byte
	revoc  *controlplane.Revocation
}

func (d *derivedEnrollStore) Key(node string) ([]byte, bool) {
	if node == "" || node == publisherNode || d.revoc.IsRevoked(node) {
		return nil, false
	}
	return deriveNodeKey(d.secret, node), true
}

// deriveNodeKey derives a node's enrollment key as HMAC-SHA256(secret, node).
// Both the publisher (derivedEnrollStore) and the receiver compute it, so no
// per-node key is ever transmitted.
func deriveNodeKey(secret []byte, node string) []byte {
	mac := hmac.New(sha256.New, secret)
	mac.Write([]byte(node))
	return mac.Sum(nil)
}

// randNonce returns a random 128-bit hex nonce (token jti / uniqueness).
func randNonce() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}
