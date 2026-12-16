// SPDX-FileCopyrightText: 2026 CERN
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"encoding/hex"
	"path/filepath"
	"testing"

	"github.com/bitsorg/bits-controlplane/controlplane"
)

// `prepub node-key <node>` prints the receiver's per-node enrollment key so it
// can be provisioned as S1_NODE_KEY (the receiver never holds the master).
func TestNodeKeyHex(t *testing.T) {
	secret := []byte("0123456789abcdef") // 16 bytes
	got, err := nodeKeyHex(secret, "receiver-1")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if want := hex.EncodeToString(deriveNodeKey(secret, "receiver-1")); got != want {
		t.Fatalf("nodeKeyHex = %s, want %s", got, want)
	}
	if other, _ := nodeKeyHex(secret, "receiver-2"); other == got {
		t.Fatal("different nodes must yield different keys")
	}
	for _, tc := range []struct {
		node string
		sec  []byte
	}{{"", secret}, {"publisher", secret}, {"receiver-1", []byte("short")}} {
		if _, err := nodeKeyHex(tc.sec, tc.node); err == nil {
			t.Fatalf("expected error for node=%q secretlen=%d", tc.node, len(tc.sec))
		}
	}
}

// The enroll store refuses a node the shared denylist holds, including after
// the list has been reloaded from disk (as on a publisher restart).
func TestDerivedEnrollStoreRefusesRevoked(t *testing.T) {
	path := filepath.Join(t.TempDir(), "revoked-nodes.json")
	r, err := controlplane.LoadRevocation(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	store := &derivedEnrollStore{secret: []byte("s"), revoc: r}
	if _, ok := store.Key("stratum1-a"); !ok {
		t.Fatal("an un-revoked node must be able to enroll")
	}
	if err := r.Revoke("stratum1-a"); err != nil {
		t.Fatal(err)
	}
	if _, ok := store.Key("stratum1-a"); ok {
		t.Error("the live store still admits a revoked node")
	}
	again, err := controlplane.LoadRevocation(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := (&derivedEnrollStore{secret: []byte("s"), revoc: again}).Key("stratum1-a"); ok {
		t.Error("revoked node can enroll again after reload")
	}
	// "publisher" is reserved whatever the denylist says.
	if _, ok := store.Key("publisher"); ok {
		t.Error("nobody may enroll as the publisher")
	}
}
