// SPDX-FileCopyrightText: 2026 CERN
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"os"

	"cvmfs.io/prepub/internal/broker"
	"cvmfs.io/prepub/internal/controlplane"
)

// minEnrollKey is the shortest pairing token accepted, in bytes. A host proves
// it holds one without sending it, so a guessable one is the whole secret.
const minEnrollKey = 16

// enrollStore serves a host's pairing token. It refuses the administrator and
// any revoked host on every lookup, not once at load: that is the gate the
// control endpoints' contract rests on.
type enrollStore struct {
	keys  map[string][]byte
	admin string
	revoc *controlplane.Revocation
}

func (s *enrollStore) Key(node string) ([]byte, bool) {
	if node == "" || node == s.admin || s.revoc.IsRevoked(node) {
		return nil, false
	}
	k, ok := s.keys[node]
	return k, ok
}

// loadEnrollTokens reads the pairing tokens: a JSON object of host id to hex
// key. Derived keys are deliberately not used — one master secret would give
// every host a permanent key, with no single use and no per-host rotation.
func loadEnrollTokens(path, admin string, revoc *controlplane.Revocation, logger *slog.Logger) (*enrollStore, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	if fi, serr := f.Stat(); serr == nil && fi.Mode().Perm()&0o077 != 0 {
		logger.Warn("pairing tokens are readable beyond their owner", "path", path, "mode", fi.Mode().Perm())
	}
	b, err := io.ReadAll(f)
	if err != nil {
		return nil, err
	}
	var raw map[string]string
	if err := json.Unmarshal(b, &raw); err != nil {
		return nil, fmt.Errorf("pairing tokens %s: %w", path, err)
	}
	store := &enrollStore{keys: map[string][]byte{}, admin: admin, revoc: revoc}
	for host, keyHex := range raw {
		if err := broker.ValidateNodeID(host); err != nil {
			return nil, fmt.Errorf("pairing tokens %s: %w", path, err)
		}
		// Refused at load as well, so a mistake is a startup error and not a
		// token that is silently never served.
		if host == admin {
			return nil, fmt.Errorf("pairing tokens %s: %q is the administrator and may not be enrolled", path, host)
		}
		key, derr := hex.DecodeString(keyHex)
		if derr != nil {
			return nil, fmt.Errorf("pairing tokens %s: %s: key is not hex", path, host)
		}
		if len(key) < minEnrollKey {
			return nil, fmt.Errorf("pairing tokens %s: %s: key is %d bytes, want %d or more", path, host, len(key), minEnrollKey)
		}
		store.keys[host] = key
	}
	return store, nil
}
