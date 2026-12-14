// SPDX-FileCopyrightText: 2026 CERN
// SPDX-License-Identifier: Apache-2.0

package controlplane

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"sync"
)

// Revocation is a shared denylist used by both the enroll key store (refuse new
// enrollments) and the broker auth hook (refuse new connects). With a path it
// is persisted there, so a revocation survives a publisher restart.
type Revocation struct {
	mu     sync.RWMutex
	set    map[string]bool
	path   string       // "" => in memory only
	logger *slog.Logger // nil => slog.Default()
}

func NewRevocation() *Revocation { return &Revocation{set: map[string]bool{}} }

// LoadRevocation reads the denylist persisted at path; a missing file is an
// empty list. An unreadable or corrupt file is an error, so startup fails
// closed rather than silently re-admitting revoked nodes. logger may be nil.
func LoadRevocation(path string, logger *slog.Logger) (*Revocation, error) {
	r := &Revocation{set: map[string]bool{}, path: path, logger: logger}
	b, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return r, nil
	}
	if err != nil {
		return nil, err
	}
	var nodes []string
	if err := json.Unmarshal(b, &nodes); err != nil {
		return nil, fmt.Errorf("revocation list %s: %w", path, err)
	}
	for _, n := range nodes {
		r.set[n] = true
	}
	return r, nil
}

// Revoke denies node at once. The in-memory entry is kept even when saving
// fails; the error then means the revocation would not survive a restart.
func (r *Revocation) Revoke(node string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.set[node] = true
	return r.saveLocked()
}

// Unrevoke lifts a revocation. When saving fails the node stays revoked (fail
// closed), so memory and disk agree.
func (r *Revocation) Unrevoke(node string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.set[node] {
		return nil
	}
	delete(r.set, node)
	if err := r.saveLocked(); err != nil {
		r.set[node] = true
		return err
	}
	return nil
}

// saveLocked persists the list; the caller holds r.mu.
func (r *Revocation) saveLocked() error {
	if r.path == "" {
		return nil
	}
	nodes := make([]string, 0, len(r.set))
	for n := range r.set {
		nodes = append(nodes, n)
	}
	sort.Strings(nodes)
	b, err := json.Marshal(nodes)
	if err != nil {
		return err
	}
	logger := r.logger
	if logger == nil {
		logger = slog.Default()
	}
	return writeFileAtomic(r.path, b, logger)
}

// writeFileAtomic writes data to path (mode 0600) via a temp file and rename,
// so a crash leaves either the old or the new list, never a torn one.
func writeFileAtomic(path string, data []byte, logger *slog.Logger) error {
	f, err := os.CreateTemp(filepath.Dir(path), "."+filepath.Base(path)+".tmp-*")
	if err != nil {
		return err
	}
	tmp := f.Name()
	defer os.Remove(tmp) // no-op after a successful rename
	if err := f.Chmod(0o600); err != nil {
		f.Close()
		return err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	// Make the rename durable. The new list is already in place, so a failure
	// here is only logged: reporting it as an error would claim the save failed.
	if d, err := os.Open(filepath.Dir(path)); err != nil {
		logger.Warn("fsync of directory after rename failed", "path", path, "error", err)
	} else {
		if err := d.Sync(); err != nil {
			logger.Warn("fsync of directory after rename failed", "path", path, "error", err)
		}
		d.Close()
	}
	return nil
}

func (r *Revocation) IsRevoked(node string) bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.set[node]
}
