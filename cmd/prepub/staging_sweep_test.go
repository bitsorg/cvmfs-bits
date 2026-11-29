// SPDX-FileCopyrightText: 2026 CERN
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"
)

type fakeSweeper struct {
	mu      sync.Mutex
	befores []time.Time
	err     error
}

func (f *fakeSweeper) SweepStaged(_ context.Context, before time.Time, _ int) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.befores = append(f.befores, before)
	return 0, f.err
}

func (f *fakeSweeper) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.befores)
}

// A prefix is swept only once no retry can need it.
func TestStagingMaxAgeOutlastsTheRetryWindow(t *testing.T) {
	if got := stagingMaxAge(24 * time.Hour); got != 7*24*time.Hour {
		t.Errorf("default retry window: %v, want 7 days", got)
	}
	if got := stagingMaxAge(10 * 24 * time.Hour); got != 11*24*time.Hour {
		t.Errorf("a 10-day retry window: %v, want 11 days", got)
	}
}

// It sweeps at once and then every interval, a failure included, until stopped.
func TestSweepStagingRunsAtStartAndThenEveryInterval(t *testing.T) {
	f := &fakeSweeper{err: errors.New("AccessDenied")}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		sweepStaging(ctx, f, 7*24*time.Hour, 10*time.Millisecond, 1,
			slog.New(slog.NewTextHandler(io.Discard, nil)))
		close(done)
	}()
	deadline := time.Now().Add(2 * time.Second)
	for f.count() < 3 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	<-done
	if f.count() < 3 {
		t.Fatalf("swept %d times in 2 s at a 10 ms interval", f.count())
	}
	if age := time.Since(f.befores[0]); age < 7*24*time.Hour-time.Minute {
		t.Errorf("the first sweep removes what is younger than 7 days: %v", age)
	}
}
