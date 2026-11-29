// SPDX-FileCopyrightText: 2026 CERN
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"log/slog"
	"time"
)

// stagingSweepEvery: the staging prefixes no promotion removed (a publish that failed,
// one never submitted) are looked for once a day.
const stagingSweepEvery = 24 * time.Hour

// stagingSweeper is a CAS that removes old staging prefixes (the S3 one).
type stagingSweeper interface {
	SweepStaged(ctx context.Context, before time.Time, workers int) (int, error)
}

// stagingMaxAge is the age past which a staging prefix is no job's any more: 7 days,
// or a day past the retry window when that is longer (a job can be retried that long).
func stagingMaxAge(retryWindow time.Duration) time.Duration {
	if a := retryWindow + 24*time.Hour; a > 7*24*time.Hour {
		return a
	}
	return 7 * 24 * time.Hour
}

// sweepStaging sweeps now and then every *every* until ctx ends.
func sweepStaging(ctx context.Context, s stagingSweeper, maxAge, every time.Duration, workers int,
	logger *slog.Logger) {
	for {
		n, err := s.SweepStaged(ctx, time.Now().Add(-maxAge), workers)
		switch {
		case err != nil:
			logger.Warn("staging sweep: prefixes left for the next sweep", "removed", n, "error", err)
		case n > 0:
			logger.Info("staging sweep: removed old staging prefixes", "prefixes", n,
				"older_than", maxAge.String())
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(every):
		}
	}
}
