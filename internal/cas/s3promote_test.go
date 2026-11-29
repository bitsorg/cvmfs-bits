// SPDX-FileCopyrightText: 2026 CERN
// SPDX-License-Identifier: Apache-2.0

package cas

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"
)

// hash builds a syntactically valid 40-character CAS hash: two leading hex
// digits (which become the fan-out directory) plus 38 more. Written this way
// rather than as literals because a hand-typed hash one character short is
// silently rejected by validHashKey — correct behaviour that looks exactly like
// a code bug when the literal is wrong. It was, the first time.
func hash(lead, fill string) string {
	return lead + strings.Repeat(fill, 38)
}

func stageKey(h string) string { return "stage/data/" + h[:2] + "/" + h[2:] }
func repoKey(h string) string  { return "repo/data/" + h[:2] + "/" + h[2:] }

// seed puts an object into the fake directly, bypassing the client.
func seed(f *fakeS3, key, body string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.objects[key] = []byte(body)
}

func get(f *fakeS3, key string) (string, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	b, ok := f.objects[key]
	return string(b), ok
}

func TestPromoteFromCopiesStagedObjects(t *testing.T) {
	s, fake := newTestS3(t, "repo")
	h1, h2 := hash("ab", "1"), hash("cd", "2")
	h3 := hash("ef", "3")[:39] + "C" // catalog: trailing content-type suffix
	seed(fake, stageKey(h1), "one")
	seed(fake, stageKey(h2), "two")
	seed(fake, stageKey(h3), "cat")

	res, err := s.PromoteFrom(context.Background(), "stage", 4)
	if err != nil {
		t.Fatalf("PromoteFrom: %v", err)
	}
	if res.Copied != 3 || res.Skipped != 0 || res.Rejected != 0 {
		t.Errorf("copied=%d skipped=%d rejected=%d, want 3/0/0",
			res.Copied, res.Skipped, res.Rejected)
	}
	for h, want := range map[string]string{h1: "one", h2: "two", h3: "cat"} {
		got, ok := get(fake, repoKey(h))
		if !ok {
			t.Errorf("%s missing from the CAS", repoKey(h))
			continue
		}
		if got != want {
			t.Errorf("%s = %q, want %q", repoKey(h), got, want)
		}
	}
	// Server-side: the data must not have been read and rewritten by us.
	if fake.copies != 3 {
		t.Errorf("server-side copies = %d, want 3", fake.copies)
	}
	if fake.puts != 0 {
		t.Errorf("client-side puts = %d, want 0 — promotion must not stream data", fake.puts)
	}
}

// An object already in the CAS is not rewritten. This is defence in depth and
// an optimisation, NOT the safety property — content addressing is what stops a
// mismatched object being served. See the doc comment on PromoteFrom.
//
// NEGATIVE CONTROL: remove the HeadObject/skip block in promoteOne and this
// fails on the content assertion, not merely on the counter. Verified.
func TestPromoteFromNeverOverwritesExisting(t *testing.T) {
	s, fake := newTestS3(t, "repo")
	h := hash("ab", "4")
	seed(fake, repoKey(h), "ORIGINAL")
	seed(fake, stageKey(h), "DIFFERENT")

	res, err := s.PromoteFrom(context.Background(), "stage", 2)
	if err != nil {
		t.Fatalf("PromoteFrom: %v", err)
	}
	if res.Copied != 0 || res.Skipped != 1 {
		t.Errorf("copied=%d skipped=%d, want 0/1", res.Copied, res.Skipped)
	}
	if got, _ := get(fake, repoKey(h)); got != "ORIGINAL" {
		t.Fatalf("existing CAS object was overwritten: %q, want %q", got, "ORIGINAL")
	}
	if fake.copies != 0 {
		t.Errorf("copies = %d, want 0", fake.copies)
	}
}

func TestPromoteFromMixedCopiesOnlyTheAbsent(t *testing.T) {
	s, fake := newTestS3(t, "repo")
	have, absent := hash("ab", "5"), hash("cd", "6")
	seed(fake, repoKey(have), "have")
	seed(fake, stageKey(have), "have")
	seed(fake, stageKey(absent), "new")

	res, err := s.PromoteFrom(context.Background(), "stage", 2)
	if err != nil {
		t.Fatalf("PromoteFrom: %v", err)
	}
	if res.Copied != 1 || res.Skipped != 1 {
		t.Errorf("copied=%d skipped=%d, want 1/1", res.Copied, res.Skipped)
	}
	if _, ok := get(fake, repoKey(absent)); !ok {
		t.Error("the absent object was not promoted")
	}
}

func TestPromoteFromRefusesRepositoryAlias(t *testing.T) {
	s, _ := newTestS3(t, "repo")
	_, err := s.PromoteFrom(context.Background(), "repo", 2)
	if err == nil {
		t.Fatal("promoting the repository alias onto itself must be refused")
	}
	if !strings.Contains(err.Error(), "repository alias") {
		t.Errorf("error should name the cause, got: %v", err)
	}
}

func TestPromoteFromEmptyStagingIsNoOp(t *testing.T) {
	s, fake := newTestS3(t, "repo")
	res, err := s.PromoteFrom(context.Background(), "stage", 2)
	if err != nil {
		t.Fatalf("PromoteFrom: %v", err)
	}
	if res.Copied != 0 || res.Skipped != 0 {
		t.Errorf("copied=%d skipped=%d, want 0/0", res.Copied, res.Skipped)
	}
	if fake.copies != 0 || fake.puts != 0 {
		t.Error("an empty staging prefix must issue no writes")
	}
}

func TestPromoteFromRejectsEmptyAlias(t *testing.T) {
	s, _ := newTestS3(t, "repo")
	if _, err := s.PromoteFrom(context.Background(), "", 2); err == nil {
		t.Fatal("an empty staging alias must be refused")
	}
}

// The listing carries sizes; the result reports the bytes moved so a caller can
// compare against what the producer staged.
func TestPromoteFromReportsBytes(t *testing.T) {
	s, fake := newTestS3(t, "repo")
	h := hash("ab", "7")
	body := strings.Repeat("x", 4096)
	seed(fake, stageKey(h), body)

	res, err := s.PromoteFrom(context.Background(), "stage", 1)
	if err != nil {
		t.Fatalf("PromoteFrom: %v", err)
	}
	if res.Bytes != int64(len(body)) {
		t.Errorf("bytes = %d, want %d", res.Bytes, len(body))
	}
	if got, _ := get(fake, repoKey(h)); got != body {
		t.Error("promoted content differs from the staged content")
	}
}

// A staging prefix is written by a less-privileged producer, so its keys are
// input, not fact. Anything that is not a plain CAS object must be counted and
// dropped, never turned into a destination key.
//
// NEGATIVE CONTROL: derive the destination by prefix substitution instead of
// s.key() and the dot-segment case creates repo/data/../.cvmfspublished.
func TestPromoteFromRejectsKeysThatAreNotCASObjects(t *testing.T) {
	s, fake := newTestS3(t, "repo")
	good := hash("cd", "8")
	seed(fake, "stage/data/../.cvmfspublished", "manifest")      // escapes the prefix
	seed(fake, "stage/data/", "")                                // directory marker
	seed(fake, "stage/data/ab/", "")                             // directory marker
	seed(fake, "stage/data/ab/short", "nope")                    // implausible length
	seed(fake, "stage/data/ab/"+strings.Repeat("z", 38), "nope") // not hex
	seed(fake, stageKey(good), "good")

	res, err := s.PromoteFrom(context.Background(), "stage", 4)
	if err != nil {
		t.Fatalf("PromoteFrom: %v", err)
	}
	if res.Copied != 1 {
		t.Errorf("copied=%d, want 1 (only the valid object)", res.Copied)
	}
	if res.Rejected != 5 {
		t.Errorf("rejected=%d, want 5", res.Rejected)
	}
	fake.mu.Lock()
	defer fake.mu.Unlock()
	for k := range fake.objects {
		if !strings.HasPrefix(k, "repo/") {
			continue
		}
		if !strings.HasPrefix(k, "repo/data/") || strings.Contains(k, "..") {
			t.Errorf("promotion created a key outside the CAS: %q", k)
		}
	}
	if _, ok := fake.objects["repo/data/../.cvmfspublished"]; ok {
		t.Error("dot-segment key escaped the data prefix")
	}
}

// The ACL must be sent on the copy, or promoted objects are unreadable to
// clients over HTTP (403 -> EIO), exactly as for Put.
//
// NEGATIVE CONTROL: drop `if s.acl != ""` from promoteOne and this fails.
func TestPromoteFromAppliesACL(t *testing.T) {
	s, fake := newTestS3(t, "repo")
	h := hash("ab", "9")
	seed(fake, stageKey(h), "x")

	if _, err := s.PromoteFrom(context.Background(), "stage", 1); err != nil {
		t.Fatalf("PromoteFrom: %v", err)
	}
	fake.mu.Lock()
	defer fake.mu.Unlock()
	if got := fake.acls[repoKey(h)]; got != "public-read" {
		t.Errorf("promoted object ACL = %q, want %q", got, "public-read")
	}
}

// Real S3 pages the listing at 1000 keys and a promotion is expected to exceed
// that. The fake pages at 4, so 25 objects span seven pages.
func TestPromoteFromHandlesTruncatedListing(t *testing.T) {
	s, fake := newTestS3(t, "repo")
	const n = 25
	for i := 0; i < n; i++ {
		seed(fake, "stage/data/ab/"+fmt.Sprintf("%038d", i), "x")
	}

	res, err := s.PromoteFrom(context.Background(), "stage", 3)
	if err != nil {
		t.Fatalf("PromoteFrom: %v", err)
	}
	if res.Copied != n {
		t.Errorf("copied=%d, want %d — the paginator dropped pages", res.Copied, n)
	}
}

// The staging copy goes once promoted; nothing outside staging/ ever does.
//
// NEGATIVE CONTROL: drop the StagingRoot check and the "stage" and "staging"
// refusals below fail. Verified.
func TestRemoveStagedDeletesOnlyItsOwnStagingPrefix(t *testing.T) {
	s, fake := newTestS3(t, "repo")
	for i, lead := range []string{"ab", "cd", "ef", "01", "23", "45"} { // more than a page
		seed(fake, "staging/h/u/job-1/data/"+lead+"/"+strings.Repeat(fmt.Sprint(i), 38), "x")
	}
	seed(fake, "staging/h/u/job-1/junk", "y")
	seed(fake, "staging/h/u/job-10/data/ab/"+strings.Repeat("9", 38), "other job")
	seed(fake, repoKey(hash("ab", "1")), "repository")

	n, err := s.RemoveStaged(context.Background(), "staging/h/u/job-1", 3)
	if err != nil || n != 7 {
		t.Fatalf("RemoveStaged = %d, %v; want 7, nil", n, err)
	}
	for k := range fake.objects {
		if strings.HasPrefix(k, "staging/h/u/job-1/") {
			t.Errorf("%s is left", k)
		}
	}
	if _, ok := get(fake, "staging/h/u/job-10/data/ab/"+strings.Repeat("9", 38)); !ok {
		t.Error("another job's prefix that starts the same was removed")
	}
	if _, ok := get(fake, repoKey(hash("ab", "1"))); !ok {
		t.Error("a repository object was removed")
	}
	for _, bad := range []string{"repo", "stage", "staging", "staging/../repo", "", "staging/h/u",
		"stage/h/u/job-1"} {
		if _, err := s.RemoveStaged(context.Background(), bad, 1); err == nil {
			t.Errorf("RemoveStaged(%q) must refuse", bad)
		}
	}
	other, _ := newTestS3(t, "staging/h/u/repo") // a repository under staging/
	if _, err := other.RemoveStaged(context.Background(), "staging/h/u/repo", 1); err == nil {
		t.Error("the repository's own keys must be refused")
	}
	if _, err := other.RemoveStaged(context.Background(), "staging/h/u/repo/data", 1); err == nil {
		t.Error("a prefix inside the repository's own keys must be refused")
	}
}

// A prefix no promotion removed (a failed publish, one never submitted) goes once it
// is older than the sweep's age; a recent one, or one with any recent object, stays.
//
// NEGATIVE CONTROL: compare with After instead of Before and the old prefix stays.
// Verified.
func TestSweepStagedRemovesOnlyOldPrefixes(t *testing.T) {
	s, fake := newTestS3(t, "repo")
	now := time.Now()
	put := func(key string, age time.Duration) {
		seed(fake, key, "x")
		fake.mtimes[key] = now.Add(-age)
	}
	put("staging/h/u/old/data/ab/"+strings.Repeat("1", 38), 9*24*time.Hour)
	put("staging/h/u/old/data/cd/"+strings.Repeat("2", 38), 8*24*time.Hour)
	put("staging/h/u/mixed/data/ab/"+strings.Repeat("3", 38), 9*24*time.Hour)
	put("staging/h/u/mixed/data/cd/"+strings.Repeat("4", 38), time.Hour) // still being written
	put("staging/h/u/new/data/ab/"+strings.Repeat("5", 38), time.Hour)
	put("staging/stray", 30*24*time.Hour)                                   // not a job's prefix
	seed(fake, "staging/h/u/undated/data/ab/"+strings.Repeat("6", 38), "x") // no date: kept
	put(repoKey(hash("ab", "1")), 30*24*time.Hour)
	put("staging/x/data/ab/"+strings.Repeat("7", 38), 30*24*time.Hour) // a repository "staging/x"

	n, err := s.SweepStaged(context.Background(), now.Add(-7*24*time.Hour), 2)
	if err != nil || n != 1 {
		t.Fatalf("SweepStaged = %d, %v; want 1, nil", n, err)
	}
	for k := range fake.objects {
		if strings.HasPrefix(k, "staging/h/u/old/") {
			t.Errorf("%s is left", k)
		}
	}
	for _, k := range []string{"staging/h/u/mixed/data/ab/" + strings.Repeat("3", 38),
		"staging/h/u/new/data/ab/" + strings.Repeat("5", 38), "staging/stray",
		"staging/h/u/undated/data/ab/" + strings.Repeat("6", 38), repoKey(hash("ab", "1")),
		"staging/x/data/ab/" + strings.Repeat("7", 38)} {
		if _, ok := get(fake, k); !ok {
			t.Errorf("%s was removed", k)
		}
	}
}
