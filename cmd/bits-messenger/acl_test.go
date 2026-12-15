// SPDX-FileCopyrightText: 2026 CERN
// SPDX-License-Identifier: Apache-2.0

package main

import "testing"

func TestHostACL(t *testing.T) {
	rule := hostACL("cern", "bits-admin")
	const mine = "bits/control/cern/host/h1/"

	for _, tc := range []struct {
		name  string
		node  string
		topic string
		write bool
		want  bool
	}{
		{"master publishes desired", "bits-admin", mine + "desired", true, true},
		{"master reads everything", "bits-admin", "bits/control/cern/#", false, true},

		{"host reads its own subtree", "h1", mine + "#", false, true},
		{"host reads its own desired", "h1", mine + "desired", false, true},
		{"host writes its own state", "h1", mine + "state", true, true},
		{"host writes its own reply", "h1", mine + "reply/7", true, true},

		{"host does not write its own desired", "h1", mine + "desired", true, false},
		{"host does not write the subtree root", "h1", mine, true, false},
		{"host does not read another host", "h1", "bits/control/cern/host/h2/desired", false, false},
		{"host does not write another host", "h1", "bits/control/cern/host/h2/state", true, false},
		{"host does not read the whole tree", "h1", "bits/control/cern/#", false, false},
		{"host does not read across hosts with a wildcard", "h1", "bits/control/cern/host/+/desired", false, false},
		{"host does not read another site", "h1", "bits/control/other/host/h1/desired", false, false},
		// The prefix carries a trailing separator, or this would be allowed.
		{"a longer host name is not this host", "h1", "bits/control/cern/host/h1extra/desired", false, false},

		{"no identity reads nothing", "", mine + "desired", false, false},
		{"no identity writes nothing", "", mine + "state", true, false},
		// A wildcard in a node id would otherwise widen the prefix itself: a "+"
		// is a whole level, so the filter below would be inside the prefix.
		{"a wildcard node id reads nothing", "+", "bits/control/cern/host/+/desired", false, false},
		{"a wildcard node id reads no subtree", "+", "bits/control/cern/host/+/#", false, false},
		{"a wildcard node id writes nothing", "#", "bits/control/cern/host/#/state", true, false},
		{"a separator in a node id reads nothing", "h1/x", "bits/control/cern/host/h1/x/desired", false, false},
		// Shared subscriptions do not carry the prefix, so they are refused.
		{"a shared subscription is refused", "h1", "$share/g/bits/control/cern/host/h1/desired", false, false},
	} {
		if got := rule(tc.node, tc.topic, tc.write); got != tc.want {
			t.Errorf("%s: rule(%q, %q, write=%v) = %v, want %v",
				tc.name, tc.node, tc.topic, tc.write, got, tc.want)
		}
	}
}

// The site is part of every topic, so two sites sharing a host do not share a
// subtree even for the same host id.
func TestHostACLSeparatesSites(t *testing.T) {
	cern := hostACL("cern", "bits-admin")
	test := hostACL("cern-testbed", "bits-admin")
	topic := "bits/control/cern/host/h1/state"
	if !cern("h1", topic, true) {
		t.Error("h1 must write its own state at its own site")
	}
	if test("h1", topic, true) {
		t.Error("h1 of the testbed must not write into the production site's subtree")
	}
}

// A site id that is not a legal topic segment yields a rule that allows
// nothing, rather than one whose prefix contains a wildcard.
func TestHostACLRefusesBadSite(t *testing.T) {
	for _, site := range []string{"", "+", "#", "a/b"} {
		rule := hostACL(site, "bits-admin")
		if rule("bits-admin", "bits/control/"+site+"/host/h1/desired", true) {
			t.Errorf("site %q: even the master must get nothing from a bad site", site)
		}
		if rule("h1", "bits/control/"+site+"/host/h1/desired", false) {
			t.Errorf("site %q: a host must get nothing from a bad site", site)
		}
	}
}
