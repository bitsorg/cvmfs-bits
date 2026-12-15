// SPDX-FileCopyrightText: 2026 CERN
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"strings"

	"cvmfs.io/prepub/internal/broker"
	"cvmfs.io/prepub/internal/controlplane"
)

// hostPrefix is where one host's control traffic lives, with the trailing
// separator: without it "h1/" would also match a host named "h1extra".
func hostPrefix(site, host string) string {
	return "bits/control/" + site + "/host/" + host + "/"
}

// hostACL is the messenger's rule: the master may do anything; a host may read
// only under its own subtree and write only its own state and replies. Ids are
// validated, or a "+" or "#" in one would widen the prefix to a wildcard.
// Shared subscriptions ($share/...) are refused, since they do not carry it.
func hostACL(site, master string) controlplane.ACLRule {
	if broker.ValidateNodeID(site) != nil {
		return func(string, string, bool) bool { return false }
	}
	return func(node, topic string, write bool) bool {
		if node != "" && node == master {
			return true
		}
		if node == "" || broker.ValidateNodeID(node) != nil {
			return false
		}
		own := hostPrefix(site, node)
		if !write {
			// A SUBSCRIBE filter must sit inside the host's own subtree.
			return strings.HasPrefix(topic, own)
		}
		return topic == own+"state" || strings.HasPrefix(topic, own+"reply/")
	}
}
