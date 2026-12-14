// SPDX-FileCopyrightText: 2026 CERN
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"cvmfs.io/prepub/internal/broker"
	"cvmfs.io/prepub/internal/controlplane"
)

// publisherPresenceACL is this publisher's rule: publisherNode may do anything; others may
// SUBSCRIBE freely but may only PUBLISH to their own presence topic — not
// announce/published, nor another node's presence.
func publisherPresenceACL(publisherNode string) controlplane.ACLRule {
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
