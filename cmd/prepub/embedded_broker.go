// SPDX-FileCopyrightText: 2026 CERN
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"fmt"
	"net"
)

// localBrokerURL is the URL the publisher's own clients use to reach the
// embedded broker listening on wsAddr: always localhost, on the listener's
// port, whatever host it is bound to (":1882", "0.0.0.0:1882", "[::]:1882").
func localBrokerURL(wsAddr string, useTLS bool) (string, error) {
	_, port, err := net.SplitHostPort(wsAddr)
	if err != nil || port == "" {
		return "", fmt.Errorf("embedded broker address %q: want host:port or :port", wsAddr)
	}
	scheme := "ws"
	if useTLS {
		scheme = "wss"
	}
	return scheme + "://" + net.JoinHostPort("localhost", port), nil
}
