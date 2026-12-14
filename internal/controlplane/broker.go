// SPDX-FileCopyrightText: 2026 CERN
// SPDX-License-Identifier: Apache-2.0

// Package controlplane holds the MQTT control plane: the embedded broker, the
// token authentication and topic ACL of its clients, and the revocation
// denylist. The commands of this module share it; being under internal/ it is
// not importable from another module.
package controlplane

import (
	"crypto/tls"

	mqttbroker "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/hooks/auth"
	"github.com/mochi-mqtt/server/v2/listeners"

	"cvmfs.io/prepub/pkg/observe"
)

// StartBroker starts an in-process Mochi MQTT broker exposing a single
// WebSocket listener, so the pull control plane runs ON Stratum 0 with no
// separate broker (mosquitto) container. Receivers connect over ws:// (dev) or
// wss:// (prod) and the publisher connects to the same listener on localhost.
//
// With no authHook the listener is allow-all (dev/testbed); production passes a
// token-auth hook. Caller must call the returned func on shutdown.
func StartBroker(wsAddr string, tlsCfg *tls.Config, authHook *AuthHook, obs *observe.Provider) (func(), *mqttbroker.Server, error) {
	server := mqttbroker.New(&mqttbroker.Options{InlineClient: false})
	if authHook != nil {
		if err := server.AddHook(authHook, nil); err != nil {
			return nil, nil, err
		}
	} else {
		if err := server.AddHook(new(auth.AllowHook), nil); err != nil {
			return nil, nil, err
		}
	}
	ws := listeners.NewWebsocket(listeners.Config{ID: "cp-ws", Address: wsAddr, TLSConfig: tlsCfg})
	if err := server.AddListener(ws); err != nil {
		return nil, nil, err
	}
	go func() {
		if err := server.Serve(); err != nil {
			obs.Logger.Error("embedded broker serve error", "error", err)
		}
	}()
	scheme := "ws"
	if tlsCfg != nil {
		scheme = "wss"
	}
	obs.Logger.Info("embedded MQTT broker started", "transport", scheme, "ws_addr", wsAddr)
	return func() { _ = server.Close() }, server, nil
}
