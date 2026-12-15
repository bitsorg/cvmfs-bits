// SPDX-FileCopyrightText: 2026 CERN
// SPDX-License-Identifier: Apache-2.0

// Package controlplane holds the MQTT control plane: the embedded broker, the
// token authentication and topic ACL of its clients, and the revocation
// denylist. The services of a bits site share it, and a CVMFS publisher shares
// it with its receivers.
package controlplane

import (
	"crypto/tls"
	"log/slog"

	mqttbroker "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/hooks/auth"
	"github.com/mochi-mqtt/server/v2/listeners"
)

// StartBroker starts an in-process Mochi MQTT broker exposing a single
// WebSocket listener, so the pull control plane runs ON Stratum 0 with no
// separate broker (mosquitto) container. Receivers connect over ws:// (dev) or
// wss:// (prod) and the publisher connects to the same listener on localhost.
//
// With no authHook the listener is allow-all (dev/testbed); production passes a
// token-auth hook. Caller must call the returned func on shutdown.
func StartBroker(wsAddr string, tlsCfg *tls.Config, authHook *AuthHook, log *slog.Logger) (func(), *mqttbroker.Server, error) {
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
			log.Error("embedded broker serve error", "error", err)
		}
	}()
	scheme := "ws"
	if tlsCfg != nil {
		scheme = "wss"
	}
	log.Info("embedded MQTT broker started", "transport", scheme, "ws_addr", wsAddr)
	return func() { _ = server.Close() }, server, nil
}
