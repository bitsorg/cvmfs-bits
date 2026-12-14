// SPDX-FileCopyrightText: 2026 CERN
// SPDX-License-Identifier: Apache-2.0

package controlplane

import (
	"encoding/json"
	"fmt"
	"net/http"

	mqttbroker "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/packets"

	"cvmfs.io/prepub/internal/broker"
	"cvmfs.io/prepub/pkg/observe"
)

// RevokeRequest names exactly one node; unknown fields are refused.
type RevokeRequest struct {
	Node string `json:"node"`
}

// RevokeHandler handles an already authorized revoke: it adds the node to the
// shared denylist (refusing future enroll/connect) and disconnects its live
// broker sessions. With undo it lifts the revocation instead; that is a
// separate route, so a publisher without it answers 404 rather than revoking.
// The TLS control endpoints and the API routes (behind the API auth) share it.
// It carries no authorization of its own: every caller must gate it.
func RevokeHandler(revoc *Revocation, hook *AuthHook, srv *mqttbroker.Server,
	adminNode string, obs *observe.Provider, undo bool) http.Handler {
	// Without a named administrator the guard below cannot fire, which would
	// leave that identity revocable by anyone past the caller's own gate.
	if adminNode == "" {
		obs.Logger.Error("control plane: no administrator named; refusing to serve revoke")
		return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			http.Error(w, "revoke is disabled: no administrator is configured", http.StatusInternalServerError)
		})
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req RevokeRequest
		dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<16))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&req); err != nil || req.Node == "" {
			http.Error(w, "bad request: {\"node\":\"...\"} required", http.StatusBadRequest)
			return
		}
		if err := broker.ValidateNodeID(req.Node); err != nil {
			http.Error(w, "bad request: "+err.Error(), http.StatusBadRequest)
			return
		}
		if req.Node == adminNode {
			http.Error(w, fmt.Sprintf("refusing to revoke %q (the control-plane administrator)", adminNode), http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if undo {
			if err := revoc.Unrevoke(req.Node); err != nil {
				obs.Logger.Error("control-plane: un-revoke not saved; node stays revoked", "node", req.Node, "error", err)
				http.Error(w, "still revoked: saving the denylist failed", http.StatusInternalServerError)
				return
			}
			obs.Logger.Info("control-plane: node un-revoked", "node", req.Node)
			_ = json.NewEncoder(w).Encode(map[string]any{"unrevoked": req.Node})
			return
		}
		perr := revoc.Revoke(req.Node)
		dropped := 0
		if hook != nil && srv != nil {
			for _, cid := range hook.ClientsForNode(req.Node) {
				if cl, ok := srv.Clients.Get(cid); ok {
					_ = srv.DisconnectClient(cl, packets.ErrAdministrativeAction)
					dropped++
				}
			}
		}
		if perr != nil {
			obs.Logger.Error("control-plane: node revoked but the denylist could not be saved",
				"node", req.Node, "sessions_dropped", dropped, "error", perr)
			http.Error(w, "revoked until restart only: saving the denylist failed", http.StatusInternalServerError)
			return
		}
		obs.Logger.Info("control-plane: node revoked", "node", req.Node, "sessions_dropped", dropped)
		_ = json.NewEncoder(w).Encode(map[string]any{"revoked": req.Node, "sessions_dropped": dropped})
	})
}
