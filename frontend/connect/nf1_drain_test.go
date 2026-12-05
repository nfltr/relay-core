// Copyright 2026 nfltr
// SPDX-License-Identifier: Apache-2.0

package connect

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/nfltr/link"
	"github.com/nfltr/relay-core/core/identity"
	"github.com/nfltr/relay-core/core/session"
	relayv1 "github.com/nfltr/relay/proto/nfltr/relay/v1"
	"github.com/nfltr/relay/proto/pb"
	"github.com/nfltr/relay/proto/wire/agentservices"
	"github.com/nfltr/relay/proto/wire/dataplane"
)

// TestNF1OpenWhileDrainingIsDraining: a relay draining for a restart
// answers an nf1 open it cannot serve here (the address's agent already
// moved to the new process) RELAY_DRAINING, on which the client opens
// again and reaches the new process; never "not served", which a client
// takes as final. Before the drain the same open is "not served".
func TestNF1OpenWhileDrainingIsDraining(t *testing.T) {
	f := &Frontend{Logger: slog.New(slog.DiscardHandler), Core: &session.Core{
		Dispatcher:    &session.Dispatcher{}, // no nf1 index: no agent serves an address here
		TCPDispatcher: session.NewTCPDispatcher(slog.New(slog.DiscardHandler), nil, nil),
		Reach:         func(context.Context, identity.Principal, session.Target) (string, string, error) { return "", "", nil },
	}}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.serveData(w, r, identity.Principal{}, Config{E2EEPolicy: "allow", NF1: true})
	}))
	defer srv.Close()
	answer := func() relayv1.ErrorReason {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		nc, err := net.Dial("tcp", srv.Listener.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		mux, _, err := dataplane.Upgrade(ctx, nc, "relay", "", session.TCPDataWindow)
		if err != nil {
			t.Fatal(err)
		}
		defer mux.Close() //nolint:errcheck
		// The open goes out before the client reads the relay's GOAWAY
		// (Serve not yet running): the open crosses it.
		s, err := mux.Open(&pb.TCPData{Nf1Rid: bytes.Repeat([]byte{1}, agentservices.RIDSize), E2Ee: true, Answer: true})
		if err != nil {
			t.Fatal(err)
		}
		go func() { _ = mux.Serve(nil) }()
		var a *link.Abort
		if err := s.Answered(ctx); !errors.As(err, &a) {
			t.Fatalf("the open's answer: %v; want a refusal", err)
		}
		reason, _ := dataplane.AbortReason(a)
		return reason
	}
	if got := answer(); got != relayv1.ErrorReason_ERROR_REASON_AGENT_OFFLINE {
		t.Fatalf("before the drain: %v; want AGENT_OFFLINE (not served)", got)
	}
	f.Clients.Drain(time.Now().Add(5 * time.Second))
	if got := answer(); got != relayv1.ErrorReason_ERROR_REASON_RELAY_DRAINING {
		t.Fatalf("draining: %v; want RELAY_DRAINING", got)
	}
}
