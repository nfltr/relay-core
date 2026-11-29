// Copyright 2026 nfltr
// SPDX-License-Identifier: Apache-2.0

package grpcauth

import (
	"context"
	"fmt"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/nfltr/relay-core/core/identity"
	"github.com/nfltr/relay/client/machinecred"
	"github.com/nfltr/relay/client/rpcclient"
	relayv1 "github.com/nfltr/relay/proto/nfltr/relay/v1"
)

// machineRefusals: each typed machine refusal a provider states and the
// reason the relay's answer names (lane REFUSALWHY2).
var machineRefusals = []struct {
	err    error
	reason relayv1.ErrorReason
}{
	{identity.ErrMachineRevoked, relayv1.ErrorReason_ERROR_REASON_MACHINE_REVOKED},
	{identity.ErrMachineExpired, relayv1.ErrorReason_ERROR_REASON_MACHINE_EXPIRED},
	{identity.ErrMachineNotEnrolled, relayv1.ErrorReason_ERROR_REASON_MACHINE_NOT_ENROLLED},
}

// refusingWith refuses every credential with err.
type refusingWith struct{ err error }

func (refusingWith) Name() string { return "accounts" }
func (r refusingWith) Authenticate(context.Context, identity.Credential) (identity.Principal, error) {
	return identity.Principal{}, r.err
}

// TestMachineRefusalNamesItsReasonOnGRPC: a machine refused at a gRPC
// stream's admission (the tunnel, the agent's registration) reads
// Unauthenticated, as old clients branch on, with the provider's reason
// in its ErrorInfo, also when the provider wrapped it.
func TestMachineRefusalNamesItsReasonOnGRPC(t *testing.T) {
	for _, tc := range machineRefusals {
		auth := identity.NewAuthenticator("accounts", refusingWith{fmt.Errorf("security: %w", tc.err)})
		ctx := metadata.NewIncomingContext(t.Context(), metadata.Pairs("x-nfltr-token", "k"))
		_, err := metadataPrincipal(ctx, auth)
		if s, _ := status.FromError(err); s.Code() != codes.Unauthenticated || !hasReason(s, tc.reason) {
			t.Errorf("%v: %v, want Unauthenticated %s", tc.err, err, tc.reason)
		}
	}
}

// revocable is a machine's provider whose machine the relay revokes.
type revocable struct {
	id      identity.MachineID
	revoked atomic.Bool
}

func (*revocable) Name() string { return "accounts" }
func (r *revocable) Authenticate(_ context.Context, c identity.Credential) (identity.Principal, error) {
	if c.Token != "k" {
		return identity.Principal{}, identity.ErrUnknownCredential
	}
	if r.revoked.Load() {
		return identity.Principal{}, identity.ErrMachineRevoked
	}
	return identity.Principal{Owner: "o", Subject: "m", Machine: r.id}, nil
}

// TestRevokedConnectedMachineIsToldOnItsNextSession, over a real
// listener: a machine holds a stream; the relay revokes it; the stream
// ends as a credential's end (the client redials, relay-server spec
// MachineAuth.tla AgentStopsOnlyRefused) and the redial's refusal reads,
// in the client's words, "it was revoked" within seconds.
func TestRevokedConnectedMachineIsToldOnItsNextSession(t *testing.T) {
	prov := &revocable{id: identity.NewMachineID()}
	auth := identity.NewAuthenticator("accounts", prov)
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer(grpc.StreamInterceptor(AuthStreamInterceptor(auth)))
	healthpb.RegisterHealthServer(srv, health.NewServer())
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	cc, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cc.Close() })
	ctx := metadata.AppendToOutgoingContext(t.Context(), "x-nfltr-token", "k")
	session := func() (healthpb.Health_WatchClient, error) {
		w, err := healthpb.NewHealthClient(cc).Watch(ctx, &healthpb.HealthCheckRequest{})
		if err == nil {
			_, err = w.Recv()
		}
		return w, err
	}
	w, err := session()
	if err != nil {
		t.Fatalf("the enrolled machine's session: %v", err)
	}

	start := time.Now()
	prov.revoked.Store(true)
	if n := auth.Revoke(identity.Key("accounts", "m")); n != 1 {
		t.Fatalf("revoke cut %d connections, want 1", n)
	}
	if _, err := w.Recv(); !rpcclient.IsCredentialEnded(err) {
		t.Fatalf("the held session ended with %v, want the credential's end (redial)", err)
	}
	_, err = session()
	c := &machinecred.Credential{}
	c.SetSignIn("nfltr config login")
	want := "the relay no longer accepts this machine: it was revoked: sign in again: nfltr config login"
	if got := c.Refusal(err); got == nil || got.Error() != want || rpcclient.FatalClass(err) != rpcclient.FatalAuth {
		t.Fatalf("the next session: %v, want %q (fatal)", got, want)
	}
	if d := time.Since(start); d > 5*time.Second {
		t.Fatalf("told after %v, want within seconds", d)
	}
}
