// Copyright 2026 nfltr
// SPDX-License-Identifier: Apache-2.0

package connect

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/nfltr/relay-core/core/identity"
	"github.com/nfltr/relay/client/machinecred"
	relayv1 "github.com/nfltr/relay/proto/nfltr/relay/v1"
	"github.com/nfltr/relay/proto/wire/agentwire"
	"github.com/nfltr/relay/proto/wire/dataplane"
)

// refusingWith refuses every credential with err.
type refusingWith struct{ err error }

func (refusingWith) Name() string { return "accounts" }
func (r refusingWith) Authenticate(context.Context, identity.Credential) (identity.Principal, error) {
	return identity.Principal{}, r.err
}

// TestMachineRefusalNamesItsReasonOnTheDataConnection, over a real
// listener: a machine refused at its data connection's upgrade reads 401
// (old clients) and, in the client's words, the provider's reason
// (lane REFUSALWHY2).
func TestMachineRefusalNamesItsReasonOnTheDataConnection(t *testing.T) {
	for _, tc := range []struct {
		err  error
		line string
	}{
		{identity.ErrMachineRevoked, "the relay no longer accepts this machine: it was revoked: sign in again: nfltr config login"},
		{identity.ErrMachineExpired, "the relay no longer accepts this machine: its certificate expired more than 90 days ago (the machine was offline) and no longer renews: sign in again: nfltr config login"},
		{identity.ErrMachineNotEnrolled, "the relay knows no enrolled machine for this credential: sign in to enrol it: nfltr config login"},
	} {
		auth := identity.NewAuthenticator("accounts", refusingWith{fmt.Errorf("security: %w", tc.err)})
		f := &Frontend{Config: func() Config { return Config{Enabled: true} }}
		f.Caller = func(r *http.Request) (identity.Principal, error) {
			p, _, err := RequestPrincipal(auth, r, identity.Credential{})
			return p, err
		}
		srv := httptest.NewServer(f)
		nc, err := net.Dial("tcp", srv.Listener.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		_ = nc.SetDeadline(time.Now().Add(5 * time.Second))
		_, err = dataplane.RequestUpgrade(nc, "relay.test", "k")
		_ = nc.Close()
		srv.Close()
		c := &machinecred.Credential{}
		c.SetSignIn("nfltr config login")
		nu, _ := errors.AsType[*dataplane.NoUpgradeError](err)
		if got := c.Refusal(err); nu == nil || nu.Status != http.StatusUnauthorized || got.Error() != tc.line {
			t.Errorf("%v: %v (%v), want 401 and %q", tc.err, got, err, tc.line)
		}
	}
}

// TestUnenrolledKeyRefusedOnConnect's rows for every typed machine
// refusal: the reason in the 401's status JSON.
func TestMachineRefusalNamesItsReasonOnConnect(t *testing.T) {
	for err, reason := range map[error]relayv1.ErrorReason{
		identity.ErrMachineRevoked:     relayv1.ErrorReason_ERROR_REASON_MACHINE_REVOKED,
		identity.ErrMachineExpired:     relayv1.ErrorReason_ERROR_REASON_MACHINE_EXPIRED,
		identity.ErrMachineNotEnrolled: relayv1.ErrorReason_ERROR_REASON_MACHINE_NOT_ENROLLED,
	} {
		f := &Frontend{
			Config: func() Config { return Config{Enabled: true} },
			Caller: func(*http.Request) (identity.Principal, error) { return identity.Principal{}, fmt.Errorf("x: %w", err) },
		}
		r := httptest.NewRequest(http.MethodGet, dataplane.UpgradePath, nil)
		r.Header.Set(agentwire.GenerationKey, "2")
		w := httptest.NewRecorder()
		f.ServeHTTP(w, r)
		if w.Code != http.StatusUnauthorized || !containsReason(w.Body.String(), reason) {
			t.Errorf("%v: answered %d %q, want 401 with %s", err, w.Code, w.Body.String(), reason)
		}
	}
}

func containsReason(body string, reason relayv1.ErrorReason) bool {
	r := machinecred.ReasonOf(&dataplane.NoUpgradeError{Body: body})
	return r == machinecred.ReasonNamed(reason.String())
}
