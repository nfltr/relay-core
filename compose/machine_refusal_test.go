// Copyright 2026 nfltr
// SPDX-License-Identifier: Apache-2.0

package compose

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/nfltr/relay-core/core/identity"
	"github.com/nfltr/relay/client/machinecred"
	"github.com/nfltr/relay/proto/wire/dataplane"
)

type refusingWith struct{ err error }

func (refusingWith) Name() string { return "accounts" }
func (r refusingWith) Authenticate(context.Context, identity.Credential) (identity.Principal, error) {
	return identity.Principal{}, r.err
}

// TestMachineRefusalNamesItsReasonOnOwnRequests: the relay's own HTTP
// routes (ownRequests) refuse a machine 401 with the provider's reason in
// the status JSON (lane REFUSALWHY2).
func TestMachineRefusalNamesItsReasonOnOwnRequests(t *testing.T) {
	for err, want := range map[error]machinecred.Reason{
		identity.ErrMachineRevoked:     machinecred.ReasonRevoked,
		identity.ErrMachineExpired:     machinecred.ReasonExpired,
		identity.ErrMachineNotEnrolled: machinecred.ReasonNotEnrolled,
	} {
		auth := identity.NewAuthenticator("accounts", refusingWith{fmt.Errorf("security: %w", err)})
		h := ownRequests(auth, http.NotFoundHandler(), nil)
		r := httptest.NewRequest(http.MethodGet, "/v1/x", nil)
		r.Header.Set("Authorization", "Bearer k")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if got := machinecred.ReasonOf(&dataplane.NoUpgradeError{Body: w.Body.String()}); w.Code != http.StatusUnauthorized || got != want {
			t.Errorf("%v: answered %d %q (reason %v), want 401 reason %v", err, w.Code, w.Body.String(), got, want)
		}
	}
}
