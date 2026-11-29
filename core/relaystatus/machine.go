// Copyright 2026 nfltr
// SPDX-License-Identifier: Apache-2.0

package relaystatus

import (
	"errors"

	"github.com/nfltr/relay-core/core/identity"
	relayv1 "github.com/nfltr/relay/proto/nfltr/relay/v1"
)

// MachineReason is the reason a provider's typed machine refusal names
// (revoked, expired past the renewal grace, not enrolled), which every
// machine refusal answers Unauthenticated / 401 with (relay-server
// docs/decisions/machine-refusal-reason-2026-11-29.md); false for another
// error.
func MachineReason(err error) (relayv1.ErrorReason, bool) {
	switch {
	case errors.Is(err, identity.ErrMachineRevoked):
		return relayv1.ErrorReason_ERROR_REASON_MACHINE_REVOKED, true
	case errors.Is(err, identity.ErrMachineExpired):
		return relayv1.ErrorReason_ERROR_REASON_MACHINE_EXPIRED, true
	case errors.Is(err, identity.ErrMachineNotEnrolled):
		return relayv1.ErrorReason_ERROR_REASON_MACHINE_NOT_ENROLLED, true
	}
	return 0, false
}
