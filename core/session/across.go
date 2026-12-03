// Copyright 2026 nfltr
// SPDX-License-Identifier: Apache-2.0

package session

// A dial into another account (relay-server
// docs/decisions/cross-account-org-reach-2026-12-03.md; spec/Reach.tla
// XDial, XAnswer, ReadStatus): the open names the organisation in its own
// field and a machine of it by name; the CrossPolicy resolves and admits
// it; every dial it does not admit gets one answer; an admitted session
// is held here so that RecheckAcross ends it once the organisation's
// status no longer grants it.

import (
	"context"
	"strings"
	"sync"

	"github.com/nfltr/relay-core/core/identity"
	relayv1 "github.com/nfltr/relay/proto/nfltr/relay/v1"
	"github.com/nfltr/relay/proto/wire/agentservices"
)

// AcrossRefusedMsg is the one answer of a dial into another account that
// is not admitted, whatever the cause: no such organisation, the caller's
// account bound to none, no such machine, no grant in force (Reach.tla
// OneRefusal, mutant xorg-refusal-tells).
const AcrossRefusedMsg = "refused: no grant in force of that organisation names this machine's organisation and that machine"

func acrossRefused() *Refusal {
	return &Refusal{Reason: relayv1.ErrorReason_ERROR_REASON_AGENT_NOT_FOUND, Msg: AcrossRefusedMsg}
}

// resolveAcross is ResolveTarget of an open that names an organisation
// (t.Org): t.Name is "<machine name>/<service>", the machine resolved in
// the account the organisation is bound to and admitted before anything
// about it is answered. An admitted caller gets the answers of its own
// account's opens (offline, unknown service). The admission is asked for
// the machine before its agents are read, so the composition sets
// Dispatcher.MachineOwner (a machine's account without an agent of it).
func (d *Dispatcher) resolveAcross(ctx context.Context, caller identity.Principal, t Target, rules TargetRules) (string, string, error) {
	where, svc, ok := strings.Cut(t.Name, "/")
	target := t.Service
	if target == "" {
		target = svc
	}
	if !ok || t.Agent != "" || d.Cross == nil || caller.Owner == "" || !identity.ValidMachineName(where) ||
		!agentservices.ValidName(svc) || !identity.ValidService(svc) || (target != svc && target != agentservices.DatagramTarget(svc)) {
		return "", "", acrossRefused()
	}
	unavailable := &Refusal{Reason: relayv1.ErrorReason_ERROR_REASON_DIRECTORY_UNAVAILABLE, Msg: "the relay's directory is unavailable"}
	machine, err := d.Cross.ResolveAcross(caller, t.Org, where)
	if err != nil {
		return "", "", unavailable
	}
	reaches := func(agentID string) (bool, error) {
		if d.IsInternalAgent(agentID) {
			return false, nil
		}
		return d.ReachAcross(caller, agentID, t.Org)
	}
	if machine == "" {
		return "", "", acrossRefused()
	}
	switch ok, err := reaches(identity.AgentRef{Machine: machine, Service: svc}.String()); {
	case err != nil:
		return "", "", unavailable
	case !ok:
		return "", "", acrossRefused()
	}
	agent, refusal := d.machineService(ctx, reaches, machine, where, target, t.Exclude)
	if refusal != nil {
		return "", "", refusal
	}
	agentID, targetAddr, refusal := d.ConnectTarget(ctx, reaches, agent, target, rules)
	if refusal != nil {
		return "", "", refusal
	}
	if reason, msg := d.e2eeAnswer(agentID, target, t.E2EE, rules); reason != 0 {
		return "", "", &Refusal{Reason: reason, Msg: msg, AgentID: agentID}
	}
	return agentID, targetAddr, nil
}

// across reports whether agentID is of another account than caller's.
func (d *Dispatcher) across(caller identity.Principal, agentID string) bool {
	ref, err := identity.ParseAgentRef(agentID)
	if err != nil || d.SingleTenant {
		return false
	}
	owner, err := d.agentOwner(ref, agentID)
	return err == nil && owner != "" && owner != caller.Owner
}

// heldAcross is one open session into another account.
type heldAcross struct {
	caller  identity.Principal
	agentID string
	org     string
	cut     resetter
}

// resetter ends a session as failed (peerlink.Session.Reset): its
// opener reads an error, never an end of stream.
type resetter interface{ Reset() error }

// acrossHeld is a Core's open sessions into other accounts.
type acrossHeld struct {
	mu sync.Mutex
	m  map[*heldAcross]struct{}
}

// holdAcross holds s, caller's session to agentID admitted by org's
// grant, until the returned release (which also runs release).
func (c *Core) holdAcross(caller identity.Principal, agentID, org string, s resetter, release func()) func() {
	h := &heldAcross{caller: caller, agentID: agentID, org: org, cut: s}
	c.acrossHeld.mu.Lock()
	if c.acrossHeld.m == nil {
		c.acrossHeld.m = map[*heldAcross]struct{}{}
	}
	c.acrossHeld.m[h] = struct{}{}
	c.acrossHeld.mu.Unlock()
	return func() {
		c.acrossHeld.mu.Lock()
		delete(c.acrossHeld.m, h)
		c.acrossHeld.mu.Unlock()
		if release != nil {
			release()
		}
	}
}

// RecheckAcross asks the reach decision again for every open session
// organisation org's grants admitted and ends those it now refuses (a
// revoked grant: Reach.tla ReadStatus, RevokeCutsCrossSession, mutant
// xorg-revoked-grant) as failed (a reset: a cut stream is never taken
// for a whole one); a decision that fails keeps the session (the next
// status asks again). It returns how many it ended. The composition calls
// it when it takes a newer status of org.
func (c *Core) RecheckAcross(org string) int {
	c.acrossHeld.mu.Lock()
	var held []*heldAcross
	for h := range c.acrossHeld.m {
		if h.org == org {
			held = append(held, h)
		}
	}
	c.acrossHeld.mu.Unlock()
	n := 0
	for _, h := range held {
		if ok, err := c.Dispatcher.ReachAcross(h.caller, h.agentID, h.org); err == nil && !ok {
			_ = h.cut.Reset()
			n++
		}
	}
	return n
}
