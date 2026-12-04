// Copyright 2026 nfltr
// SPDX-License-Identifier: Apache-2.0

package session

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/nfltr/link"
	"github.com/nfltr/link/peerlink"
	"github.com/nfltr/relay-core/core/identity"
	"github.com/nfltr/relay-core/platform/metrics"
	relayv1 "github.com/nfltr/relay/proto/nfltr/relay/v1"
)

const (
	acrossVendor   = "vendor@example.com"
	acrossCustomer = serviceOwner
	acrossOrg      = "o-customer"
)

// crossPolicy is a CrossPolicy in miniature: organisation acrossOrg is
// bound to acrossCustomer, whose machines it names; grants lists the
// machines it grants the vendor.
type crossPolicy struct {
	mu     sync.Mutex
	names  map[string]identity.MachineID
	grants map[identity.MachineID]bool
	asked  []string // the owners AllowedAcross was asked about
}

func (c *crossPolicy) ResolveAcross(_ identity.Principal, org, name string) (identity.MachineID, error) {
	if org != acrossOrg {
		return "", nil
	}
	return c.names[name], nil
}

func (c *crossPolicy) AllowedAcross(p identity.Principal, agent identity.AgentRef, owner, org string) (bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.asked = append(c.asked, owner)
	return org == acrossOrg && owner == acrossCustomer && p.Owner == acrossVendor && c.grants[agent.Machine], nil
}

func (c *crossPolicy) grant(m identity.MachineID, on bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.grants[m] = on
}

func newAcross(t *testing.T) (*Dispatcher, *crossPolicy) {
	t.Helper()
	policy := &servicePolicy{deny: map[identity.MachineID]bool{}, names: map[string]identity.MachineID{}}
	d := newServiceDispatcher(t, policy)
	d.TCPDispatcher = NewTCPDispatcher(slog.New(slog.DiscardHandler), nil, nil)
	x := &crossPolicy{names: map[string]identity.MachineID{"db": testMachine("db"), "web": testMachine("web")}, grants: map[identity.MachineID]bool{testMachine("db"): true}}
	d.Cross = x
	d.MachineOwner = func(m identity.MachineID) (string, error) { // the composition's (the relay server's machineOwner)
		if m == testMachine("db") || m == testMachine("web") {
			return acrossCustomer, nil
		}
		return "", nil
	}
	publishAgent(t, d, "db", "pp1", acrossCustomer, "pg=tcp")
	publishAgent(t, d, "web", "pp1", acrossCustomer, "pg=tcp")
	return d, x
}

// TestReachAcrossAsksTheHookOnlyAcrossAccounts (Reach.tla XAdmit; mutants
// xorg-hook-same-account, xorg-bare-name, xorg-listing): the CrossPolicy is
// asked for a dial that names an organisation into another account, and
// never inside one account, without an organisation, or for a listing.
func TestReachAcrossAsksTheHookOnlyAcrossAccounts(t *testing.T) {
	d, x := newAcross(t)
	vendor := machinePrincipal("v1", acrossVendor)
	own := machinePrincipal("c1", acrossCustomer)
	db := testRef("db", "pp1")
	if ok, err := d.ReachAcross(vendor, db, acrossOrg); err != nil || !ok {
		t.Fatalf("a granted vendor: %v %v, want reached", ok, err)
	}
	if len(x.asked) != 1 {
		t.Fatalf("the hook was asked %d times, want 1", len(x.asked))
	}
	for name, got := range map[string]func() (bool, error){
		"no organisation named":   func() (bool, error) { return d.Reach(vendor, db, Dial) },
		"a listing":               func() (bool, error) { return d.reach(vendor, db, acrossOrg, List) },
		"a machine not granted":   func() (bool, error) { return d.ReachAcross(vendor, testRef("web", "pp1"), acrossOrg) },
		"another organisation id": func() (bool, error) { return d.ReachAcross(vendor, db, "o-other") },
	} {
		if ok, err := got(); err != nil || ok {
			t.Errorf("%s: %v %v, want refused", name, ok, err)
		}
	}
	x.asked = nil
	// Inside one account the Policy decides alone, whatever the hook says.
	d.Policy.(*servicePolicy).deny[testMachine("db")] = true
	if ok, err := d.ReachAcross(own, db, acrossOrg); err != nil || ok {
		t.Errorf("the account's own machine its Policy denies: %v %v, want refused", ok, err)
	}
	if len(x.asked) != 0 {
		t.Errorf("the hook was asked inside one account: %v", x.asked)
	}
	d.Cross = nil
	if ok, err := d.ReachAcross(vendor, db, acrossOrg); err != nil || ok {
		t.Errorf("no CrossPolicy: %v %v, want refused", ok, err)
	}
}

// TestAcrossOneRefusal (Reach.tla OneRefusal, mutant xorg-refusal-tells):
// a dial into another account that is not admitted gets the same answer,
// whether the organisation, the machine or the grant is missing; an
// admitted one opens, and a bare name stays in the caller's account.
func TestAcrossOneRefusal(t *testing.T) {
	d, _ := newAcross(t)
	vendor := machinePrincipal("v1", acrossVendor)
	reach := d.KeyReach(func() TargetRules { return TargetRules{} })
	got, addr, err := reach(t.Context(), vendor, Target{Name: "db/pg", Org: acrossOrg})
	if err != nil || got != testRef("db", "pp1") || addr != "pg" {
		t.Fatalf("the granted machine: %q %q %v", got, addr, err)
	}
	var first *Refusal
	for name, tg := range map[string]Target{
		"unknown organisation": {Name: "db/pg", Org: "o-nobody"},
		"no such machine":      {Name: "nowhere/pg", Org: acrossOrg},
		"no grant":             {Name: "web/pg", Org: acrossOrg},
		"no grant, no service": {Name: "web/vault", Org: acrossOrg},
		"a machine id":         {Name: string(testMachine("web")) + "/pg", Org: acrossOrg},
		"an agent ref":         {Agent: testRef("web", "pp1"), Service: "pg", Org: acrossOrg},
	} {
		var r *Refusal
		if _, _, err := reach(t.Context(), vendor, tg); !errors.As(err, &r) {
			t.Fatalf("%s: %v, want a refusal", name, err)
		}
		if first == nil {
			first = r
		}
		if *r != *first || r.Msg != AcrossRefusedMsg || r.Reason != relayv1.ErrorReason_ERROR_REASON_AGENT_NOT_FOUND {
			t.Errorf("%s: %+v, want the one refusal %+v", name, *r, *first)
		}
	}
	// A bare name names the caller's account only (mutant xorg-bare-name).
	var r *Refusal
	if _, _, err := reach(t.Context(), vendor, Target{Name: "db/pg"}); !errors.As(err, &r) || r.Msg == AcrossRefusedMsg {
		t.Errorf("a bare name: %v, want the caller's own account's answer", err)
	}
	// An admitted caller is told what its own account's opens are told.
	if _, _, err := reach(t.Context(), vendor, Target{Name: "db/vault", Org: acrossOrg}); !errors.As(err, &r) || r.Reason != relayv1.ErrorReason_ERROR_REASON_UNKNOWN_SERVICE {
		t.Errorf("an admitted caller, a service the machine lacks: %v, want UNKNOWN_SERVICE", err)
	}
}

// cutSession is an open session that records its Reset.
type cutSession struct {
	peerlink.Session
	once   sync.Once
	closed chan struct{}
}

func (s *cutSession) Reset() error {
	s.once.Do(func() { close(s.closed) })
	return nil
}

// TestRecheckAcrossCutsARevokedSession (Reach.tla ReadStatus,
// RevokeCutsCrossSession; mutant xorg-revoked-grant) and the session's
// payer (Metering.tla CrossChargedToDialer; mutants cross-owner-pays,
// cross-both-pay): a session into another account is its dialer's, is
// kept while the grant holds and ended by the recheck after it is
// revoked; a session of the account's own machine has no other payer and
// is not held.
func TestRecheckAcrossCutsARevokedSession(t *testing.T) {
	d, x := newAcross(t)
	var opened []*cutSession
	d.TCPDispatcher.Links = linkOpenerFunc(func(context.Context, TCPEndpoint) (PeerSession, error) {
		s := &cutSession{closed: make(chan struct{})}
		opened = append(opened, s)
		return s, nil
	})
	c := &Core{Dispatcher: d, TCPDispatcher: d.TCPDispatcher, Reach: d.KeyReach(func() TargetRules { return TargetRules{} }), DialPolicy: func() (int, time.Duration) { return 1, time.Millisecond }}
	vendor := machinePrincipal("v1", acrossVendor)
	out, err := c.Open(t.Context(), vendor, Target{Name: "db/pg", Org: acrossOrg})
	if err != nil || out.Payer != acrossVendor {
		t.Fatalf("the vendor's open: payer %q, %v; want the dialer %s", out.Payer, err, acrossVendor)
	}
	own, err := c.Open(t.Context(), machinePrincipal("c1", acrossCustomer), Target{Name: "db/pg", Org: acrossOrg})
	if err != nil || own.Payer != "" {
		t.Fatalf("the account's own open: payer %q, %v; want the agent's owner", own.Payer, err)
	}
	if n := c.RecheckAcross(acrossOrg); n != 0 {
		t.Fatalf("a recheck while the grant holds ended %d sessions", n)
	}
	x.grant(testMachine("db"), false)
	if n := c.RecheckAcross("o-other"); n != 0 {
		t.Fatalf("another organisation's recheck ended %d sessions", n)
	}
	if n := c.RecheckAcross(acrossOrg); n != 1 {
		t.Fatalf("the recheck after the revoke ended %d sessions, want 1 (the vendor's)", n)
	}
	select {
	case <-opened[0].closed:
	default:
		t.Fatal("the vendor's session was not reset")
	}
	select {
	case <-opened[1].closed:
		t.Fatal("the account's own session was reset")
	default:
	}
	out.Release()
	x.grant(testMachine("db"), true)
	if len(c.acrossHeld.m) != 0 {
		t.Fatalf("%d sessions held after release", len(c.acrossHeld.m))
	}
}

// TestOpenPayerMeter: a session with a payer is metered to it and to no
// other account.
func TestOpenPayerMeter(t *testing.T) {
	d, _ := newAcross(t)
	metrics.EnableUsage()
	m := d.OpenPayerMeter(metrics.PathConnect, testRef("db", "pp1"), acrossVendor)
	m.Live(func() (int64, int64) { return 10, 20 })
	m.End()
	got := map[string]uint64{}
	metrics.TakeUsage(func(u metrics.Usage) {
		if u.AgentID == testRef("db", "pp1") {
			got[u.Account] += u.ToAgent + u.FromAgent
		}
	})
	if len(got) != 1 || got[acrossVendor] != 30 {
		t.Fatalf("usage %v, want 30 bytes under %s only", got, acrossVendor)
	}
}

// TestServingReplicaRechecksAcross (Reach.tla XAdmit at the replica that
// serves the session): a session another replica forwarded for a caller of
// another account is re-checked with the organisation its open named, by
// this replica's own CrossPolicy; without the organisation it is the
// missing agent's answer, as before.
func TestServingReplicaRechecksAcross(t *testing.T) {
	d, x := newAcross(t)
	td := d.TCPDispatcher
	td.reach, td.reachAcross = d.Reach, d.ReachAcross // WireTCP's
	vendor := machinePrincipal("v1", acrossVendor)
	ep := TCPEndpoint{AgentID: testRef("db", "pp1"), TargetAddr: "pg", Caller: vendor, Org: acrossOrg}
	if err := td.recheck(ep); err != nil {
		t.Fatalf("the granted vendor's forwarded session: %v", err)
	}
	bare := ep
	bare.Org = ""
	if err := td.recheck(bare); err == nil {
		t.Fatal("a forwarded session of another account that names no organisation was served")
	}
	x.grant(testMachine("db"), false)
	err := td.recheck(ep)
	if a, ok := errors.AsType[*link.Abort](err); !ok || a.Msg != AcrossRefusedMsg {
		t.Fatalf("after the revoke: %v, want the one refusal", err)
	}
}
