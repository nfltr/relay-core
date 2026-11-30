// Copyright 2026 nfltr
// SPDX-License-Identifier: Apache-2.0

package session

import (
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/nfltr/relay-core/core/directory"
	"github.com/nfltr/relay-core/core/identity"
	relayv1 "github.com/nfltr/relay/proto/nfltr/relay/v1"
	"github.com/nfltr/relay/proto/wire/agentservices"
)

// publishAgent connects agent of machine seed of account declaring
// services (its dispatcher record) and returns its ref.
func publishAgent(t *testing.T, d *Dispatcher, seed, agent, account, services string) string {
	t.Helper()
	ref := testRef(seed, agent)
	s := directory.Session{Since: time.Now(), Account: account, Services: services}
	if _, err := d.IPInventory.(directory.SessionStore).ClaimSession(t.Context(), ref, s, nil, nil, time.Minute); err != nil {
		t.Fatal(err)
	}
	return ref
}

// TestResolveName (cat-parity "Lane CATOPEN4: open by name"): the relay
// resolves <where>/<service> as the client's lookup did: a machine of the
// account by name or id (its one agent serving the service; none online,
// the agent named like the service, held; online and not serving,
// UNKNOWN_SERVICE; two serving, INVALID_ARGUMENT), else a group publishing
// the service (end-to-end only), both refused, neither not found.
func TestResolveName(t *testing.T) {
	const other = "bob@example.com"
	for _, tc := range []struct {
		name   string
		open   Target
		want   string // agent ref ("seed/agent"); "": refused with reason
		reason relayv1.ErrorReason
		target string
	}{
		{"machine by name", Target{Name: "web/pg", E2EE: true}, "web/pp1", 0, "pg"},
		{"machine by name, plain", Target{Name: "web/pg"}, "web/pp1", 0, "pg"},
		{"machine by name, target named", Target{Name: "web/pg", Service: "pg"}, "web/pp1", 0, "pg"},
		{"machine by name, its udp kind", Target{Name: "web/dns", Service: agentservices.DatagramTarget("dns")}, "web/pp1", 0, agentservices.DatagramTarget("dns")},
		{"machine by id", Target{Name: string(testMachine("web")) + "/pg"}, "web/pp1", 0, "pg"},
		{"machine offline: the agent named like the service, held", Target{Name: "cold/pg"}, "cold/pg", 0, "pg"},
		{"machine online, not serving it", Target{Name: "web/vault"}, "", relayv1.ErrorReason_ERROR_REASON_UNKNOWN_SERVICE, ""},
		{"machine online, not serving its udp kind", Target{Name: "web/pg", Service: agentservices.DatagramTarget("pg")}, "", relayv1.ErrorReason_ERROR_REASON_UNKNOWN_SERVICE, ""},
		{"machine serving it twice", Target{Name: "twice/pg"}, "", relayv1.ErrorReason_ERROR_REASON_INVALID_ARGUMENT, ""},
		{"another account's machine by id: not listed, held for its default", Target{Name: string(testMachine("bobs")) + "/pg"}, "bobs/pg", 0, "pg"},
		{"group", Target{Name: "db/pg", E2EE: true}, "g1/pgsrv", 0, "pg"},
		{"group, plain", Target{Name: "db/pg"}, "", relayv1.ErrorReason_ERROR_REASON_INVALID_ARGUMENT, ""},
		{"group, every instance excluded", Target{Name: "db/pg", E2EE: true, Exclude: []string{testRef("g1", "pgsrv")}}, "", relayv1.ErrorReason_ERROR_REASON_AGENT_OFFLINE, ""},
		{"machine and group", Target{Name: "ops/pg", E2EE: true}, "", relayv1.ErrorReason_ERROR_REASON_INVALID_ARGUMENT, ""},
		{"neither", Target{Name: "nowhere/pg", E2EE: true}, "", relayv1.ErrorReason_ERROR_REASON_AGENT_NOT_FOUND, ""},
		{"a group of another account", Target{Name: "bobdb/pg", E2EE: true}, "", relayv1.ErrorReason_ERROR_REASON_AGENT_NOT_FOUND, ""},
		{"name and agent", Target{Name: "web/pg", Agent: "web.pp1"}, "", relayv1.ErrorReason_ERROR_REASON_INVALID_ARGUMENT, ""},
		{"another service in the target", Target{Name: "web/pg", Service: "vault"}, "", relayv1.ErrorReason_ERROR_REASON_INVALID_ARGUMENT, ""},
		{"no service", Target{Name: "web"}, "", relayv1.ErrorReason_ERROR_REASON_INVALID_ARGUMENT, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			policy := &servicePolicy{deny: map[identity.MachineID]bool{}, names: map[string]identity.MachineID{}}
			d := newServiceDispatcher(t, policy)
			for _, n := range []string{"web", "cold", "twice", "ops"} {
				policy.names[n] = testMachine(n)
			}
			publishAgent(t, d, "web", "pp1", serviceOwner, "pg=tcp+e2ee,dns=udp")
			publishAgent(t, d, "web", "idle", serviceOwner, "") // no table: not serving
			publishAgent(t, d, "twice", "a", serviceOwner, "pg=tcp")
			publishAgent(t, d, "twice", "b", serviceOwner, "pg=tcp")
			publishAgent(t, d, "bobs", "pp1", other, "pg=tcp") // Reach denies it below
			policy.deny[testMachine("bobs")] = true
			publishAgent(t, d, "g1", "pgsrv", serviceOwner, pgAtDB)
			publishAgent(t, d, "o1", "pgsrv", serviceOwner, "pg=tcp+e2ee;group=ops")
			publishAgent(t, d, "b1", "pgsrv", other, "pg=tcp+e2ee;group=bobdb")
			caller := machinePrincipal("caller", serviceOwner)
			got, target, refusal := d.ResolveName(t.Context(), caller, d.DialReaches(caller), tc.open)
			if tc.want == "" {
				if refusal == nil || refusal.Reason != tc.reason || refusal.AgentID != tc.open.Name {
					t.Fatalf("got %q %q, %v; want %v naming %s", got, target, refusal, tc.reason, tc.open.Name)
				}
				return
			}
			seed, agent, _ := strings.Cut(tc.want, "/")
			if refusal != nil || got != testRef(seed, agent) || target != tc.target {
				t.Fatalf("got %q %q, %v; want %s %s", got, target, refusal, testRef(seed, agent), tc.target)
			}
		})
	}
}

// TestResolveTargetByName: an open by name goes on as its agent's
// (ConnectTarget, the E2EE answer): another account's machine named by
// id is the missing agent's answer, as its ref's is.
func TestResolveTargetByName(t *testing.T) {
	policy := &servicePolicy{deny: map[identity.MachineID]bool{testMachine("bobs"): true}, names: map[string]identity.MachineID{"web": testMachine("web")}}
	d := newServiceDispatcher(t, policy)
	d.TCPDispatcher = NewTCPDispatcher(slog.New(slog.DiscardHandler), nil, nil)
	ref := publishAgent(t, d, "web", "pp1", serviceOwner, "pg=tcp+e2ee")
	caller := machinePrincipal("caller", serviceOwner)
	got, addr, err := d.ResolveTarget(t.Context(), caller, d.DialReaches(caller), Target{Name: "web/pg", E2EE: true}, TargetRules{})
	if err != nil || got != ref || addr != "pg" {
		t.Fatalf("web/pg: %q %q %v; want %s's pg", got, addr, err, ref)
	}
	var r *Refusal
	if _, _, err := d.ResolveTarget(t.Context(), caller, d.DialReaches(caller), Target{Name: string(testMachine("bobs")) + "/pg", E2EE: true}, TargetRules{}); !errors.As(err, &r) || r.Reason != relayv1.ErrorReason_ERROR_REASON_AGENT_NOT_FOUND {
		t.Fatalf("another account's machine: %v, want AGENT_NOT_FOUND", err)
	}
	if _, _, err := d.ResolveTarget(t.Context(), caller, d.DialReaches(caller), Target{Name: "web/pg"}, TargetRules{}); !errors.As(err, &r) || r.Reason != relayv1.ErrorReason_ERROR_REASON_E2EE_REQUIRED {
		t.Fatalf("a plain open of an e2ee service: %v, want E2EE_REQUIRED", err)
	}
}

// TestResolveNameAfresh: each resolution of a name reads the relay's
// directory anew, so a held open of a machine none of whose agents is
// online (the agent named like the service) finds the machine's agent of
// another name once it is back: Core.reachHeld asks Reach again at each
// registration and recheck. nfltr lane NIGHTLYRED: a dial during agent
// web's reconnect was held for <web's id>-blob for its whole open timeout.
func TestResolveNameAfresh(t *testing.T) {
	policy := &servicePolicy{deny: map[identity.MachineID]bool{}, names: map[string]identity.MachineID{"web": testMachine("web")}}
	d := newServiceDispatcher(t, policy)
	caller := machinePrincipal("caller", serviceOwner)
	if got, _, r := d.ResolveName(t.Context(), caller, d.DialReaches(caller), Target{Name: "web/blob"}); r != nil || got != testRef("web", "blob") {
		t.Fatalf("web offline: %q, %v; want %s held", got, r, testRef("web", "blob"))
	}
	ref := publishAgent(t, d, "web", "web", serviceOwner, "blob=tcp")
	if got, _, r := d.ResolveName(t.Context(), caller, d.DialReaches(caller), Target{Name: "web/blob"}); r != nil || got != ref {
		t.Fatalf("web back: %q, %v; want %s", got, r, ref)
	}
}

// TestOldRelayRefusesAnOpenByName: what a relay before pb.TCPData.Name
// sees of an open by name, an open naming no agent, it refuses
// INVALID_ARGUMENT "invalid agent ID": the answer the client names as a
// relay too old (relay client/nfnet nameUnresolved).
func TestOldRelayRefusesAnOpenByName(t *testing.T) {
	d := newServiceDispatcher(t, AccountIsOneGroup{})
	d.TCPDispatcher = NewTCPDispatcher(slog.New(slog.DiscardHandler), nil, nil)
	caller := machinePrincipal("caller", serviceOwner)
	var r *Refusal
	_, _, err := d.ResolveTarget(t.Context(), caller, d.DialReaches(caller), Target{Service: "pg", E2EE: true}, TargetRules{})
	if !errors.As(err, &r) || r.Reason != relayv1.ErrorReason_ERROR_REASON_INVALID_ARGUMENT || !strings.HasPrefix(r.Msg, "invalid agent ID") {
		t.Fatalf("an open naming no agent: %v, want INVALID_ARGUMENT invalid agent ID", err)
	}
}
