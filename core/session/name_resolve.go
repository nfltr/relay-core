// Copyright 2026 nfltr
// SPDX-License-Identifier: Apache-2.0

package session

// An open by name, "<where>/<service>" as the user typed it
// (pb.TCPData.name; nfltr docs/decisions/cat-parity-2026-11-30.md "Lane
// CATOPEN4: open by name"): the relay resolves <where> at the open, as the
// client's lookup did before from the relay's listing: a machine of the
// caller's account (by id or name), else an organisation group whose
// agents publish the service. Its choice only routes: the client checks
// the serving machine by the TLS form it negotiates (relay
// spec/proverif/e2ee_tcp.pv OClient, BIND:org.open).

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/nfltr/relay-core/core/directory"
	"github.com/nfltr/relay-core/core/identity"
	relayv1 "github.com/nfltr/relay/proto/nfltr/relay/v1"
	"github.com/nfltr/relay/proto/wire/agentservices"
)

// ResolveName is the agent an open by name t.Name opens, and its session
// target (t.Service: the service, or its udp kind's DatagramTarget). A
// machine's: its one agent online serving the service; none of its agents
// online, the agent named like the service (AGENT_OFFLINE then holds the
// open, and each recheck resolves afresh); online and none serving it,
// UNKNOWN_SERVICE; two serving it, INVALID_ARGUMENT. A group's (end-to-end
// sessions only): ResolveService's pick, minus t.Exclude. Both a machine
// and a group: INVALID_ARGUMENT; neither: AGENT_NOT_FOUND (never held).
func (d *Dispatcher) ResolveName(ctx context.Context, caller identity.Principal, reaches func(string) (bool, error), t Target) (agentID, target string, refusal *Refusal) {
	refuse := func(reason relayv1.ErrorReason, msg string) (string, string, *Refusal) {
		return "", "", &Refusal{Reason: reason, Msg: msg, AgentID: t.Name}
	}
	where, svc, ok := strings.Cut(t.Name, "/")
	switch {
	case !ok || where == "" || !agentservices.ValidName(svc) || !identity.ValidService(svc):
		return refuse(relayv1.ErrorReason_ERROR_REASON_INVALID_ARGUMENT, fmt.Sprintf("invalid name %q: want <where>/<service>", t.Name))
	case t.Agent != "":
		return refuse(relayv1.ErrorReason_ERROR_REASON_INVALID_ARGUMENT, "an open names an agent or a name, not both")
	}
	target = t.Service
	switch target {
	case "":
		target = svc
	case svc, agentservices.DatagramTarget(svc):
	default:
		return refuse(relayv1.ErrorReason_ERROR_REASON_INVALID_ARGUMENT, fmt.Sprintf("%s names service %s: its target must be empty or %s", t.Name, svc, svc))
	}
	machine, refusal := d.nameMachine(caller, where)
	if refusal != nil {
		refusal.AgentID = t.Name
		return "", "", refusal
	}
	group := false
	if idx, ok := d.IPInventory.(directory.ServiceIndex); ok && caller.Owner != "" && agentservices.ValidLabel(where) {
		agents, err := idx.ServiceAgents(ctx, caller.Owner, where, target)
		if err != nil {
			return refuse(relayv1.ErrorReason_ERROR_REASON_DIRECTORY_UNAVAILABLE, "the relay's directory is unavailable")
		}
		group = len(agents) > 0
	}
	switch {
	case machine != "" && group:
		return refuse(relayv1.ErrorReason_ERROR_REASON_INVALID_ARGUMENT, fmt.Sprintf("%s names both a machine and a group: rename the machine (machine and group names must differ)", where))
	case machine != "":
		agentID, refusal = d.machineService(ctx, reaches, machine, where, target, t.Exclude)
	case group && !t.E2EE:
		return refuse(relayv1.ErrorReason_ERROR_REASON_INVALID_ARGUMENT, fmt.Sprintf("%s is a group: a group's service (%s) needs this machine in an organisation: nfltr org join", where, t.Name))
	case group:
		agentID, refusal = d.ResolveService(ctx, caller, reaches, AgentAddress{Service: target, Group: where}, t.Exclude)
	default:
		return refuse(relayv1.ErrorReason_ERROR_REASON_AGENT_NOT_FOUND, fmt.Sprintf("%s: no machine of your account and no group of your organisation is named %s (nfltr services lists the names)", t.Name, where))
	}
	if refusal != nil {
		refusal.AgentID = t.Name
		return "", "", refusal
	}
	return agentID, target, nil
}

// nameMachine is the machine where names for caller: where itself when it
// is a machine id (an identity provider's machine has no name), else the
// machine of caller's account of that name (the Policy's NameResolver);
// "" none.
func (d *Dispatcher) nameMachine(caller identity.Principal, where string) (identity.MachineID, *Refusal) {
	if m, err := identity.ParseMachineID(where); err == nil {
		return m, nil
	}
	r, ok := d.Policy.(NameResolver)
	if !ok || caller.Owner == "" || !identity.ValidMachineName(where) {
		return "", nil
	}
	m, err := r.ResolveMachine(caller, where)
	if err != nil {
		return "", &Refusal{Reason: relayv1.ErrorReason_ERROR_REASON_DIRECTORY_UNAVAILABLE, Msg: "the relay's directory is unavailable"}
	}
	return m, nil
}

// machineService is the agent of machine (named where) an open of target
// opens: among its agents online with a service table that reaches allows,
// the one serving target. exclude (agent refs) names agents this open
// already failed on (the relay's own re-pick, openService): none left is
// AGENT_OFFLINE.
func (d *Dispatcher) machineService(ctx context.Context, reaches func(string) (bool, error), machine identity.MachineID, where, target string, exclude []string) (string, *Refusal) {
	agents, err := d.machineAgents(ctx, machine)
	if err != nil {
		return "", &Refusal{Reason: relayv1.ErrorReason_ERROR_REASON_DIRECTORY_UNAVAILABLE, Msg: "the relay's directory is unavailable"}
	}
	var serving []string
	online := false
	for _, agentID := range agents {
		decls, _ := d.AgentServices(agentID)
		if len(decls) == 0 { // none declared: draining or leaving, not serving
			continue
		}
		switch ok, err := reaches(agentID); {
		case err != nil:
			return "", &Refusal{Reason: relayv1.ErrorReason_ERROR_REASON_DIRECTORY_UNAVAILABLE, Msg: "the relay's directory is unavailable"}
		case !ok:
			continue
		}
		online = true
		if agentservices.Lookup(decls, target).Sessions() {
			serving = append(serving, agentID)
		}
	}
	name, _ := agentservices.SplitTarget(target)
	switch {
	case len(serving) == 0 && online:
		// One agent per machine serves all its services.
		return "", &Refusal{Reason: relayv1.ErrorReason_ERROR_REASON_UNKNOWN_SERVICE, Msg: fmt.Sprintf("machine %s is online and serves no %s (nfltr services lists its services)", where, name)}
	case len(serving) == 0:
		return identity.AgentRef{Machine: machine, Service: name}.String(), nil // held for it: nfltr up's default name
	case len(serving) > 1:
		return "", &Refusal{Reason: relayv1.ErrorReason_ERROR_REASON_INVALID_ARGUMENT, Msg: fmt.Sprintf("machine %s serves %s from %d processes (%s): run its services in one nfltr up", where, name, len(serving), strings.Join(serving, ", "))}
	case slices.Contains(exclude, serving[0]):
		return "", &Refusal{Reason: relayv1.ErrorReason_ERROR_REASON_AGENT_OFFLINE, Msg: fmt.Sprintf("machine %s's %s did not take the session", where, name)}
	}
	return serving[0], nil
}

// machineAgents are the agents of machine connected here (HTTP streams)
// or recorded in the shared inventory (any replica's), by ref, sorted.
// ponytail: the inventory's whole listing per open by machine name, the
// listing the client's lookup asked for before; a per-machine index if it
// shows in the relay's profile.
func (d *Dispatcher) machineAgents(ctx context.Context, machine identity.MachineID) ([]string, error) {
	prefix := string(machine) + "-"
	var out []string
	if d.Agents != nil {
		d.Agents.Range(func(id string, _ *HTTPStream) bool {
			if strings.HasPrefix(id, prefix) {
				out = append(out, id)
			}
			return true
		})
	}
	if d.IPInventory != nil {
		ids, err := d.IPInventory.ListAgentIDs(ctx)
		if err != nil {
			return nil, err
		}
		for _, id := range ids {
			if strings.HasPrefix(id, prefix) {
				out = append(out, id)
			}
		}
	}
	slices.Sort(out)
	return slices.Compact(out), nil
}
