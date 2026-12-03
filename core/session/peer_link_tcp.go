// Copyright 2026 nfltr
// SPDX-License-Identifier: Apache-2.0

package session

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/nfltr/link/peerlink"
	"github.com/nfltr/relay-core/core/sharecode"
	relayv1 "github.com/nfltr/relay/proto/nfltr/relay/v1"
	"github.com/nfltr/relay/proto/wire/dataplane"
)

// PodDialer opens a RelayTunnel stream (HTTP-agent and agent-to-agent
// calls, fleet invokes) to the replica holding an agent. A multi-replica
// relay's dials the replica link (the relay server core/replicas); nil on a
// single relay.
type PodDialer interface {
	DialRelay(ctx context.Context, agentID string, logger *slog.Logger) (*PodRelayStream, error)
}

// PodRelayStream is a RelayTunnel stream to the replica at targetPodIP;
// cleanup ends it.
type PodRelayStream struct {
	stream      Streamer
	targetPodIP string
	cleanup     func()
}

// NewPodRelayStream is a RelayTunnel stream to the replica at targetPodIP;
// cleanup ends it.
func NewPodRelayStream(stream Streamer, targetPodIP string, cleanup func()) *PodRelayStream {
	return &PodRelayStream{stream: stream, targetPodIP: targetPodIP, cleanup: cleanup}
}

// recheck is the serving replica's Reach for a session a principal opened
// (TCPEndpoint.Caller): refused as the agent not being found, as the
// opening replica answers (ConnectTarget). Guard: TestReachEveryPath.
func (d *TCPDispatcher) recheck(ep TCPEndpoint) error {
	if ep.Caller.Owner == "" && ep.Caller.Subject == "" {
		return nil
	}
	if d.reach == nil {
		return dataplane.Refusal(relayv1.ErrorReason_ERROR_REASON_AGENT_NOT_FOUND, "agent not found")
	}
	reach, refused := func() (bool, error) { return d.reach(ep.Caller, ep.AgentID, Dial) }, "agent not found"
	if ep.Org != "" && d.reachAcross != nil {
		// A dial that names an organisation: this replica's own status
		// copy decides (Reach.tla XAdmit at r), and it refuses as the
		// opening replica does (OneRefusal).
		reach, refused = func() (bool, error) { return d.reachAcross(ep.Caller, ep.AgentID, ep.Org) }, AcrossRefusedMsg
	}
	switch ok, err := reach(); {
	case err != nil:
		return dataplane.Refusal(relayv1.ErrorReason_ERROR_REASON_DIRECTORY_UNAVAILABLE, "the relay's directory is unavailable")
	case !ok:
		return dataplane.Refusal(relayv1.ErrorReason_ERROR_REASON_AGENT_NOT_FOUND, refused)
	}
	return nil
}

// ServeLinkTCP serves a session a peer forwarded on the link as a hop of
// its chain (session_chain.go): on to the agent here, as if its opener had
// connected here, answered with the agent's word. A session this replica
// cannot serve is refused: AGENT_OFFLINE when the agent is not here (it
// moved), AGENT_NOT_FOUND for a caller this replica's Reach refuses,
// SHARE_POLICY_UNENFORCED for a share its stream does not enforce.
func (d *TCPDispatcher) ServeLinkTCP(s PeerSession, ep TCPEndpoint) {
	Forward(d.logger, chainReplica, s, ep.Answer, func(ctx context.Context) (peerlink.Session, func(), error) {
		if r := d.recheck(ep); r != nil {
			return nil, nil, r // before the agent's presence: no oracle for it
		}
		as := d.agentStream(ep.AgentID)
		if as == nil {
			return nil, nil, dataplane.Refusal(relayv1.ErrorReason_ERROR_REASON_AGENT_OFFLINE, fmt.Sprintf("agent %s is not connected", ep.AgentID))
		}
		if ep.Share != "" && !as.enforcesShare(ep.Share) {
			d.logger.Warn("tcp tunnel: share connection refused: its stream does not enforce the share's policy",
				"agent_id", ep.AgentID, "share", sharecode.ID(ep.Share))
			shareUnenforced()
			return nil, nil, dataplane.Refusal(relayv1.ErrorReason_ERROR_REASON_SHARE_POLICY_UNENFORCED, errShareUnenforced.Error())
		}
		out, release, err := d.onwardLocal(ctx, ep, as)
		if err != nil {
			reason := relayv1.ErrorReason_ERROR_REASON_AGENT_OFFLINE
			switch {
			case errors.Is(err, ErrAgentAnswers):
				reason = relayv1.ErrorReason_ERROR_REASON_FEATURE_UNSUPPORTED
			case errors.Is(err, errShareUnenforced):
				reason = relayv1.ErrorReason_ERROR_REASON_SHARE_POLICY_UNENFORCED
			}
			return nil, nil, ErrFor(err, reason, "%v", err)
		}
		return out, release, nil
	})
}
