// Copyright 2026 nfltr
// SPDX-License-Identifier: Apache-2.0

package session

import (
	"context"
	"io"
	"log/slog"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/metadata"

	"github.com/nfltr/relay-core/core/directory"
	"github.com/nfltr/relay-core/core/session/sessiontest/fake"
	"github.com/nfltr/relay/proto/wire/dataplane"
)

// closeCount is a link connection that counts its closes.
type closeCount struct{ n atomic.Int32 }

func (c *closeCount) Close() error { c.n.Add(1); return nil }

// TestResumeRetiresTheConnectionsTheAgentClosed: the agent's host lost
// its address; the agent closed its TCP connections to the relay
// (relay client watchNet), but no close reached the relay, which still
// holds the agent link's old TCP connection and the sessions on it. The
// agent's next primary resumes the link and says how long ago it closed
// them (agentLinkGoneHeader): the relay closes the token's TCP
// connections bound before then at once, so a session on one ends now
// instead of at the link's liveness bound (15 s, which would then end the
// new primary too). The TCP connection the link redialled from the new
// address since, and a QUIC one (it migrates), go on (spec/Handoff.tla
// DeadRetired, ResumeKeepsLive; mutants keep-dead, drop-all).
func TestResumeRetiresTheConnectionsTheAgentClosed(t *testing.T) {
	d := NewTCPDispatcher(slog.New(slog.DiscardHandler), nil, nil)
	d.Link = &agentLink{d: d, Conns: map[string]map[io.Closer]linkConn{}, sessions: map[string]int{},
		grace: map[string]*linkGrace{}, graceFor: agentLinkResumeGrace}
	old := &fake.EndableStream{End: make(chan struct{})}
	oldDone, nextDone := make(chan struct{}), make(chan struct{})
	go func() { _ = d.RegisterStream("a", old, directory.Session{}, nil); close(oldDone) }()
	defer func() { close(old.End); <-oldDone }()
	waitStreamsOf(t, d, "a", 1)
	first := d.agentStream("a")
	token := first.token

	dead, quic, fresh := &closeCount{}, &closeCount{}, &closeCount{}
	for _, c := range []struct {
		c         io.Closer
		transport string
	}{{dead, dataplane.AgentLinkTCP}, {quic, dataplane.AgentLinkQUIC}} {
		if _, err := d.Link.bind(token, c.c, c.transport); err != nil {
			t.Fatal(err)
		}
	}
	time.Sleep(150 * time.Millisecond)
	closedAt := time.Now() // the agent closed its TCP connections
	time.Sleep(150 * time.Millisecond)
	if _, err := d.Link.bind(token, fresh, dataplane.AgentLinkTCP); err != nil { // the link's redial
		t.Fatal(err)
	}

	md := metadata.Pairs(agentLinkResumeHeader, token, agentLinkGoneHeader, strconv.FormatInt(time.Since(closedAt).Milliseconds(), 10))
	next := &fake.EndableStream{End: make(chan struct{}), Ctx: metadata.NewIncomingContext(context.Background(), md)}
	go func() { _ = d.RegisterStream("a", next, directory.Session{}, nil); close(nextDone) }()
	defer func() { close(next.End); <-nextDone }()
	waitUntil(t, func() bool { p := d.agentStream("a"); return p != nil && p != first }, func() string { return "the next primary did not register" })
	if p := d.agentStream("a"); p.token != token {
		t.Fatalf("the next primary's token %q, want the resumed %q", p.token, token)
	}
	if dead.n.Load() != 1 {
		t.Fatal("the TCP connection the agent closed before its next primary is still open at the relay")
	}
	if fresh.n.Load() != 0 || quic.n.Load() != 0 {
		t.Fatalf("closed a live connection: the redialled TCP one %d times, QUIC %d", fresh.n.Load(), quic.n.Load())
	}
	if n := tokenConns(d, token); n != 2 {
		t.Fatalf("the token has %d connections, want the redialled TCP one and QUIC", n)
	}
}
