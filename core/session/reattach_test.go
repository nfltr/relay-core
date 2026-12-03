// Copyright 2026 nfltr
// SPDX-License-Identifier: Apache-2.0

package session

import (
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/nfltr/relay-core/core/directory"
	"github.com/nfltr/relay-core/core/session/sessiontest/fake"
	"github.com/nfltr/relay/proto/pb"
)

// pathAgent is an agent's ConnectTCP stream that answers each session's
// first bytes with reply: pathAbort (and the session's end) as an agent
// that does not hold the re-attached session, any other byte as the one
// that does.
type pathAgent struct {
	fake.EndableStream
	reply byte
	out   chan *pb.TCPData
	mu    sync.Mutex
	seen  map[string]bool
}

func newPathAgent(reply byte) *pathAgent {
	return &pathAgent{EndableStream: fake.EndableStream{End: make(chan struct{})}, reply: reply, out: make(chan *pb.TCPData, 16), seen: map[string]bool{}}
}

func (a *pathAgent) Send(f *pb.TCPData) error {
	if f.GetOpen() || f.GetClose() || len(f.GetData()) == 0 {
		return nil
	}
	a.mu.Lock()
	first := !a.seen[f.GetSessionId()]
	a.seen[f.GetSessionId()] = true
	a.mu.Unlock()
	if first {
		a.out <- &pb.TCPData{SessionId: f.GetSessionId(), Data: []byte{a.reply}}
		if a.reply == pathAbort {
			a.out <- &pb.TCPData{SessionId: f.GetSessionId(), Close: true}
		}
	}
	return nil
}

func (a *pathAgent) Recv() (*pb.TCPData, error) {
	select {
	case f := <-a.out:
		return f, nil
	case <-a.End:
		return nil, io.EOF
	}
}

// TestReattachReachesTheReplacedHolder (spec/Takeover.tla
// ReattachReachesHolder, mutant newest-only; lane DRAINROUTE, nfltr's
// TestOrgTakeoverKeepsOpenStream under a lost direct path): a rolling
// update's new process took the agent over while the old one, draining,
// still holds a session on a direct path. That path dies; the client's
// re-attach (a path OPEN on the reserved service) reaches the old
// connection although the newest answers it ABORT. A control exchange
// (a TLS record first) and any other service stay on the newest.
func TestReattachReachesTheReplacedHolder(t *testing.T) {
	d := NewTCPDispatcher(slog.New(slog.DiscardHandler), nil, nil)
	old, newest := newPathAgent('R'), newPathAgent(pathAbort)
	for i, a := range []*pathAgent{old, newest} {
		go func() { _ = d.RegisterStream("a", a, directory.Session{}, nil) }()
		waitStreamsOf(t, d, "a", i+1)
	}
	t.Cleanup(func() { close(old.End); close(newest.End) })

	first := func(service string, b byte) byte {
		t.Helper()
		s, release, err := d.onward(t.Context(), TCPEndpoint{AgentID: "a", TargetAddr: service})
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			_ = s.Close()
			if release != nil {
				release()
			}
		}()
		_ = s.SetDeadline(time.Now().Add(5 * time.Second))
		if _, err := s.Write([]byte{b, 1, 2, 3}); err != nil {
			t.Fatal(err)
		}
		got := make([]byte, 1)
		if _, err := io.ReadFull(s, got); err != nil {
			t.Fatalf("%s %q: %v", service, b, err)
		}
		return got[0]
	}
	if got := first(reattachService, pathOpen); got != 'R' {
		t.Fatalf("a re-attach of the replaced connection's session was answered %q, want its holder's %q", got, 'R')
	}
	if got := first(reattachService, 0x16); got != pathAbort {
		t.Fatalf("a control exchange was answered %q, want the newest connection's %q", got, pathAbort)
	}
	if got := first("svc", pathOpen); got != pathAbort {
		t.Fatalf("another service's session was answered %q, want the newest connection's %q", got, pathAbort)
	}
}
