// Copyright 2026 nfltr
// SPDX-License-Identifier: Apache-2.0

package session

import (
	"context"
	"net"
	"sync"
	"time"

	"github.com/nfltr/link"
	"github.com/nfltr/link/peerlink"
)

// A relayed re-attach (spec/Takeover.tla Reattach, ReattachReachesHolder;
// lane DRAINROUTE): a client whose direct path to an agent died re-attaches
// its session through the relay, on the agent's reserved service, with a
// path OPEN (link pathswitch WIRE.md). Only the agent process that holds
// the session takes it; any other answers ABORT, which ends the session.
// While a rolling update's new process took the agent over (--replace),
// the old one still drains the sessions it holds, and the relay keeps its
// connection: a re-attach goes to the newest connection first and, on its
// ABORT, to each older one of the agent here, the client's bytes replayed;
// the last answer reaches the client. The OPEN is idempotent until it is
// answered (prior art: a proxy retrying a request its upstream refused
// unprocessed, RFC 9110 section 9.2.2; nginx proxy_next_upstream).
const (
	// reattachService is the reserved service of direct paths (relay
	// client agent.DirectServiceName).
	reattachService = "nfltr-direct"
	// pathOpen and pathAbort are pathswitch's OPEN and ABORT frame types.
	pathOpen  = 'O'
	pathAbort = 'X'
	// reattachBuffer bounds the client's bytes kept for a replay: an
	// OPEN (at most 256 bytes of token) and what follows it at once.
	reattachBuffer = 64 << 10
	// reattachOpenWait bounds each further open.
	reattachOpenWait = 10 * time.Second
)

// olderPrimaries is agentID's primary streams here other than newest,
// newest first: the connections a takeover replaced that still carry
// sessions.
func (d *TCPDispatcher) olderPrimaries(agentID string, newest *tcpAgentStream) []*tcpAgentStream {
	d.Mu.RLock()
	defer d.Mu.RUnlock()
	all := d.All[agentID]
	var older []*tcpAgentStream
	for i := len(all) - 1; i >= 0; i-- {
		if s := all[i]; s.primary == nil && s != newest {
			older = append(older, s)
		}
	}
	return older
}

// reattaching is s, opened on as, as a session that a re-attach refused
// there passes on to the agent's older connections (olderPrimaries); s
// itself for any other session, or when there is none.
func (d *TCPDispatcher) reattaching(ctx context.Context, ep TCPEndpoint, as *tcpAgentStream, s peerlink.Session, release func()) (peerlink.Session, func()) {
	if ep.TargetAddr != reattachService {
		return s, release
	}
	older := d.olderPrimaries(ep.AgentID, primaryOf(as))
	if len(older) == 0 {
		return s, release
	}
	r := &reattachLeg{cur: s, release: release}
	r.next = func() (peerlink.Session, func()) {
		for len(older) > 0 {
			p := older[0]
			older = older[1:]
			octx, cancel := context.WithTimeout(context.WithoutCancel(ctx), reattachOpenWait)
			s, rel, err := d.onwardStream(octx, ep, p)
			cancel()
			if err == nil {
				d.logger.Info("re-attach refused by the agent's newest connection: offered to an older one", "agent_id", ep.AgentID)
				return s, rel
			}
		}
		return nil, nil
	}
	return r, r.end
}

// reattachLeg is a re-attach's onward leg: until the agent answers it
// with a byte other than ABORT it keeps the client's bytes, and on an
// ABORT (or the leg's end before any byte) it opens the next connection
// (next) and replays them there. A client's first byte other than a path
// OPEN (a control exchange's TLS) decides at once.
type reattachLeg struct {
	mu      sync.Mutex
	cur     peerlink.Session
	release func()
	next    func() (peerlink.Session, func()) // nil: none left
	sent    []byte
	decided bool
}

func (r *reattachLeg) Write(p []byte) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.decided {
		if len(r.sent) == 0 && len(p) > 0 && p[0] != pathOpen || len(r.sent)+len(p) > reattachBuffer {
			r.decided, r.sent = true, nil
		} else {
			r.sent = append(r.sent, p...)
			_, _ = r.cur.Write(p) // a refusing leg's error: the bytes go to the next
			return len(p), nil
		}
	}
	return r.cur.Write(p)
}

func (r *reattachLeg) Read(p []byte) (int, error) {
	for {
		r.mu.Lock()
		cur, decided := r.cur, r.decided
		r.mu.Unlock()
		n, err := cur.Read(p)
		if decided || n == 0 && err == nil {
			return n, err
		}
		r.mu.Lock()
		if n > 0 && p[0] != pathAbort || len(r.sent) == 0 {
			r.decided, r.sent = true, nil
			r.mu.Unlock()
			return n, err
		}
		s, rel := r.next()
		if s == nil {
			r.decided, r.sent = true, nil // the last refusal reaches the client
			r.mu.Unlock()
			return n, err
		}
		_ = cur.Reset()
		if r.release != nil {
			r.release()
		}
		r.cur, r.release = s, rel
		_, _ = s.Write(r.sent) // its error is its Read's
		r.mu.Unlock()
	}
}

// end is the leg's release: its current connection's.
func (r *reattachLeg) end() {
	r.mu.Lock()
	rel := r.release
	r.release = nil
	r.mu.Unlock()
	if rel != nil {
		rel()
	}
}

func (r *reattachLeg) leg() peerlink.Session {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.cur
}

func (r *reattachLeg) Close() error                       { return r.leg().Close() }
func (r *reattachLeg) CloseWrite() error                  { return r.leg().CloseWrite() }
func (r *reattachLeg) Reset() error                       { return r.leg().Reset() }
func (r *reattachLeg) LocalAddr() net.Addr                { return r.leg().LocalAddr() }
func (r *reattachLeg) RemoteAddr() net.Addr               { return r.leg().RemoteAddr() }
func (r *reattachLeg) SetDeadline(t time.Time) error      { return r.leg().SetDeadline(t) }
func (r *reattachLeg) SetReadDeadline(t time.Time) error  { return r.leg().SetReadDeadline(t) }
func (r *reattachLeg) SetWriteDeadline(t time.Time) error { return r.leg().SetWriteDeadline(t) }

// The open's answer is the first leg's (peerlink.ChainSession): a later
// leg is opened after it, unseen by the client.
func (r *reattachLeg) chain() (peerlink.ChainSession, bool) {
	cs, ok := r.leg().(peerlink.ChainSession)
	return cs, ok
}

func (r *reattachLeg) Answers() bool {
	cs, ok := r.chain()
	return ok && cs.Answers()
}

func (r *reattachLeg) Answered(ctx context.Context) error {
	if cs, ok := r.chain(); ok {
		return cs.Answered(ctx)
	}
	return nil
}

func (r *reattachLeg) PathLen() uint8 {
	if cs, ok := r.chain(); ok {
		return cs.PathLen()
	}
	return 0
}

func (r *reattachLeg) Chain() link.Chain {
	if cs, ok := r.chain(); ok {
		return cs.Chain()
	}
	return link.Chain{}
}

func (r *reattachLeg) Accept() error {
	if cs, ok := r.chain(); ok {
		return cs.Accept()
	}
	return nil
}

func (r *reattachLeg) AcceptPath(n uint8) error {
	if cs, ok := r.chain(); ok {
		return cs.AcceptPath(n)
	}
	return nil
}

func (r *reattachLeg) Refuse(code uint32, msg string) error {
	if cs, ok := r.chain(); ok {
		return cs.Refuse(code, msg)
	}
	return r.Reset()
}

func (r *reattachLeg) AbortWith(a *link.Abort) error {
	if cs, ok := r.chain(); ok {
		return cs.AbortWith(a)
	}
	return r.Reset()
}
