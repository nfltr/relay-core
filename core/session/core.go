// Copyright 2026 nfltr
// SPDX-License-Identifier: Apache-2.0

package session

import (
	"crypto/tls"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nfltr/relay-core/broker"
	"github.com/nfltr/relay-core/core/directory"
	"github.com/nfltr/relay-core/core/nf1anon"
	"github.com/spf13/viper"
)

// Core is one replica's session core: its agents' sessions (Dispatcher,
// TCPDispatcher), the replica directory and the replica link, presence and
// the drain. Frontends open sessions through it (Open); the composition
// (package compose) sets its fields and runs it. Its fields are set
// before it serves and not changed after; its methods are safe from any
// goroutine.
type Core struct {
	PodID string

	// PublishedDispatcher is Dispatcher for other goroutines: Run sets it
	// once the dispatcher is wired; Dispatcher never changes after.
	PublishedDispatcher atomic.Pointer[Dispatcher]
	Dispatcher          *Dispatcher
	// TCPDispatcher handles TCP sessions (agents' tcp services, ssh, the
	// connect sidecar); nil when tcp.enabled=false (the default).
	TCPDispatcher *TCPDispatcher

	// Directory is the replica directory (one replica: in process; several:
	// Redis); the inventories are its agent records.
	Directory             directory.Cache
	DispatcherIPInventory directory.IPInventory
	StreamerIPInventory   directory.IPInventory

	// PeerLinks is the replica link (core/replicas); nil when not configured.
	PeerLinks ReplicaLink
	// DrainBy is the drain's deadline, fixed by its first call (at the
	// drain's start) as that start plus the shutdown window; set by Run.
	DrainBy func() time.Time
	// HoldMissesUntil and MissHold: a held open (Target.Hold) of an offline
	// agent that starts before HoldMissesUntil waits up to MissHold for the
	// agent, not the usual 500 ms. A process that took the listening socket
	// while the one before it still holds the agents sets them (the relay server
	// spec/Handover.tla, the new process's miss hold: H > G + B). Zero: off.
	// Open's own routing bound (5 s) bounds it too.
	HoldMissesUntil time.Time
	MissHold        time.Duration
	// routeBudget bounds Open's routing; 0: the const routeBudget (open.go).
	routeBudget time.Duration

	Broker               broker.MessageBroker
	PodIDTopicSubscriber broker.Consumer
	PodIDTopicProducer   broker.Producer

	// PresenceBus shares presence with peer replicas (presence.go).
	PresenceBus PresenceBus

	nf1anonOnce sync.Once
	nf1anon     *nf1anon.Registry

	// AgentLinkUDP and AgentLinkTLS take agents' agent-link connections
	// over QUIC; nil: TCP only.
	AgentLinkUDP net.PacketConn
	AgentLinkTLS *tls.Config

	// Reach and DialPolicy are the composition's access rule and dial
	// policy for Open.
	Reach      Reach
	DialPolicy DialPolicy

	// acrossHeld is the open sessions into other accounts (across.go).
	acrossHeld acrossHeld
}

// NF1Anon is the replica's registry of nf1 addresses served with no
// account (nf1.anon.*, nf1.hosts; read at first use): the gRPC
// interceptor registers them, the connect frontend budgets their
// sessions' relayed legs (core/nf1anon).
func (c *Core) NF1Anon() *nf1anon.Registry {
	c.nf1anonOnce.Do(func() { c.nf1anon = nf1anon.New(nf1anon.FromSettings(), viper.GetStringSlice("nf1.hosts")) })
	return c.nf1anon
}
