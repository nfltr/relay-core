// Copyright 2026 nfltr
// SPDX-License-Identifier: Apache-2.0

package agentcliguard

import (
	"net"
	"os"
	"runtime"
	"testing"
	"time"
)

// TestTrapCountsOnlyItsOwnAddress: the trap counts dials of the address it
// gave this binary, not connections other processes make to a loopback
// port the kernel happened to hand it (nfltr 84facb17e, Linux runner:
// tunnelcli's trap counted six connections while its only test running
// dialled its own fake relays; another package's client still dialling a
// 127.0.0.1 port its test had released). On Linux every 127/8 address is
// local, so the trap listens on one no other test uses. relay-server's
// trap, on 127.0.0.1 until round r97, failed relaytest on 186 such
// connections while every test passed (relay-core had the same exposure).
func TestTrapCountsOnlyItsOwnAddress(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("only Linux routes all of 127.0.0.0/8 to loopback without configuration")
	}
	t.Setenv(TrapEnv, "")
	dials := isolateRelay(os.Stderr)
	trap := os.Getenv(TrapEnv)
	_, port, _ := net.SplitHostPort(trap)
	if c, err := net.DialTimeout("tcp", net.JoinHostPort("127.0.0.1", port), time.Second); err == nil {
		_, _ = c.Read(make([]byte, 1))
		_ = c.Close()
	}
	if n := dials(); n != 0 {
		t.Fatalf("a connection to 127.0.0.1:%s counted as a dial of the trap %s", port, trap)
	}
}
