// Copyright 2026 nfltr
// SPDX-License-Identifier: Apache-2.0

package agentcliguard

import (
	"bytes"
	"net"
	"os"
	"strings"
	"sync"
	"testing"
)

// lockedBuffer: the trap writes from its accept goroutine.
type lockedBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *lockedBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *lockedBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

// isolateRelay replaces whatever relay, key and saved config the host or a
// node agent set, counts every dial of its trap and restores the
// environment afterwards.
func TestIsolateRelayTrapsDialsAndRestoresEnv(t *testing.T) {
	t.Setenv(TrapEnv, "") // isolate again, as a fresh test binary would
	t.Setenv("NFLTR_SERVER", "relay.example.invalid:443")
	t.Setenv("NFLTR_API_KEY", "host-key")
	t.Setenv("NFLTR_PROXY_URL", "https://relay.example.invalid")
	home := os.Getenv("HOME")
	var out lockedBuffer
	dials := isolateRelay(&out)
	addr := os.Getenv(TrapEnv)
	if os.Getenv("NFLTR_PROXY_URL") != "" {
		t.Fatal("NFLTR_PROXY_URL not cleared")
	}
	if os.Getenv("NFLTR_SERVER") != addr || os.Getenv("GRPC_SERVER") != addr || os.Getenv("NFLTR_API_KEY") != "" {
		t.Fatalf("relay env not isolated: server=%q key set=%v", os.Getenv("NFLTR_SERVER"), os.Getenv("NFLTR_API_KEY") != "")
	}
	if h := os.Getenv("HOME"); h == home || !strings.HasPrefix(os.Getenv("NFLTR_CONFIG"), h) {
		t.Fatalf("HOME %q / NFLTR_CONFIG %q not moved to a temp dir", h, os.Getenv("NFLTR_CONFIG"))
	}
	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = c.Read(make([]byte, 1)) // EOF: the trap counted the dial, then closed it
	_ = c.Close()
	if n := dials(); n != 1 {
		t.Fatalf("dials = %d, want 1", n)
	}
	// The report names the dialler: this test, blocked in its read.
	if !strings.Contains(out.String(), "TestIsolateRelayTrapsDialsAndRestoresEnv") {
		t.Fatalf("the trap's report does not name the dialling test:\n%s", out.String())
	}
	if os.Getenv("NFLTR_SERVER") != "relay.example.invalid:443" || os.Getenv("NFLTR_API_KEY") != "host-key" || os.Getenv("HOME") != home {
		t.Fatal("environment not restored")
	}
}
