// Copyright 2026 nfltr
// SPDX-License-Identifier: Apache-2.0

package compose

import (
	"bufio"
	"net"
	"os"
	"os/exec"
	"strconv"
	"testing"
	"time"

	"github.com/nfltr/relay-core/platform/config"
	"github.com/spf13/viper"
)

// TestListenTakesInheritedSockets: a relay started by a systemd socket unit
// (LISTEN_FDS, sd_listen_fds(3)) serves the port on the socket it was
// handed and binds nothing of its own there, so two relay processes share
// one listening socket during a release (the relay server spec/Handover.tla
// NoRefusal). The parent holds the socket, as the socket unit does; without
// the inherited socket the child's bind fails with "address already in
// use". A second handed socket, on a port Listen does not serve, waits for
// InheritedListener (nfltr-relay's HTTP redirect port).
func TestListenTakesInheritedSockets(t *testing.T) {
	if port := os.Getenv("RELAYCORE_INHERIT_CHILD_PORT"); port != "" {
		inheritChild(t, port)
		return
	}
	held, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer held.Close() //nolint:errcheck
	f, err := held.(*net.TCPListener).File()
	if err != nil {
		t.Fatal(err)
	}
	port := strconv.Itoa(held.Addr().(*net.TCPAddr).Port)
	other, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close() //nolint:errcheck
	f2, err := other.(*net.TCPListener).File()
	if err != nil {
		t.Fatal(err)
	}
	otherPort := strconv.Itoa(other.Addr().(*net.TCPAddr).Port)
	cmd := exec.Command(os.Args[0], "-test.run=^TestListenTakesInheritedSockets$", "-test.v") // #nosec G204 -- the test binary itself
	cmd.ExtraFiles = []*os.File{f, f2}                                                        // fd 3, SD_LISTEN_FDS_START
	cmd.Env = append(os.Environ(), "RELAYCORE_INHERIT_CHILD_PORT="+port, "RELAYCORE_INHERIT_CHILD_OTHER="+otherPort, "LISTEN_FDS=2")
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stderr = cmd.Stdout
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()
	_ = f2.Close()
	lines := make(chan string, 64)
	go func() {
		for s := bufio.NewScanner(out); s.Scan(); {
			lines <- s.Text()
		}
		close(lines)
	}()
	var c net.Conn
	for deadline := time.Now().Add(10 * time.Second); c == nil && time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		c, _ = net.Dial("tcp", "127.0.0.1:"+port)
	}
	if c == nil {
		t.Fatal("no connect to the held port")
	}
	_ = c.Close()
	var log []string
	for l := range lines {
		log = append(log, l)
	}
	if err := cmd.Wait(); err != nil {
		t.Fatalf("child: %v\n%v", err, log)
	}
}

// inheritChild is the relay side: LISTEN_PID names this process, as
// systemd sets it.
func inheritChild(t *testing.T, port string) {
	t.Setenv("LISTEN_PID", strconv.Itoa(os.Getpid()))
	viper.Set("http.server.enabled", true)
	viper.Set(config.ProxyServerPort, port)
	viper.Set("grpc.enabled", false)
	viper.Set("internal.enabled", false)
	viper.Set("metrics.port", "0")
	viper.Set("internal.address", "127.0.0.1")
	defer viper.Reset()
	listeners, forget, err := Listen(false)
	if err != nil {
		t.Fatal(err)
	}
	defer forget()
	defer func() {
		for _, l := range listeners {
			_ = l.Close()
		}
	}()
	if !InheritedListeners() {
		t.Fatal("InheritedListeners() = false, want true")
	}
	if v := os.Getenv("LISTEN_FDS"); v != "" {
		t.Fatalf("LISTEN_FDS=%s left for the relay's own children", v)
	}
	other := os.Getenv("RELAYCORE_INHERIT_CHILD_OTHER")
	if listeners[other] != nil {
		t.Fatalf("Listen served the handed port %s no relay port names", other)
	}
	if o := InheritedListener(other); o == nil {
		t.Fatalf("InheritedListener(%s) = nil, want the second handed socket", other)
	} else {
		_ = o.Close()
	}
	if InheritedListener(other) != nil {
		t.Fatal("InheritedListener gave the socket out twice")
	}
	l := listeners[port]
	if l == nil {
		t.Fatalf("no listener for the inherited port %s: %v", port, listeners)
	}
	accepted := make(chan error, 1)
	go func() {
		c, err := l.Accept()
		if err == nil {
			_ = c.Close()
		}
		accepted <- err
	}()
	select {
	case err := <-accepted:
		if err != nil {
			t.Fatalf("accept on the inherited socket: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("no connect accepted on the inherited socket")
	}
}
