// Package testnet gives tests ports that the system chose and that stay theirs.
package testnet

import (
	"fmt"
	"net"
	"syscall"
	"testing"
)

// Reserve returns a loopback address that belongs to the test until it ends.
//
// A test cannot simply listen on port 0, close, and use the port later: while a
// node is down, the system may give its port to any other socket. So this keeps
// a socket that is bound to the port but never listens. Linux allows others to
// bind and listen on the same port as long as both sockets have SO_REUSEADDR,
// which Go sets for every listener, and nobody else is listening. It never picks
// a bound port for a listener on port 0 or for an outgoing connection.
func Reserve(t testing.TB) string {
	t.Helper()
	fd, err := syscall.Socket(syscall.AF_INET, syscall.SOCK_STREAM|syscall.SOCK_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = syscall.Close(fd) })
	if err := syscall.SetsockoptInt(fd, syscall.SOL_SOCKET, syscall.SO_REUSEADDR, 1); err != nil {
		t.Fatal(err)
	}
	if err := syscall.Bind(fd, &syscall.SockaddrInet4{Addr: [4]byte{127, 0, 0, 1}}); err != nil {
		t.Fatal(err)
	}
	addr, err := syscall.Getsockname(fd)
	if err != nil {
		t.Fatal(err)
	}
	return fmt.Sprintf("127.0.0.1:%d", addr.(*syscall.SockaddrInet4).Port)
}

// Listen listens on a reserved address.
func Listen(t testing.TB, addr string) net.Listener {
	t.Helper()
	l, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	return l
}
