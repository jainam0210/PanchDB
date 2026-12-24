// Command fakekv runs the fake KV server for manual client and CLI work:
//
//	go run ./internal/server/fake/fakekv -listen 127.0.0.1:8001
package main

import (
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/jainam0210/PanchDB/internal/server/fake"
)

func main() {
	listen := flag.String("listen", "127.0.0.1:8001", "address to listen on")
	id := flag.Uint64("node-id", 1, "node ID to report")
	flag.Parse()

	addr, stop, err := fake.New(fake.Options{NodeID: *id}).Start(*listen)
	if err != nil {
		fmt.Fprintln(os.Stderr, "fakekv:", err)
		os.Exit(1)
	}
	fmt.Println("FAKE in-memory KV server, no replication and no durability, on", addr)
	c := make(chan os.Signal, 1)
	signal.Notify(c, os.Interrupt, syscall.SIGTERM)
	<-c
	stop()
}
