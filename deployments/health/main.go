// Command health requires a successful local Status, including on followers.
// The CLI returns a row even for unreachable endpoints.
package main

import (
	"context"
	"os"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/jainam0210/PanchDB/internal/pb"
)

func main() {
	conn, err := grpc.NewClient(os.Args[1], grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		os.Exit(1)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	reply, err := pb.NewClusterClient(conn).Status(ctx, &pb.StatusRequest{})
	cancel()
	conn.Close()
	if err != nil || reply.GetHeader().GetNodeId() == 0 {
		os.Exit(1)
	}
}
