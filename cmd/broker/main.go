package main

import (
	"context"
	"flag"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"

	"google.golang.org/grpc"

	pb "github.com/Avaneeshb55/mini-kafka/gen/kafkapb"
	"github.com/Avaneeshb55/mini-kafka/internal/broker"
	"github.com/Avaneeshb55/mini-kafka/internal/server"
	"github.com/Avaneeshb55/mini-kafka/internal/storage"
)

func main() {
	addr := flag.String("addr", "localhost:50051", "listen address")
	flag.Parse()

	lis, err := net.Listen("tcp", *addr)
	if err != nil {
		log.Fatalf("listen: %v", err)
	}
	g := grpc.NewServer()
	pb.RegisterBrokerServer(g, server.New(broker.New(storage.NewMemory())))

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go func() {
		<-ctx.Done()
		g.GracefulStop()
	}()

	log.Printf("broker listening on %s", lis.Addr())
	if err := g.Serve(lis); err != nil {
		log.Fatalf("serve: %v", err)
	}
}
