package server

import (
	"context"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	pb "github.com/Avaneeshb55/mini-kafka/gen/kafkapb"
	"github.com/Avaneeshb55/mini-kafka/internal/broker"
	"github.com/Avaneeshb55/mini-kafka/internal/storage"
)

// start runs a real broker and returns a function that opens new clients.
func start(t *testing.T) (context.Context, func() (pb.BrokerClient, *grpc.ClientConn)) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	g := grpc.NewServer()
	pb.RegisterBrokerServer(g, New(broker.New(storage.NewMemory())))
	go g.Serve(lis)
	t.Cleanup(g.Stop)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	t.Cleanup(cancel)
	return ctx, func() (pb.BrokerClient, *grpc.ClientConn) {
		conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { conn.Close() })
		return pb.NewBrokerClient(conn), conn
	}
}

func create(t *testing.T, ctx context.Context, c pb.BrokerClient, topic string) {
	if _, err := c.CreateTopic(ctx, &pb.CreateTopicRequest{Topic: topic}); err != nil {
		t.Fatal(err)
	}
}

func TestTopicsAndReplay(t *testing.T) {
	ctx, dial := start(t)
	c, _ := dial()
	for _, topic := range []string{"orders", "payments"} {
		create(t, ctx, c, topic)
		for i := range 3 {
			_, err := c.Publish(ctx, &pb.PublishRequest{Topic: topic, Data: fmt.Appendf(nil, "%s-%d", topic, i)})
			if err != nil {
				t.Fatal(err)
			}
		}
	}
	list, err := c.ListTopics(ctx, &pb.ListTopicsRequest{})
	if err != nil || len(list.Topics) != 2 {
		t.Fatalf("list: %v %v", list, err)
	}
	for range 2 { // the second pass is a replay
		res, err := c.Fetch(ctx, &pb.FetchRequest{Topic: "orders", Offset: 1, Limit: 10})
		if err != nil || len(res.Messages) != 2 || string(res.Messages[0].Data) != "orders-1" {
			t.Fatalf("fetch: %v %v", res, err)
		}
	}
}

func TestConcurrentProducersAndConsumers(t *testing.T) {
	const producers, each, total = 5, 1000, 5000
	ctx, dial := start(t)
	admin, _ := dial()
	create(t, ctx, admin, "load")

	var wg sync.WaitGroup
	offsets := make(chan int64, total)
	for p := range producers {
		c, _ := dial()
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range each {
				res, err := c.Publish(ctx, &pb.PublishRequest{Topic: "load", Data: fmt.Appendf(nil, "p%d-%d", p, i)})
				if err != nil {
					t.Error(err)
					return
				}
				offsets <- res.Offset
			}
		}()
	}
	// Two independent consumers read while producers are publishing.
	for range 2 {
		c, _ := dial()
		wg.Add(1)
		go func() {
			defer wg.Done()
			seen := map[string]bool{}
			for next := int64(0); next < total; {
				res, err := c.Fetch(ctx, &pb.FetchRequest{Topic: "load", Offset: next, Limit: 500})
				if err != nil {
					t.Error(err)
					return
				}
				for _, m := range res.Messages {
					if m.Offset != next || seen[string(m.Data)] {
						t.Errorf("gap or duplicate at offset %d", m.Offset)
						return
					}
					seen[string(m.Data)] = true
					next++
				}
				if len(res.Messages) == 0 {
					time.Sleep(time.Millisecond)
				}
			}
		}()
	}
	wg.Wait()
	close(offsets)

	unique := map[int64]bool{}
	for o := range offsets {
		if o < 0 || o >= total || unique[o] {
			t.Fatalf("bad offset %d", o)
		}
		unique[o] = true
	}
	if len(unique) != total {
		t.Fatalf("stored %d, want %d", len(unique), total)
	}
	res, err := admin.Fetch(ctx, &pb.FetchRequest{Topic: "load", Offset: total})
	if err != nil || len(res.Messages) != 0 {
		t.Fatalf("end of topic: %v %v", res, err)
	}
}

func TestInvalidInputsAndDisconnect(t *testing.T) {
	ctx, dial := start(t)
	c, _ := dial()
	create(t, ctx, c, "orders")

	check := func(err error, want codes.Code) {
		t.Helper()
		if status.Code(err) != want {
			t.Errorf("got %v, want %v", err, want)
		}
	}
	_, err := c.CreateTopic(ctx, &pb.CreateTopicRequest{Topic: ""})
	check(err, codes.InvalidArgument)
	_, err = c.CreateTopic(ctx, &pb.CreateTopicRequest{Topic: "orders"})
	check(err, codes.AlreadyExists)
	_, err = c.Publish(ctx, &pb.PublishRequest{Topic: "nope", Data: []byte("x")})
	check(err, codes.NotFound)
	_, err = c.Publish(ctx, &pb.PublishRequest{Topic: "orders"})
	check(err, codes.InvalidArgument)
	_, err = c.Fetch(ctx, &pb.FetchRequest{Topic: "orders", Offset: -1})
	check(err, codes.InvalidArgument)
	_, err = c.Fetch(ctx, &pb.FetchRequest{Topic: "orders", Offset: 9})
	check(err, codes.OutOfRange)

	// A consumer goes away; other clients keep working.
	gone, conn := dial()
	_, err = gone.Fetch(ctx, &pb.FetchRequest{Topic: "orders"})
	check(err, codes.OK)
	conn.Close()
	_, err = c.Publish(ctx, &pb.PublishRequest{Topic: "orders", Data: []byte("x")})
	check(err, codes.OK)
	other, _ := dial()
	_, err = other.Fetch(ctx, &pb.FetchRequest{Topic: "orders"})
	check(err, codes.OK)
}
