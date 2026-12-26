package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	pb "github.com/Avaneeshb55/mini-kafka/gen/kafkapb"
)

func main() {
	addr := flag.String("addr", "localhost:50051", "broker address")
	topic := flag.String("topic", "orders", "topic name")
	message := flag.String("message", "hello", "message text")
	count := flag.Int("count", 1, "messages per producer")
	concurrency := flag.Int("concurrency", 1, "number of concurrent producers")
	create := flag.Bool("create", false, "create the topic first")
	list := flag.Bool("list", false, "list topics and exit")
	flag.Parse()

	conn, err := grpc.NewClient(*addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()
	c := pb.NewBrokerClient(conn)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if *list {
		res, err := c.ListTopics(ctx, &pb.ListTopicsRequest{})
		if err != nil {
			log.Fatal(err)
		}
		for _, t := range res.Topics {
			fmt.Println(t)
		}
		return
	}
	if *create {
		_, err := c.CreateTopic(ctx, &pb.CreateTopicRequest{Topic: *topic})
		if err != nil && status.Code(err) != codes.AlreadyExists {
			log.Fatal(err)
		}
	}

	var wg sync.WaitGroup
	var sent atomic.Int64
	for p := range *concurrency {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range *count {
				text := *message
				if *count > 1 || *concurrency > 1 {
					text = fmt.Sprintf("%s [run=%d producer=%d seq=%d]", *message, os.Getpid(), p, i)
				}
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				res, err := c.Publish(ctx, &pb.PublishRequest{Topic: *topic, Data: []byte(text)})
				cancel()
				if err != nil {
					log.Printf("producer %d: %v", p, err)
					return
				}
				sent.Add(1)
				if *count == 1 {
					fmt.Printf("published at offset %d\n", res.Offset)
				}
			}
		}()
	}
	wg.Wait()
	want := int64(*count) * int64(*concurrency)
	fmt.Printf("published %d of %d messages to %q\n", sent.Load(), want, *topic)
	if sent.Load() != want {
		os.Exit(1)
	}
}
