package main

import (
	"context"
	"flag"
	"fmt"
	"log"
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
	offset := flag.Int64("offset", 0, "start offset")
	limit := flag.Int("limit", 100, "messages per fetch (max 1000)")
	all := flag.Bool("all", false, "keep fetching until the end of the topic")
	follow := flag.Bool("follow", false, "keep polling for new messages")
	flag.Parse()

	conn, err := grpc.NewClient(*addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()
	c := pb.NewBrokerClient(conn)

	next, total := *offset, 0
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		res, err := c.Fetch(ctx, &pb.FetchRequest{Topic: *topic, Offset: next, Limit: int32(*limit)})
		cancel()
		if err != nil {
			// In follow mode, wait for an unreachable broker to come back.
			if *follow && status.Code(err) == codes.Unavailable {
				log.Print("broker unavailable, retrying")
				time.Sleep(time.Second)
				continue
			}
			log.Fatal(err)
		}
		for _, m := range res.Messages {
			fmt.Printf("%d\t%s\n", m.Offset, m.Data)
			next = m.Offset + 1
			total++
		}
		if !*follow && (!*all || len(res.Messages) == 0) {
			break
		}
		if len(res.Messages) == 0 {
			time.Sleep(500 * time.Millisecond)
		}
	}
	fmt.Printf("read %d messages; next offset %d\n", total, next)
}
