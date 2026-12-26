// Package server adapts the broker to gRPC.
package server

import (
	"context"
	"errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/Avaneeshb55/mini-kafka/gen/kafkapb"
	"github.com/Avaneeshb55/mini-kafka/internal/broker"
	"github.com/Avaneeshb55/mini-kafka/internal/storage"
)

type Server struct {
	pb.UnimplementedBrokerServer
	b *broker.Broker
}

func New(b *broker.Broker) *Server { return &Server{b: b} }

func (s *Server) CreateTopic(_ context.Context, r *pb.CreateTopicRequest) (*pb.CreateTopicResponse, error) {
	if err := s.b.CreateTopic(r.GetTopic()); err != nil {
		return nil, toStatus(err)
	}
	return &pb.CreateTopicResponse{}, nil
}

func (s *Server) ListTopics(context.Context, *pb.ListTopicsRequest) (*pb.ListTopicsResponse, error) {
	return &pb.ListTopicsResponse{Topics: s.b.Topics()}, nil
}

func (s *Server) Publish(_ context.Context, r *pb.PublishRequest) (*pb.PublishResponse, error) {
	off, err := s.b.Publish(r.GetTopic(), r.GetData())
	if err != nil {
		return nil, toStatus(err)
	}
	return &pb.PublishResponse{Offset: off}, nil
}

func (s *Server) Fetch(_ context.Context, r *pb.FetchRequest) (*pb.FetchResponse, error) {
	msgs, err := s.b.Fetch(r.GetTopic(), r.GetOffset(), int(r.GetLimit()))
	if err != nil {
		return nil, toStatus(err)
	}
	res := &pb.FetchResponse{}
	for _, m := range msgs {
		res.Messages = append(res.Messages, &pb.Message{Offset: m.Offset, Data: m.Data})
	}
	return res, nil
}

func toStatus(err error) error {
	code := codes.Internal
	switch {
	case errors.Is(err, broker.ErrInvalid):
		code = codes.InvalidArgument
	case errors.Is(err, storage.ErrTopicNotFound):
		code = codes.NotFound
	case errors.Is(err, storage.ErrTopicExists):
		code = codes.AlreadyExists
	case errors.Is(err, storage.ErrOffsetOutOfRange):
		code = codes.OutOfRange
	}
	return status.Error(code, err.Error())
}
