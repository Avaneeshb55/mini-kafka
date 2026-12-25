// Package storage holds topic logs. It knows nothing about gRPC
package storage

import "errors"

var (
	ErrTopicExists      = errors.New("topic already exists")
	ErrTopicNotFound    = errors.New("topic not found")
	ErrOffsetOutOfRange = errors.New("offset out of range")
)

type Message struct {
	Offset int64
	Data   []byte
}

// Store can be replaced later(for example, by a disk-backed store)
type Store interface {
	CreateTopic(name string) error
	Topics() []string
	Append(topic string, data []byte) (int64, error)
	Read(topic string, offset int64, limit int) ([]Message, error)
}
