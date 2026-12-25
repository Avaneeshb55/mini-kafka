// Package broker holds the broker rules, independent of the transport.
package broker

import (
	"errors"
	"fmt"
	"regexp"

	"github.com/Avaneeshb55/mini-kafka/internal/storage"
)

const (
	defaultLimit  = 100
	maxLimit      = 1000
	maxMessage    = 1 << 20 // 1 MiB
	maxFetchBytes = 3 << 20 // stays under gRPC's 4 MiB receive limit
)

var ErrInvalid = errors.New("invalid argument")

var topicName = regexp.MustCompile(`^[A-Za-z0-9._-]{1,100}$`)

type Broker struct {
	store storage.Store
}

func New(s storage.Store) *Broker { return &Broker{store: s} }

func (b *Broker) CreateTopic(name string) error {
	if !topicName.MatchString(name) {
		return fmt.Errorf("%w: bad topic name %q", ErrInvalid, name)
	}
	return b.store.CreateTopic(name)
}

func (b *Broker) Topics() []string { return b.store.Topics() }

func (b *Broker) Publish(topic string, data []byte) (int64, error) {
	if len(data) == 0 || len(data) > maxMessage {
		return 0, fmt.Errorf("%w: message must be 1 byte to 1 MiB", ErrInvalid)
	}
	return b.store.Append(topic, data)
}

func (b *Broker) Fetch(topic string, offset int64, limit int) ([]storage.Message, error) {
	if offset < 0 || limit < 0 {
		return nil, fmt.Errorf("%w: offset and limit cannot be negative", ErrInvalid)
	}
	if limit == 0 {
		limit = defaultLimit
	}
	msgs, err := b.store.Read(topic, offset, min(limit, maxLimit))
	if err != nil {
		return nil, err
	}
	size := 0
	for i, m := range msgs {
		size += len(m.Data)
		if size > maxFetchBytes && i > 0 {
			return msgs[:i], nil
		}
	}
	return msgs, nil
}
