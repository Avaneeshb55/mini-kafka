package storage

import (
	"bytes"
	"slices"
	"sync"
)

// Memory is a thread-safe in-memory Store
type Memory struct {
	mu     sync.RWMutex
	topics map[string][][]byte // slice index == offset
}

func NewMemory() *Memory {
	return &Memory{topics: make(map[string][][]byte)}
}

func (m *Memory) CreateTopic(name string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.topics[name]; ok {
		return ErrTopicExists
	}
	m.topics[name] = nil
	return nil
}

func (m *Memory) Topics() []string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	names := make([]string, 0, len(m.topics))
	for name := range m.topics {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}

func (m *Memory) Append(topic string, data []byte) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	log, ok := m.topics[topic]
	if !ok {
		return 0, ErrTopicNotFound
	}
	m.topics[topic] = append(log, bytes.Clone(data))
	return int64(len(log)), nil
}

func (m *Memory) Read(topic string, offset int64, limit int) ([]Message, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	log, ok := m.topics[topic]
	if !ok {
		return nil, ErrTopicNotFound
	}
	// offset == len(log) is the end of the topic and returns nothing
	if offset < 0 || offset > int64(len(log)) {
		return nil, ErrOffsetOutOfRange
	}
	var out []Message
	for i := int(offset); i < len(log) && len(out) < limit; i++ {
		out = append(out, Message{Offset: int64(i), Data: bytes.Clone(log[i])})
	}
	return out, nil
}
