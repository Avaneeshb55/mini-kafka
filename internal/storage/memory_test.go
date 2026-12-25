package storage

import (
	"errors"
	"testing"
)

func TestMemory(t *testing.T) {
	m := NewMemory()
	if err := m.CreateTopic("orders"); err != nil {
		t.Fatal(err)
	}
	if err := m.CreateTopic("orders"); !errors.Is(err, ErrTopicExists) {
		t.Fatalf("duplicate: got %v", err)
	}
	data := []byte("a")
	if off, err := m.Append("orders", data); err != nil || off != 0 {
		t.Fatalf("append: %d %v", off, err)
	}
	data[0] = 'z' // the caller's buffer must not affect the log
	got, err := m.Read("orders", 0, 10)
	if err != nil || len(got) != 1 || string(got[0].Data) != "a" {
		t.Fatalf("read: %v %v", got, err)
	}
	if got, err := m.Read("orders", 1, 10); err != nil || len(got) != 0 {
		t.Fatalf("end: %v %v", got, err)
	}
	if _, err := m.Read("orders", 2, 10); !errors.Is(err, ErrOffsetOutOfRange) {
		t.Fatalf("past end: got %v", err)
	}
}
