package broker

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/ShahdGalal22/Message-Queue-Broker-/internal/protocol"
)

func intPtr(v int) *int {
	return &v
}

func int64Ptr(v int64) *int64 {
	return &v
}

func stringPtr(v string) *string {
	return &v
}

func newTestBroker(t *testing.T) *Broker {
	t.Helper()

	b, err := NewBroker(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	return b
}

func createTopic(t *testing.T, b *Broker, name string, count int) {
	t.Helper()

	res := b.HandleRequest(protocol.Request{
		Type:       protocol.CreateTopic,
		Topic:      name,
		Partitions: intPtr(count),
	})

	if res.Status != protocol.StatusSuccess {
		t.Fatalf("Create topic failed: %+v", res)
	}
}

func produce(b *Broker, name, message string) protocol.Response {
	return b.HandleRequest(protocol.Request{
		Type:    protocol.Produce,
		Topic:   name,
		Message: stringPtr(message),
	})
}

func fetch(b *Broker, name string, partition int, offset int64, limit int) protocol.Response {
	return b.HandleRequest(protocol.Request{
		Type:      protocol.Fetch,
		Topic:     name,
		Partition: intPtr(partition),
		Offset:    int64Ptr(offset),
		Limit:     intPtr(limit),
	})
}

func TestCreateTopic(t *testing.T) {
	b := newTestBroker(t)
	createTopic(t, b, "orders", 3)
}

func TestDuplicateTopic(t *testing.T) {
	b := newTestBroker(t)
	createTopic(t, b, "orders", 3)

	res := b.HandleRequest(protocol.Request{
		Type:       protocol.CreateTopic,
		Topic:      "ORDERS",
		Partitions: intPtr(3),
	})

	if res.ErrorCode != protocol.ErrTopicAlreadyExists {
		t.Fatalf("Expected duplicate topic error: %+v", res)
	}
}

func TestProduceAndFetch(t *testing.T) {
	b := newTestBroker(t)
	createTopic(t, b, "orders", 1)

	res := produce(b, "orders", "Order 101")

	if res.Status != protocol.StatusSuccess ||
		res.Offset == nil || *res.Offset != 0 {
		t.Fatalf("Produce failed: %+v", res)
	}

	res = fetch(b, "orders", 0, 0, 10)

	if res.Status != protocol.StatusSuccess ||
		res.Messages == nil || len(*res.Messages) != 1 {
		t.Fatalf("Fetch failed: %+v", res)
	}

	if (*res.Messages)[0].Message != "Order 101" {
		t.Fatal("Incorrect message")
	}

	if res.NextOffset == nil || *res.NextOffset != 1 {
		t.Fatal("Incorrect next offset")
	}
}

func TestRoundRobin(t *testing.T) {
	b := newTestBroker(t)
	createTopic(t, b, "orders", 3)

	for i := 0; i < 9; i++ {
		res := produce(b, "orders", fmt.Sprintf("Message %d", i))

		if res.Status != protocol.StatusSuccess ||
			res.Partition == nil ||
			*res.Partition != i%3 {
			t.Fatalf("Incorrect partition: %+v", res)
		}

		if res.Offset == nil || *res.Offset != int64(i/3) {
			t.Fatal("Incorrect offset")
		}
	}
}

func TestReplay(t *testing.T) {
	b := newTestBroker(t)
	createTopic(t, b, "orders", 1)

	for i := 0; i < 3; i++ {
		res := produce(b, "orders", fmt.Sprintf("Message %d", i))
		if res.Status != protocol.StatusSuccess {
			t.Fatal(res.Error)
		}
	}

	for i := 0; i < 2; i++ {
		res := fetch(b, "orders", 0, 0, 10)

		if res.Status != protocol.StatusSuccess ||
			res.Messages == nil || len(*res.Messages) != 3 {
			t.Fatal("Replay failed")
		}
	}
}

func TestEmptyFetch(t *testing.T) {
	b := newTestBroker(t)
	createTopic(t, b, "orders", 1)

	res := fetch(b, "orders", 0, 0, 10)

	if res.Status != protocol.StatusSuccess ||
		res.Messages == nil ||
		len(*res.Messages) != 0 ||
		res.NextOffset == nil ||
		*res.NextOffset != 0 {
		t.Fatalf("Unexpected response: %+v", res)
	}
}

func TestTopicNotFound(t *testing.T) {
	b := newTestBroker(t)

	res := produce(b, "missing", "Hello")

	if res.ErrorCode != protocol.ErrTopicNotFound {
		t.Fatalf("Unexpected response: %+v", res)
	}
}

func TestPartitionNotFound(t *testing.T) {
	b := newTestBroker(t)
	createTopic(t, b, "orders", 1)

	res := fetch(b, "orders", 5, 0, 10)

	if res.ErrorCode != protocol.ErrPartitionNotFound {
		t.Fatalf("Unexpected response: %+v", res)
	}
}

func TestOffsetOutOfRange(t *testing.T) {
	b := newTestBroker(t)
	createTopic(t, b, "orders", 1)

	res := fetch(b, "orders", 0, 100, 10)

	if res.ErrorCode != protocol.ErrOffsetOutOfRange {
		t.Fatalf("Unexpected response: %+v", res)
	}
}

func TestInvalidRequest(t *testing.T) {
	b := newTestBroker(t)

	res := b.HandleRequest(protocol.Request{
		Type:  protocol.Produce,
		Topic: "orders",
	})

	if res.ErrorCode != protocol.ErrInvalidRequest {
		t.Fatalf("Unexpected response: %+v", res)
	}
}

func TestUnknownRequest(t *testing.T) {
	b := newTestBroker(t)

	res := b.HandleRequest(protocol.Request{
		Type: "UNKNOWN_OPERATION",
	})

	if res.ErrorCode != protocol.ErrUnknownType {
		t.Fatalf("Unexpected response: %+v", res)
	}
}

func TestBrokerRecovery(t *testing.T) {
	dir := t.TempDir()

	b, err := NewBroker(dir)
	if err != nil {
		t.Fatal(err)
	}

	createTopic(t, b, "Orders", 1)

	res := produce(b, "Orders", "Persistent message")
	if res.Status != protocol.StatusSuccess {
		t.Fatal(res.Error)
	}

	restarted, err := NewBroker(dir)
	if err != nil {
		t.Fatal(err)
	}

	res = fetch(restarted, "Orders", 0, 0, 10)

	if res.Status != protocol.StatusSuccess ||
		res.Messages == nil || len(*res.Messages) != 1 {
		t.Fatal("Recovery failed")
	}

	if (*res.Messages)[0].Message != "Persistent message" {
		t.Fatal("Recovered message is incorrect")
	}

	if res.Topic != "Orders" {
		t.Fatal("Original topic name was not preserved")
	}

	res = produce(restarted, "Orders", "Second message")

	if res.Status != protocol.StatusSuccess ||
		res.Offset == nil || *res.Offset != 1 {
		t.Fatal("Offset recovery failed")
	}
}

func TestEmptyTopicRecovery(t *testing.T) {
	dir := t.TempDir()

	b, err := NewBroker(dir)
	if err != nil {
		t.Fatal(err)
	}

	createTopic(t, b, "empty", 3)

	restarted, err := NewBroker(dir)
	if err != nil {
		t.Fatal(err)
	}

	for i := 0; i < 3; i++ {
		res := fetch(restarted, "empty", i, 0, 10)

		if res.Status != protocol.StatusSuccess ||
			res.Messages == nil || len(*res.Messages) != 0 {
			t.Fatal("Empty topic recovery failed")
		}
	}
}

func TestIncompleteTopicRecovery(t *testing.T) {
	dir := t.TempDir()

	staging := filepath.Join(dir, ".creating-incomplete")

	if err := os.MkdirAll(staging, 0755); err != nil {
		t.Fatal(err)
	}

	if err := os.WriteFile(
		filepath.Join(staging, "partition-0.log"),
		[]byte{},
		0644,
	); err != nil {
		t.Fatal(err)
	}

	b, err := NewBroker(dir)
	if err != nil {
		t.Fatal(err)
	}

	createTopic(t, b, "orders", 3)
}

func TestConcurrentProducers(t *testing.T) {
	b := newTestBroker(t)
	createTopic(t, b, "orders", 1)

	const total = 100

	var wg sync.WaitGroup
	results := make(chan protocol.Response, total)

	for i := 0; i < total; i++ {
		wg.Add(1)

		go func(id int) {
			defer wg.Done()

			results <- produce(
				b,
				"orders",
				fmt.Sprintf("Message %d", id),
			)
		}(i)
	}

	wg.Wait()
	close(results)

	offsets := make(map[int64]bool)

	for res := range results {
		if res.Status != protocol.StatusSuccess ||
			res.Offset == nil {
			t.Fatal("Concurrent produce failed")
		}

		if offsets[*res.Offset] {
			t.Fatal("Duplicate offset detected")
		}

		offsets[*res.Offset] = true
	}

	res := fetch(b, "orders", 0, 0, total)

	if res.Status != protocol.StatusSuccess ||
		res.Messages == nil ||
		len(*res.Messages) != total {
		t.Fatal("Messages were lost")
	}

	for i, message := range *res.Messages {
		if message.Offset != int64(i) {
			t.Fatal("Incorrect offset sequence")
		}
	}
}
