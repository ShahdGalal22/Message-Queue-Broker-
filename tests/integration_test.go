package tests

import (
	"fmt"
	"testing"
	"time"

	"github.com/ShahdGalal22/Message-Queue-Broker-/internal/broker"
	"github.com/ShahdGalal22/Message-Queue-Broker-/internal/protocol"
)

func TestPersistenceAndRecovery(t *testing.T) {
	dataDir := t.TempDir()

	b, err := broker.NewBroker(dataDir)
	if err != nil {
		t.Fatal(err)
	}

	partitions := 3

	res := b.HandleRequest(protocol.Request{
		Type:       protocol.CreateTopic,
		Topic:      "recovery-test",
		Partitions: &partitions,
	})

	if res.Status != protocol.StatusSuccess {
		t.Fatal("Topic creation failed")
	}

	for i := 0; i < 30; i++ {
		message := fmt.Sprintf("Message %d", i)

		res := b.HandleRequest(protocol.Request{
			Type:    protocol.Produce,
			Topic:   "recovery-test",
			Message: &message,
		})

		if res.Status != protocol.StatusSuccess {
			t.Fatal("Message production failed")
		}
	}

	// Reinitialize broker using the same storage directory.
	b, err = broker.NewBroker(dataDir)
	if err != nil {
		t.Fatal(err)
	}

	totalRecovered := 0

	for p := 0; p < partitions; p++ {
		partition := p
		var startOffset int64
		limit := 100

		res := b.HandleRequest(protocol.Request{
			Type:      protocol.Fetch,
			Topic:     "recovery-test",
			Partition: &partition,
			Offset:    &startOffset,
			Limit:     &limit,
		})

		if res.Status != protocol.StatusSuccess ||
			res.Messages == nil ||
			res.NextOffset == nil {
			t.Fatal("Recovery fetch failed")
		}

		messages := *res.Messages

		if len(messages) != 10 {
			t.Fatalf(
				"Partition %d: expected 10 messages, got %d",
				p, len(messages),
			)
		}

		for i, message := range messages {
			expected := fmt.Sprintf(
				"Message %d", i*partitions+p,
			)

			if message.Offset != int64(i) ||
				message.Message != expected {
				t.Fatal("Recovered message mismatch")
			}
		}

		if *res.NextOffset != 10 {
			t.Fatal("Incorrect recovered offset")
		}

		totalRecovered += len(messages)
	}

	if totalRecovered != 30 {
		t.Fatal("Message loss after recovery")
	}

	t.Logf("Recovered messages: %d", totalRecovered)
	t.Log("Persistence and recovery verified")

	// Verify that producing continues at the recovered offset.
	message := "New message after recovery"

	res = b.HandleRequest(protocol.Request{
		Type:    protocol.Produce,
		Topic:   "recovery-test",
		Message: &message,
	})

	if res.Status != protocol.StatusSuccess ||
		res.Offset == nil ||
		*res.Offset != 10 {
		t.Fatal("Offset recovery failed")
	}

	t.Log("Producing after recovery verified")
}

func TestReplayAfterRecovery(t *testing.T) {
	dataDir := t.TempDir()

	b, err := broker.NewBroker(dataDir)
	if err != nil {
		t.Fatal(err)
	}

	partitions := 1

	res := b.HandleRequest(protocol.Request{
		Type:       protocol.CreateTopic,
		Topic:      "replay",
		Partitions: &partitions,
	})

	if res.Status != protocol.StatusSuccess {
		t.Fatal("Topic creation failed")
	}

	for i := 0; i < 5; i++ {
		message := fmt.Sprintf("Message %d", i)

		res := b.HandleRequest(protocol.Request{
			Type:    protocol.Produce,
			Topic:   "replay",
			Message: &message,
		})

		if res.Status != protocol.StatusSuccess {
			t.Fatal("Produce failed")
		}
	}

	b, err = broker.NewBroker(dataDir)
	if err != nil {
		t.Fatal(err)
	}

	partition := 0
	startOffset := int64(2)
	limit := 10

	for attempt := 0; attempt < 2; attempt++ {
		res := b.HandleRequest(protocol.Request{
			Type:      protocol.Fetch,
			Topic:     "replay",
			Partition: &partition,
			Offset:    &startOffset,
			Limit:     &limit,
		})

		if res.Status != protocol.StatusSuccess ||
			res.Messages == nil ||
			res.NextOffset == nil {
			t.Fatal("Replay failed")
		}

		messages := *res.Messages

		if len(messages) != 3 ||
			*res.NextOffset != 5 {
			t.Fatal("Incorrect replay result")
		}

		for i, message := range messages {
			expectedOffset := int64(i + 2)

			if message.Offset != expectedOffset ||
				message.Message != fmt.Sprintf(
					"Message %d", expectedOffset,
				) {
				t.Fatal("Incorrect replay message")
			}
		}
	}

	t.Log("Replay after recovery verified")
}

func TestMessageLatency(t *testing.T) {
	b, err := broker.NewBroker(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	partitions := 1

	res := b.HandleRequest(protocol.Request{
		Type:       protocol.CreateTopic,
		Topic:      "latency",
		Partitions: &partitions,
	})

	if res.Status != protocol.StatusSuccess {
		t.Fatal("Topic creation failed")
	}

	const totalMessages = 100

	var totalLatency time.Duration
	var maxLatency time.Duration

	for i := 0; i < totalMessages; i++ {
		message := fmt.Sprintf("Message %d", i)

		start := time.Now()

		res := b.HandleRequest(protocol.Request{
			Type:    protocol.Produce,
			Topic:   "latency",
			Message: &message,
		})

		latency := time.Since(start)

		if res.Status != protocol.StatusSuccess {
			t.Fatal("Produce failed")
		}

		totalLatency += latency

		if latency > maxLatency {
			maxLatency = latency
		}
	}

	averageLatency := totalLatency / totalMessages

	t.Logf("Messages tested: %d", totalMessages)
	t.Logf("Average produce latency: %v", averageLatency)
	t.Logf("Maximum produce latency: %v", maxLatency)
}
