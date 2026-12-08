package tests

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/ShahdGalal22/Message-Queue-Broker-/internal/broker"
	"github.com/ShahdGalal22/Message-Queue-Broker-/internal/protocol"
)

func TestConcurrentProducersAndConsumers(t *testing.T) {
	b, err := broker.NewBroker(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	const (
		producers           = 10
		messagesPerProducer = 100
		partitions          = 4
		totalMessages       = producers * messagesPerProducer
	)

	count := partitions

	res := b.HandleRequest(protocol.Request{
		Type:       protocol.CreateTopic,
		Topic:      "stress",
		Partitions: &count,
	})

	if res.Status != protocol.StatusSuccess {
		t.Fatal("Topic creation failed")
	}

	var producerWG sync.WaitGroup
	var consumerWG sync.WaitGroup
	var mu sync.Mutex

	acknowledged := make(map[string]string)
	received := make(map[string]string)

	producersDone := make(chan struct{})

	start := time.Now()

	for p := 0; p < partitions; p++ {
		consumerWG.Add(1)

		go func(partition int) {
			defer consumerWG.Done()

			var currentOffset int64
			limit := 50

			for {
				finished := false

				select {
				case <-producersDone:
					finished = true
				default:
				}

				res := b.HandleRequest(protocol.Request{
					Type:      protocol.Fetch,
					Topic:     "stress",
					Partition: &partition,
					Offset:    &currentOffset,
					Limit:     &limit,
				})

				if res.Status != protocol.StatusSuccess ||
					res.Messages == nil ||
					res.NextOffset == nil {
					t.Errorf("Consumer %d: fetch failed", partition)
					return
				}

				messages := *res.Messages

				if len(messages) == 0 {
					if finished {
						return
					}

					time.Sleep(10 * time.Millisecond)
					continue
				}

				for _, message := range messages {
					if message.Offset != currentOffset {
						t.Errorf(
							"Partition %d: invalid offset sequence",
							partition,
						)
						return
					}

					key := fmt.Sprintf(
						"%d:%d",
						partition,
						message.Offset,
					)

					mu.Lock()

					if _, exists := received[key]; exists {
						t.Errorf("Duplicate offset: %s", key)
					}

					received[key] = message.Message

					mu.Unlock()

					currentOffset++
				}

				if *res.NextOffset != currentOffset {
					t.Error("Incorrect next offset")
					return
				}
			}
		}(p)
	}

	for p := 0; p < producers; p++ {
		producerWG.Add(1)

		go func(producerID int) {
			defer producerWG.Done()

			for i := 0; i < messagesPerProducer; i++ {
				message := fmt.Sprintf(
					"Producer-%d-Message-%d",
					producerID,
					i,
				)

				res := b.HandleRequest(protocol.Request{
					Type:    protocol.Produce,
					Topic:   "stress",
					Message: &message,
				})

				if res.Status != protocol.StatusSuccess ||
					res.Partition == nil ||
					res.Offset == nil {
					t.Errorf(
						"Producer %d: produce failed",
						producerID,
					)
					return
				}

				key := fmt.Sprintf(
					"%d:%d",
					*res.Partition,
					*res.Offset,
				)

				mu.Lock()

				if _, exists := acknowledged[key]; exists {
					t.Errorf("Duplicate ACK offset: %s", key)
				}

				acknowledged[key] = message

				mu.Unlock()
			}
		}(p)
	}

	producerWG.Wait()
	produceDuration := time.Since(start)

	close(producersDone)

	consumerWG.Wait()
	totalDuration := time.Since(start)

	if len(acknowledged) != totalMessages {
		t.Errorf(
			"Expected %d ACKs, got %d",
			totalMessages,
			len(acknowledged),
		)
	}

	if len(received) != totalMessages {
		t.Errorf(
			"Expected %d messages, received %d",
			totalMessages,
			len(received),
		)
	}

	for key, message := range acknowledged {
		actual, exists := received[key]

		if !exists || actual != message {
			t.Errorf("Missing or incorrect message: %s", key)
		}
	}

	t.Logf("Concurrent producers: %d", producers)
	t.Logf("Concurrent consumers: %d", partitions)
	t.Logf("Total messages: %d", totalMessages)
	t.Logf("Acknowledged messages: %d", len(acknowledged))
	t.Logf("Received messages: %d", len(received))
	t.Logf("Produce duration: %v", produceDuration)
	t.Logf("Total duration: %v", totalDuration)

	t.Logf(
		"Produce throughput: %.2f messages/sec",
		float64(len(acknowledged))/produceDuration.Seconds(),
	)
}

func TestConcurrentTopicCreation(t *testing.T) {
	b, err := broker.NewBroker(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	var mu sync.Mutex

	success := 0
	duplicates := 0

	for i := 0; i < 20; i++ {
		wg.Add(1)

		go func() {
			defer wg.Done()

			partitions := 3

			res := b.HandleRequest(protocol.Request{
				Type:       protocol.CreateTopic,
				Topic:      "shared",
				Partitions: &partitions,
			})

			mu.Lock()
			defer mu.Unlock()

			if res.Status == protocol.StatusSuccess {
				success++
			} else if res.ErrorCode ==
				protocol.ErrTopicAlreadyExists {
				duplicates++
			} else {
				t.Errorf("Unexpected response: %+v", res)
			}
		}()
	}

	wg.Wait()

	if success != 1 || duplicates != 19 {
		t.Fatalf(
			"Success: %d, Duplicates: %d",
			success,
			duplicates,
		)
	}

	t.Log("Concurrent topic creation verified")
}
