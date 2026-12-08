package topic

import (
	"errors"
	"sync"
	"testing"
)

func TestCreateTopic(t *testing.T) {
	manager := NewManager()

	topic, err := manager.CreateTopic("orders", 3)
	if err != nil {
		t.Fatal(err)
	}

	if topic.PartitionCount() != 3 {
		t.Fatal("expected 3 partitions")
	}
}

func TestDuplicateTopic(t *testing.T) {
	manager := NewManager()

	_, err := manager.CreateTopic("orders", 3)
	if err != nil {
		t.Fatal(err)
	}

	_, err = manager.CreateTopic("ORDERS", 3)

	if !errors.Is(err, ErrTopicAlreadyExists) {
		t.Fatal("expected duplicate topic error")
	}
}

func TestInvalidTopic(t *testing.T) {
	manager := NewManager()

	for _, name := range []string{"", "../orders", "CON"} {
		_, err := manager.CreateTopic(name, 3)

		if !errors.Is(err, ErrInvalidTopic) {
			t.Fatalf("expected invalid topic: %s", name)
		}
	}
}

func TestInvalidPartitionCount(t *testing.T) {
	manager := NewManager()

	for _, count := range []int{-1, 0, 101} {
		_, err := manager.CreateTopic("orders", count)

		if !errors.Is(err, ErrInvalidPartitionCount) {
			t.Fatal("expected invalid partition count")
		}
	}
}

func TestTopicNotFound(t *testing.T) {
	manager := NewManager()

	_, err := manager.GetTopic("unknown")

	if !errors.Is(err, ErrTopicNotFound) {
		t.Fatal("expected topic not found")
	}
}

func TestGetTopic(t *testing.T) {
	manager := NewManager()

	created, err := manager.CreateTopic("orders", 3)
	if err != nil {
		t.Fatal(err)
	}

	found, err := manager.GetTopic("ORDERS")

	if err != nil || found != created {
		t.Fatal("expected the existing topic")
	}
}

func TestGetPartition(t *testing.T) {
	topic, err := NewTopic("orders", 3)
	if err != nil {
		t.Fatal(err)
	}

	partition, err := topic.GetPartition(1)

	if err != nil || partition.ID != 1 {
		t.Fatal("expected partition 1")
	}
}

func TestInvalidPartition(t *testing.T) {
	topic, err := NewTopic("orders", 3)
	if err != nil {
		t.Fatal(err)
	}

	for _, id := range []int{-1, 3, 5} {
		_, err = topic.GetPartition(id)

		if !errors.Is(err, ErrPartitionNotFound) {
			t.Fatal("expected partition not found")
		}
	}
}

func TestRoundRobin(t *testing.T) {
	topic, err := NewTopic("orders", 3)
	if err != nil {
		t.Fatal(err)
	}

	expected := []int{0, 1, 2, 0, 1, 2}

	for _, want := range expected {
		got := topic.NextPartition().ID

		if got != want {
			t.Fatalf("expected %d, got %d", want, got)
		}
	}
}

func TestConcurrentRoundRobin(t *testing.T) {
	topic, err := NewTopic("orders", 3)
	if err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	results := make(chan int, 300)

	for i := 0; i < 300; i++ {
		wg.Add(1)

		go func() {
			defer wg.Done()
			results <- topic.NextPartition().ID
		}()
	}

	wg.Wait()
	close(results)

	counts := make(map[int]int)

	for id := range results {
		counts[id]++
	}

	for i := 0; i < 3; i++ {
		if counts[i] != 100 {
			t.Fatalf("partition %d received %d selections",
				i, counts[i])
		}
	}
}

func TestListTopics(t *testing.T) {
	manager := NewManager()

	for _, name := range []string{"orders", "payments"} {
		if _, err := manager.CreateTopic(name, 3); err != nil {
			t.Fatal(err)
		}
	}

	names := manager.ListTopics()

	if len(names) != 2 {
		t.Fatal("expected 2 topics")
	}
}
