package storage

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

func setupStorage(t *testing.T) *Storage {
	t.Helper()

	s, err := NewStorage(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	if err := s.CreatePartition("orders", 0); err != nil {
		t.Fatal(err)
	}

	return s
}

func TestCreatePartition(t *testing.T) {
	s := setupStorage(t)

	path := filepath.Join(s.baseDir, "orders", "partition-0.log")

	if _, err := os.Stat(path); err != nil {
		t.Fatal(err)
	}
}

func TestAppendMessage(t *testing.T) {
	s := setupStorage(t)

	record, err := s.Append("orders", 0, "Order 101")
	if err != nil {
		t.Fatal(err)
	}

	if record.Offset != 0 || record.Message != "Order 101" {
		t.Fatal("unexpected record")
	}

	if record.Timestamp == "" {
		t.Fatal("missing timestamp")
	}
}

func TestSequentialOffsets(t *testing.T) {
	s := setupStorage(t)

	for i := 0; i < 5; i++ {
		record, err := s.Append("orders", 0, "New order")
		if err != nil {
			t.Fatal(err)
		}

		if record.Offset != int64(i) {
			t.Fatalf("expected offset %d, got %d", i, record.Offset)
		}
	}
}

func TestReadMessages(t *testing.T) {
	s := setupStorage(t)

	for _, message := range []string{"First", "Second", "Third"} {
		if _, err := s.Append("orders", 0, message); err != nil {
			t.Fatal(err)
		}
	}

	records, err := s.Read("orders", 0, 1, 2)
	if err != nil {
		t.Fatal(err)
	}

	if len(records) != 2 {
		t.Fatal("expected 2 records")
	}

	if records[0].Message != "Second" ||
		records[1].Message != "Third" {
		t.Fatal("unexpected messages")
	}
}

func TestEmptyPartition(t *testing.T) {
	s := setupStorage(t)

	records, err := s.Read("orders", 0, 0, 10)
	if err != nil {
		t.Fatal(err)
	}

	if len(records) != 0 {
		t.Fatal("expected empty partition")
	}
}

func TestPersistence(t *testing.T) {
	s := setupStorage(t)

	_, err := s.Append("orders", 0, "Persistent message")
	if err != nil {
		t.Fatal(err)
	}

	reopened, err := NewStorage(s.baseDir)
	if err != nil {
		t.Fatal(err)
	}

	records, err := reopened.Read("orders", 0, 0, 10)
	if err != nil {
		t.Fatal(err)
	}

	if len(records) != 1 ||
		records[0].Message != "Persistent message" {
		t.Fatal("message was not preserved")
	}

	record, err := reopened.Append("orders", 0, "Another message")
	if err != nil {
		t.Fatal(err)
	}

	if record.Offset != 1 {
		t.Fatal("expected offset 1 after reopening")
	}
}

func TestReplay(t *testing.T) {
	s := setupStorage(t)

	if _, err := s.Append("orders", 0, "Replay message"); err != nil {
		t.Fatal(err)
	}

	for i := 0; i < 3; i++ {
		records, err := s.Read("orders", 0, 0, 1)
		if err != nil {
			t.Fatal(err)
		}

		if len(records) != 1 ||
			records[0].Message != "Replay message" {
			t.Fatal("replay failed")
		}
	}
}

func TestNextOffset(t *testing.T) {
	s := setupStorage(t)

	for i := 0; i < 3; i++ {
		if _, err := s.Append("orders", 0, "Message"); err != nil {
			t.Fatal(err)
		}
	}

	offset, err := s.NextOffset("orders", 0)
	if err != nil {
		t.Fatal(err)
	}

	if offset != 3 {
		t.Fatalf("expected offset 3, got %d", offset)
	}
}

func TestInvalidOffset(t *testing.T) {
	s := setupStorage(t)

	for _, offset := range []int64{-1, 100} {
		_, err := s.Read("orders", 0, offset, 10)

		if !errors.Is(err, ErrInvalidOffset) {
			t.Fatal("expected invalid offset error")
		}
	}
}

func TestInvalidLimit(t *testing.T) {
	s := setupStorage(t)

	for _, limit := range []int{-1, 0, 101} {
		_, err := s.Read("orders", 0, 0, limit)

		if !errors.Is(err, ErrInvalidLimit) {
			t.Fatal("expected invalid limit error")
		}
	}
}

func TestInvalidMessage(t *testing.T) {
	s := setupStorage(t)

	for _, message := range []string{
		"",
		strings.Repeat("a", 1024*1024+1),
	} {
		_, err := s.Append("orders", 0, message)

		if !errors.Is(err, ErrInvalidMessage) {
			t.Fatal("expected invalid message error")
		}
	}
}

func TestLargeMessage(t *testing.T) {
	s := setupStorage(t)

	message := strings.Repeat("a", 1024*1024)

	if _, err := s.Append("orders", 0, message); err != nil {
		t.Fatal(err)
	}

	records, err := s.Read("orders", 0, 0, 1)
	if err != nil {
		t.Fatal(err)
	}

	if len(records) != 1 || records[0].Message != message {
		t.Fatal("large message was not preserved")
	}
}

func TestPartitionIsolation(t *testing.T) {
	s := setupStorage(t)

	if err := s.CreatePartition("orders", 1); err != nil {
		t.Fatal(err)
	}

	first, err := s.Append("orders", 0, "Partition zero")
	if err != nil {
		t.Fatal(err)
	}

	second, err := s.Append("orders", 1, "Partition one")
	if err != nil {
		t.Fatal(err)
	}

	if first.Offset != 0 || second.Offset != 0 {
		t.Fatal("partitions must have independent offsets")
	}

	records, err := s.Read("orders", 1, 0, 10)
	if err != nil {
		t.Fatal(err)
	}

	if len(records) != 1 ||
		records[0].Message != "Partition one" {
		t.Fatal("partition isolation failed")
	}
}

func TestInvalidTopic(t *testing.T) {
	s := setupStorage(t)

	for _, name := range []string{"", "../orders", "CON"} {
		err := s.CreatePartition(name, 0)

		if !errors.Is(err, ErrInvalidTopic) {
			t.Fatal("expected invalid topic error")
		}
	}
}

func TestInvalidPartition(t *testing.T) {
	s := setupStorage(t)

	for _, partition := range []int{-1, 100} {
		err := s.CreatePartition("orders", partition)

		if !errors.Is(err, ErrInvalidPartition) {
			t.Fatal("expected invalid partition error")
		}
	}
}

func TestCorruptedLog(t *testing.T) {
	s := setupStorage(t)

	path := filepath.Join(s.baseDir, "orders", "partition-0.log")

	if err := os.WriteFile(path, []byte("invalid json\n"), 0644); err != nil {
		t.Fatal(err)
	}

	_, err := s.Read("orders", 0, 0, 10)

	if !errors.Is(err, ErrCorruptedLog) {
		t.Fatal("expected corrupted log error")
	}
}

func TestIncompleteLog(t *testing.T) {
	s := setupStorage(t)

	path := filepath.Join(s.baseDir, "orders", "partition-0.log")

	if err := os.WriteFile(path, []byte(`{"offset":0`), 0644); err != nil {
		t.Fatal(err)
	}

	_, err := s.Read("orders", 0, 0, 10)

	if !errors.Is(err, ErrCorruptedLog) {
		t.Fatal("expected incomplete log error")
	}
}

func TestConcurrentAppend(t *testing.T) {
	s := setupStorage(t)

	const total = 100

	var wg sync.WaitGroup
	offsets := make(chan int64, total)

	for i := 0; i < total; i++ {
		wg.Add(1)

		go func() {
			defer wg.Done()

			record, err := s.Append("orders", 0, "Concurrent message")
			if err != nil {
				t.Error(err)
				return
			}

			offsets <- record.Offset
		}()
	}

	wg.Wait()
	close(offsets)

	seen := make(map[int64]bool)

	for offset := range offsets {
		if seen[offset] {
			t.Fatalf("duplicate offset: %d", offset)
		}

		seen[offset] = true
	}

	if len(seen) != total {
		t.Fatalf("expected %d unique offsets", total)
	}

	records, err := s.Read("orders", 0, 0, total)
	if err != nil {
		t.Fatal(err)
	}

	if len(records) != total {
		t.Fatal("some messages were lost")
	}

	for i, record := range records {
		if record.Offset != int64(i) {
			t.Fatal("incorrect offset sequence")
		}
	}
}
