package recovery

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/ShahdGalal22/Message-Queue-Broker-/internal/storage"
)

func setupRecovery(t *testing.T) (*storage.Storage, string) {
	t.Helper()

	dir := t.TempDir()

	s, err := storage.NewStorage(dir)
	if err != nil {
		t.Fatal(err)
	}

	if err := s.CreatePartition("orders", 0); err != nil {
		t.Fatal(err)
	}

	return s, dir
}

func TestRecoverEmptyPartition(t *testing.T) {
	_, dir := setupRecovery(t)

	path := filepath.Join(dir, "orders", "partition-0.log")

	state, err := RecoverPartition(path)
	if err != nil {
		t.Fatal(err)
	}

	if state.NextOffset != 0 {
		t.Fatal("expected next offset 0")
	}
}

func TestRecoverValidPartition(t *testing.T) {
	s, dir := setupRecovery(t)

	for i := 0; i < 5; i++ {
		if _, err := s.Append("orders", 0, "Message"); err != nil {
			t.Fatal(err)
		}
	}

	path := filepath.Join(dir, "orders", "partition-0.log")

	state, err := RecoverPartition(path)
	if err != nil {
		t.Fatal(err)
	}

	if state.NextOffset != 5 {
		t.Fatal("expected next offset 5")
	}

	if state.RecoveredBytes != 0 {
		t.Fatal("valid log should not be truncated")
	}
}

func TestRecoverIncompleteLog(t *testing.T) {
	s, dir := setupRecovery(t)

	if _, err := s.Append("orders", 0, "Valid message"); err != nil {
		t.Fatal(err)
	}

	path := filepath.Join(dir, "orders", "partition-0.log")

	file, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		t.Fatal(err)
	}

	incomplete := `{"offset":1,"message":"Incomplete`

	_, writeErr := file.WriteString(incomplete)
	closeErr := file.Close()

	if writeErr != nil {
		t.Fatal(writeErr)
	}

	if closeErr != nil {
		t.Fatal(closeErr)
	}

	state, err := RecoverPartition(path)
	if err != nil {
		t.Fatal(err)
	}

	if state.NextOffset != 1 {
		t.Fatal("expected next offset 1")
	}

	if state.RecoveredBytes != int64(len(incomplete)) {
		t.Fatal("incorrect recovered byte count")
	}

	records, err := s.Read("orders", 0, 0, 10)
	if err != nil {
		t.Fatal(err)
	}

	if len(records) != 1 || records[0].Message != "Valid message" {
		t.Fatal("valid message was not preserved")
	}

	record, err := s.Append("orders", 0, "After recovery")
	if err != nil {
		t.Fatal(err)
	}

	if record.Offset != 1 {
		t.Fatal("incorrect offset after recovery")
	}
}

func TestRecoverCorruptedLog(t *testing.T) {
	_, dir := setupRecovery(t)

	path := filepath.Join(dir, "orders", "partition-0.log")

	data := []byte("invalid json\n")

	if err := os.WriteFile(path, data, 0644); err != nil {
		t.Fatal(err)
	}

	_, err := RecoverPartition(path)

	if !errors.Is(err, storage.ErrCorruptedLog) {
		t.Fatal("expected corrupted log error")
	}

	remaining, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	if string(remaining) != string(data) {
		t.Fatal("corrupted complete record must not be deleted")
	}
}

func TestRecoverInvalidOffsetSequence(t *testing.T) {
	_, dir := setupRecovery(t)

	path := filepath.Join(dir, "orders", "partition-0.log")

	data := `{"offset":5,"message":"Message","timestamp":"2026-12-08T10:00:00Z"}` + "\n"

	if err := os.WriteFile(path, []byte(data), 0644); err != nil {
		t.Fatal(err)
	}

	_, err := RecoverPartition(path)

	if !errors.Is(err, storage.ErrCorruptedLog) {
		t.Fatal("expected invalid offset sequence error")
	}
}

func TestRecoverTopics(t *testing.T) {
	s, dir := setupRecovery(t)

	if err := s.CreatePartition("orders", 1); err != nil {
		t.Fatal(err)
	}

	if err := s.CreatePartition("payments", 0); err != nil {
		t.Fatal(err)
	}

	if _, err := s.Append("orders", 0, "Order"); err != nil {
		t.Fatal(err)
	}

	states, err := RecoverTopics(dir)
	if err != nil {
		t.Fatal(err)
	}

	if len(states) != 2 {
		t.Fatal("expected two recovered topics")
	}

	for _, state := range states {
		if state.Name == "orders" {
			if len(state.Partitions) != 2 {
				t.Fatal("expected two partitions")
			}

			if state.Partitions[0].NextOffset != 1 {
				t.Fatal("incorrect recovered offset")
			}

			if state.Partitions[1].NextOffset != 0 {
				t.Fatal("expected empty partition")
			}
		}
	}
}

func TestRestoreManager(t *testing.T) {
	s, dir := setupRecovery(t)

	if err := s.CreatePartition("orders", 1); err != nil {
		t.Fatal(err)
	}

	manager, states, err := RestoreManager(dir)
	if err != nil {
		t.Fatal(err)
	}

	if len(states) != 1 {
		t.Fatal("expected one recovered topic")
	}

	topic, err := manager.GetTopic("orders")
	if err != nil {
		t.Fatal(err)
	}

	if topic.PartitionCount() != 2 {
		t.Fatal("expected two restored partitions")
	}
}

func TestRecoverMissingPartition(t *testing.T) {
	s, dir := setupRecovery(t)

	if err := s.CreatePartition("orders", 2); err != nil {
		t.Fatal(err)
	}

	_, err := RecoverTopics(dir)

	if err == nil {
		t.Fatal("expected missing partition error")
	}
}

func TestRecoverEmptyDirectory(t *testing.T) {
	dir := t.TempDir()

	states, err := RecoverTopics(dir)
	if err != nil {
		t.Fatal(err)
	}

	if len(states) != 0 {
		t.Fatal("expected no topics")
	}
}

func TestRecoverMissingDirectory(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "missing")

	states, err := RecoverTopics(dir)
	if err != nil {
		t.Fatal(err)
	}

	if len(states) != 0 {
		t.Fatal("expected no topics")
	}
}

func TestReplayAfterRecovery(t *testing.T) {
	s, dir := setupRecovery(t)

	for _, message := range []string{"First", "Second", "Third"} {
		if _, err := s.Append("orders", 0, message); err != nil {
			t.Fatal(err)
		}
	}

	_, _, err := RestoreManager(dir)
	if err != nil {
		t.Fatal(err)
	}

	reopened, err := storage.NewStorage(dir)
	if err != nil {
		t.Fatal(err)
	}

	for i := 0; i < 2; i++ {
		records, err := reopened.Read("orders", 0, 0, 3)
		if err != nil {
			t.Fatal(err)
		}

		if len(records) != 3 {
			t.Fatal("replay failed after recovery")
		}

		if records[0].Message != "First" ||
			records[1].Message != "Second" ||
			records[2].Message != "Third" {
			t.Fatal("incorrect replay order")
		}
	}
}
