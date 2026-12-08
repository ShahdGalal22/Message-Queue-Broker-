package recovery

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/ShahdGalal22/Message-Queue-Broker-/internal/offset"
	"github.com/ShahdGalal22/Message-Queue-Broker-/internal/storage"
	"github.com/ShahdGalal22/Message-Queue-Broker-/internal/topic"
)

var partitionPattern = regexp.MustCompile(
	`^partition-(0|[1-9][0-9]*)\.log$`,
)

type PartitionState struct {
	ID             int
	NextOffset     int64
	RecoveredBytes int64
}

type TopicState struct {
	Name       string
	Partitions []PartitionState
}

func RecoverPartition(path string) (PartitionState, error) {
	state := PartitionState{}

	file, err := os.OpenFile(path, os.O_RDWR, 0644)
	if err != nil {
		return state, err
	}
	defer file.Close()

	reader := bufio.NewReader(file)

	var validBytes int64
	var nextOffset int64

	for {
		line, readErr := reader.ReadBytes('\n')

		if readErr == io.EOF {
			if len(line) > 0 {
				if err := file.Truncate(validBytes); err != nil {
					return state, err
				}

				if err := file.Sync(); err != nil {
					return state, err
				}

				state.RecoveredBytes = int64(len(line))
			}

			break
		}

		if readErr != nil {
			return state, readErr
		}

		var record storage.Record

		if err := json.Unmarshal(line, &record); err != nil {
			return state, fmt.Errorf(
				"%w: invalid JSON at byte %d",
				storage.ErrCorruptedLog,
				validBytes,
			)
		}

		if record.Offset != nextOffset {
			return state, fmt.Errorf(
				"%w: expected offset %d, got %d",
				storage.ErrCorruptedLog,
				nextOffset,
				record.Offset,
			)
		}

		if record.Message == "" ||
			len(record.Message) > 1024*1024 {
			return state, storage.ErrCorruptedLog
		}

		if _, err := time.Parse(
			time.RFC3339Nano,
			record.Timestamp,
		); err != nil {
			return state, storage.ErrCorruptedLog
		}

		nextOffset, err = offset.AdvanceOffset(nextOffset, 1)
		if err != nil {
			return state, err
		}

		validBytes += int64(len(line))
	}

	state.NextOffset = nextOffset

	return state, nil
}

func RecoverTopics(baseDir string) ([]TopicState, error) {
	entries, err := os.ReadDir(baseDir)

	if os.IsNotExist(err) {
		return []TopicState{}, nil
	}

	if err != nil {
		return nil, err
	}

	states := make([]TopicState, 0)

	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}

		if strings.HasPrefix(entry.Name(), ".creating-") {
			continue
		}

		name := entry.Name()
		topicDir := filepath.Join(baseDir, name)

		metadata, metadataErr := storage.LoadTopicMetadata(topicDir)

		if metadataErr != nil && !os.IsNotExist(metadataErr) {
			return nil, fmt.Errorf(
				"invalid metadata for topic %s: %w",
				name,
				metadataErr,
			)
		}

		if metadataErr == nil {
			name = metadata.Name
		}

		files, err := os.ReadDir(topicDir)
		if err != nil {
			return nil, err
		}

		state := TopicState{
			Name:       name,
			Partitions: make([]PartitionState, 0),
		}

		for _, file := range files {
			if file.IsDir() {
				continue
			}

			matches := partitionPattern.FindStringSubmatch(
				file.Name(),
			)

			if matches == nil {
				continue
			}

			id, err := strconv.Atoi(matches[1])

			if err != nil || id < 0 || id >= 100 {
				return nil, fmt.Errorf(
					"invalid partition file: %s",
					file.Name(),
				)
			}

			path := filepath.Join(topicDir, file.Name())

			partition, err := RecoverPartition(path)
			if err != nil {
				return nil, fmt.Errorf(
					"recover %s: %w",
					path,
					err,
				)
			}

			partition.ID = id

			state.Partitions = append(
				state.Partitions,
				partition,
			)
		}

		if metadataErr == nil {
			if len(state.Partitions) != metadata.Partitions {
				return nil, fmt.Errorf(
					"partition count mismatch for topic %s",
					name,
				)
			}

			if strings.ToLower(name) != entry.Name() {
				return nil, fmt.Errorf(
					"topic directory name mismatch: %s",
					name,
				)
			}
		} else if len(state.Partitions) == 0 {
			continue
		}

		sort.Slice(state.Partitions, func(i, j int) bool {
			return state.Partitions[i].ID <
				state.Partitions[j].ID
		})

		for i, partition := range state.Partitions {
			if partition.ID != i {
				return nil, fmt.Errorf(
					"missing partition %d in topic %s",
					i,
					name,
				)
			}
		}

		if _, err := topic.NewTopic(
			name,
			len(state.Partitions),
		); err != nil {
			return nil, err
		}

		states = append(states, state)
	}

	return states, nil
}

func RestoreManager(
	baseDir string,
) (*topic.Manager, []TopicState, error) {

	states, err := RecoverTopics(baseDir)
	if err != nil {
		return nil, nil, err
	}

	manager := topic.NewManager()

	for _, state := range states {
		_, err := manager.CreateTopic(
			state.Name,
			len(state.Partitions),
		)

		if err != nil {
			return nil, nil, err
		}
	}

	return manager, states, nil
}
