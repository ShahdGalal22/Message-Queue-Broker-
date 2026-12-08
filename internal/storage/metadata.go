package storage

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

type TopicMetadata struct {
	Name       string `json:"name"`
	Partitions int    `json:"partitions"`
}

func (s *Storage) SaveTopicMetadata(name string, count int) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if !topicPattern.MatchString(name) ||
		reservedPattern.MatchString(strings.ToUpper(name)) {
		return ErrInvalidTopic
	}

	if count < 1 || count > 100 {
		return ErrInvalidPartition
	}

	dir := filepath.Join(s.baseDir, strings.ToLower(name))

	if err := os.MkdirAll(dir, 0755); err != nil {
		return err
	}

	metadata := TopicMetadata{
		Name:       name,
		Partitions: count,
	}

	data, err := json.MarshalIndent(metadata, "", "  ")
	if err != nil {
		return err
	}

	path := filepath.Join(dir, "metadata.json")

	if _, err := os.Stat(path); err == nil {
		return errors.New("topic metadata already exists")
	} else if !os.IsNotExist(err) {
		return err
	}

	file, err := os.CreateTemp(dir, "metadata-*.tmp")
	if err != nil {
		return err
	}

	tempPath := file.Name()
	defer os.Remove(tempPath)

	_, err = file.Write(data)

	if err == nil {
		err = file.Sync()
	}

	closeErr := file.Close()

	if err != nil {
		return err
	}

	if closeErr != nil {
		return closeErr
	}

	return os.Rename(tempPath, path)
}

func LoadTopicMetadata(dir string) (TopicMetadata, error) {
	var metadata TopicMetadata

	path := filepath.Join(dir, "metadata.json")

	data, err := os.ReadFile(path)
	if err != nil {
		return metadata, err
	}

	if err := json.Unmarshal(data, &metadata); err != nil {
		return metadata, err
	}

	if !topicPattern.MatchString(metadata.Name) ||
		reservedPattern.MatchString(strings.ToUpper(metadata.Name)) {
		return metadata, ErrInvalidTopic
	}

	if metadata.Partitions < 1 || metadata.Partitions > 100 {
		return metadata, ErrInvalidPartition
	}

	if strings.ToLower(metadata.Name) != filepath.Base(dir) {
		return metadata, errors.New("topic metadata name mismatch")
	}

	return metadata, nil
}

func (s *Storage) CreateTopic(name string, count int) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if !topicPattern.MatchString(name) ||
		reservedPattern.MatchString(strings.ToUpper(name)) {
		return ErrInvalidTopic
	}

	if count < 1 || count > 100 {
		return ErrInvalidPartition
	}

	finalDir := filepath.Join(
		s.baseDir,
		strings.ToLower(name),
	)

	if _, err := os.Stat(finalDir); err == nil {
		return errors.New("topic directory already exists")
	} else if !os.IsNotExist(err) {
		return err
	}

	tempDir, err := os.MkdirTemp(s.baseDir, ".creating-")
	if err != nil {
		return err
	}

	defer os.RemoveAll(tempDir)

	for i := 0; i < count; i++ {
		path := filepath.Join(
			tempDir,
			fmt.Sprintf("partition-%d.log", i),
		)

		file, err := os.OpenFile(
			path,
			os.O_CREATE|os.O_EXCL|os.O_WRONLY,
			0644,
		)

		if err != nil {
			return err
		}

		syncErr := file.Sync()
		closeErr := file.Close()

		if syncErr != nil {
			return syncErr
		}

		if closeErr != nil {
			return closeErr
		}
	}

	metadata := TopicMetadata{
		Name:       name,
		Partitions: count,
	}

	data, err := json.MarshalIndent(metadata, "", "  ")
	if err != nil {
		return err
	}

	file, err := os.Create(
		filepath.Join(tempDir, "metadata.json"),
	)

	if err != nil {
		return err
	}

	_, writeErr := file.Write(data)
	syncErr := file.Sync()
	closeErr := file.Close()

	if err := errors.Join(writeErr, syncErr, closeErr); err != nil {
		return err
	}

	return os.Rename(tempDir, finalDir)
}
