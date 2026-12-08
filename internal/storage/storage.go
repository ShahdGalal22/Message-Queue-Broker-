package storage

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"
)

var (
	ErrInvalidTopic     = errors.New("invalid topic name")
	ErrInvalidPartition = errors.New("invalid partition")
	ErrInvalidOffset    = errors.New("invalid offset")
	ErrInvalidLimit     = errors.New("invalid limit")
	ErrInvalidMessage   = errors.New("invalid message")
	ErrCorruptedLog     = errors.New("corrupted log file")
)

var topicPattern = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,64}$`)
var reservedPattern = regexp.MustCompile(`^(CON|PRN|AUX|NUL|COM[1-9]|LPT[1-9])$`)

type Record struct {
	Offset    int64  `json:"offset"`
	Message   string `json:"message"`
	Timestamp string `json:"timestamp"`
}

type Storage struct {
	baseDir string
	mu      sync.Mutex
}

func NewStorage(baseDir string) (*Storage, error) {
	if baseDir == "" {
		return nil, errors.New("storage directory is required")
	}

	if err := os.MkdirAll(baseDir, 0755); err != nil {
		return nil, err
	}

	return &Storage{
		baseDir: baseDir,
	}, nil
}

func (s *Storage) partitionPath(topic string, partition int) (string, error) {
	if !topicPattern.MatchString(topic) ||
		reservedPattern.MatchString(strings.ToUpper(topic)) {
		return "", ErrInvalidTopic
	}

	if partition < 0 || partition >= 100 {
		return "", ErrInvalidPartition
	}

	return filepath.Join(
		s.baseDir,
		strings.ToLower(topic),
		fmt.Sprintf("partition-%d.log", partition),
	), nil
}

func (s *Storage) CreatePartition(topic string, partition int) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	path, err := s.partitionPath(topic, partition)
	if err != nil {
		return err
	}

	if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
		return err
	}

	file, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		return err
	}

	return file.Close()
}

func readRecords(path string) ([]Record, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()

	records := make([]Record, 0)
	reader := bufio.NewReader(file)

	for {
		line, err := reader.ReadBytes('\n')

		if err == io.EOF {
			if len(line) != 0 {
				return nil, ErrCorruptedLog
			}
			break
		}

		if err != nil {
			return nil, err
		}

		var record Record

		if err := json.Unmarshal(line, &record); err != nil {
			return nil, ErrCorruptedLog
		}

		if record.Offset != int64(len(records)) {
			return nil, ErrCorruptedLog
		}

		if record.Message == "" ||
			len(record.Message) > 1024*1024 {
			return nil, ErrCorruptedLog
		}

		if _, err := time.Parse(time.RFC3339Nano, record.Timestamp); err != nil {
			return nil, ErrCorruptedLog
		}

		records = append(records, record)
	}

	return records, nil
}

func (s *Storage) Append(topic string, partition int, message string) (Record, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if message == "" || len(message) > 1024*1024 {
		return Record{}, ErrInvalidMessage
	}

	path, err := s.partitionPath(topic, partition)
	if err != nil {
		return Record{}, err
	}

	records, err := readRecords(path)
	if err != nil {
		return Record{}, err
	}

	record := Record{
		Offset:    int64(len(records)),
		Message:   message,
		Timestamp: time.Now().UTC().Format(time.RFC3339Nano),
	}

	data, err := json.Marshal(record)
	if err != nil {
		return Record{}, err
	}

	data = append(data, '\n')

	file, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		return Record{}, err
	}
	defer file.Close()

	info, err := file.Stat()
	if err != nil {
		return Record{}, err
	}

	originalSize := info.Size()

	n, err := file.Write(data)

	if err == nil && n != len(data) {
		err = io.ErrShortWrite
	}

	if err == nil {
		err = file.Sync()
	}

	if err != nil {
		rollbackErr := file.Truncate(originalSize)
		if rollbackErr == nil {
			rollbackErr = file.Sync()
		}

		return Record{}, errors.Join(err, rollbackErr)
	}

	return record, nil
}

func (s *Storage) Read(topic string, partition int, offset int64, limit int) ([]Record, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if offset < 0 {
		return nil, ErrInvalidOffset
	}

	if limit < 1 || limit > 100 {
		return nil, ErrInvalidLimit
	}

	path, err := s.partitionPath(topic, partition)
	if err != nil {
		return nil, err
	}

	records, err := readRecords(path)
	if err != nil {
		return nil, err
	}

	if offset > int64(len(records)) {
		return nil, ErrInvalidOffset
	}

	end := offset + int64(limit)

	if end > int64(len(records)) {
		end = int64(len(records))
	}

	return records[offset:end], nil
}

func (s *Storage) NextOffset(topic string, partition int) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	path, err := s.partitionPath(topic, partition)
	if err != nil {
		return 0, err
	}

	records, err := readRecords(path)
	if err != nil {
		return 0, err
	}

	return int64(len(records)), nil
}
