package topic

import (
	"errors"
	"regexp"
	"strings"
	"sync"
)

var (
	ErrTopicNotFound         = errors.New("topic not found")
	ErrTopicAlreadyExists    = errors.New("topic already exists")
	ErrPartitionNotFound     = errors.New("partition not found")
	ErrInvalidTopic          = errors.New("invalid topic name")
	ErrInvalidPartitionCount = errors.New("invalid partition count")
)

var topicPattern = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,64}$`)
var reservedPattern = regexp.MustCompile(`^(CON|PRN|AUX|NUL|COM[1-9]|LPT[1-9])$`)

type Topic struct {
	Name       string
	partitions []*Partition
	next       int
	mu         sync.Mutex
}

func NewTopic(name string, count int) (*Topic, error) {
	if !topicPattern.MatchString(name) ||
		reservedPattern.MatchString(strings.ToUpper(name)) {
		return nil, ErrInvalidTopic
	}

	if count < 1 || count > 100 {
		return nil, ErrInvalidPartitionCount
	}

	t := &Topic{
		Name:       name,
		partitions: make([]*Partition, count),
	}

	for i := 0; i < count; i++ {
		t.partitions[i] = NewPartition(i)
	}

	return t, nil
}

func (t *Topic) PartitionCount() int {
	return len(t.partitions)
}

func (t *Topic) GetPartition(id int) (*Partition, error) {
	if id < 0 || id >= len(t.partitions) {
		return nil, ErrPartitionNotFound
	}

	return t.partitions[id], nil
}

func (t *Topic) NextPartition() *Partition {
	t.mu.Lock()
	defer t.mu.Unlock()

	partition := t.partitions[t.next]
	t.next = (t.next + 1) % len(t.partitions)

	return partition
}

type Manager struct {
	topics map[string]*Topic
	mu     sync.RWMutex
}

func NewManager() *Manager {
	return &Manager{
		topics: make(map[string]*Topic),
	}
}

func (m *Manager) CreateTopic(name string, count int) (*Topic, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	key := strings.ToLower(name)

	if _, exists := m.topics[key]; exists {
		return nil, ErrTopicAlreadyExists
	}

	t, err := NewTopic(name, count)

	if err != nil {
		return nil, err
	}

	m.topics[key] = t

	return t, nil
}

func (m *Manager) GetTopic(name string) (*Topic, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	t, exists := m.topics[strings.ToLower(name)]

	if !exists {
		return nil, ErrTopicNotFound
	}

	return t, nil
}

func (m *Manager) ListTopics() []string {
	m.mu.RLock()
	defer m.mu.RUnlock()

	names := make([]string, 0, len(m.topics))

	for _, t := range m.topics {
		names = append(names, t.Name)
	}

	return names
}
