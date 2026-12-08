package broker

import (
	"errors"
	"sync"

	"github.com/ShahdGalal22/Message-Queue-Broker-/internal/offset"
	"github.com/ShahdGalal22/Message-Queue-Broker-/internal/protocol"
	"github.com/ShahdGalal22/Message-Queue-Broker-/internal/recovery"
	"github.com/ShahdGalal22/Message-Queue-Broker-/internal/storage"
	"github.com/ShahdGalal22/Message-Queue-Broker-/internal/topic"
)

type Broker struct {
	topics  *topic.Manager
	storage *storage.Storage
	mu      sync.RWMutex
}

func NewBroker(dataDir string) (*Broker, error) {
	store, err := storage.NewStorage(dataDir)
	if err != nil {
		return nil, err
	}

	manager, _, err := recovery.RestoreManager(dataDir)
	if err != nil {
		return nil, err
	}

	return &Broker{
		topics:  manager,
		storage: store,
	}, nil
}

func (b *Broker) HandleRequest(req protocol.Request) protocol.Response {
	switch req.Type {
	case protocol.CreateTopic, protocol.Produce, protocol.Fetch:
	default:
		return protocol.NewErrorResponse(
			req.Type,
			protocol.ErrUnknownType,
			"Unsupported request type",
		)
	}

	if err := protocol.ValidateRequest(req); err != nil {
		return protocol.NewErrorResponse(
			req.Type,
			protocol.ErrInvalidRequest,
			err.Error(),
		)
	}

	switch req.Type {
	case protocol.CreateTopic:
		return b.handleCreateTopic(req)

	case protocol.Produce:
		return b.handleProduce(req)

	case protocol.Fetch:
		return b.handleFetch(req)

	default:
		return protocol.NewErrorResponse(
			req.Type,
			protocol.ErrUnknownType,
			"Unsupported request type",
		)
	}
}

func (b *Broker) handleCreateTopic(req protocol.Request) protocol.Response {
	b.mu.Lock()
	defer b.mu.Unlock()

	if _, err := b.topics.GetTopic(req.Topic); err == nil {
		return protocol.NewErrorResponse(
			req.Type,
			protocol.ErrTopicAlreadyExists,
			"Topic already exists",
		)
	}

	count := *req.Partitions

	if _, err := topic.NewTopic(req.Topic, count); err != nil {
		return protocol.NewErrorResponse(
			req.Type,
			protocol.ErrInvalidRequest,
			err.Error(),
		)
	}

	if err := b.storage.CreateTopic(req.Topic, count); err != nil {
		return protocol.NewErrorResponse(
			req.Type,
			protocol.ErrStorage,
			"Failed to create topic storage",
		)
	}

	t, err := b.topics.CreateTopic(req.Topic, count)
	if err != nil {
		return protocol.NewErrorResponse(
			req.Type,
			protocol.ErrInvalidRequest,
			err.Error(),
		)
	}

	return protocol.Response{
		Type:       protocol.CreateTopic,
		Status:     protocol.StatusSuccess,
		Topic:      t.Name,
		Partitions: &count,
	}
}

func (b *Broker) handleProduce(req protocol.Request) protocol.Response {
	b.mu.RLock()
	defer b.mu.RUnlock()

	t, err := b.topics.GetTopic(req.Topic)
	if err != nil {
		return protocol.NewErrorResponse(
			req.Type,
			protocol.ErrTopicNotFound,
			"Topic does not exist",
		)
	}

	partition := t.NextPartition()

	record, err := b.storage.Append(
		t.Name,
		partition.ID,
		*req.Message,
	)

	if err != nil {
		return protocol.NewErrorResponse(
			req.Type,
			protocol.ErrStorage,
			"Failed to persist message",
		)
	}

	id := partition.ID
	messageOffset := record.Offset

	return protocol.Response{
		Type:      protocol.Produce,
		Status:    protocol.StatusSuccess,
		Topic:     t.Name,
		Partition: &id,
		Offset:    &messageOffset,
	}
}

func (b *Broker) handleFetch(req protocol.Request) protocol.Response {
	b.mu.RLock()
	defer b.mu.RUnlock()

	t, err := b.topics.GetTopic(req.Topic)
	if err != nil {
		return protocol.NewErrorResponse(
			req.Type,
			protocol.ErrTopicNotFound,
			"Topic does not exist",
		)
	}

	partition, err := t.GetPartition(*req.Partition)
	if err != nil {
		return protocol.NewErrorResponse(
			req.Type,
			protocol.ErrPartitionNotFound,
			"Partition does not exist",
		)
	}

	records, err := b.storage.Read(
		t.Name,
		partition.ID,
		*req.Offset,
		*req.Limit,
	)

	if err != nil {
		if errors.Is(err, storage.ErrInvalidOffset) {
			return protocol.NewErrorResponse(
				req.Type,
				protocol.ErrOffsetOutOfRange,
				"Requested offset is out of range",
			)
		}

		return protocol.NewErrorResponse(
			req.Type,
			protocol.ErrStorage,
			"Failed to read messages",
		)
	}

	messages := make([]protocol.Message, 0, len(records))

	for _, record := range records {
		messages = append(messages, protocol.Message{
			Offset:    record.Offset,
			Message:   record.Message,
			Timestamp: record.Timestamp,
		})
	}

	id := partition.ID

	for {
		nextOffset, err := offset.AdvanceOffset(
			*req.Offset,
			len(messages),
		)

		if err != nil {
			return protocol.NewErrorResponse(
				req.Type,
				protocol.ErrOffsetOutOfRange,
				err.Error(),
			)
		}

		response := protocol.Response{
			Type:       protocol.Fetch,
			Status:     protocol.StatusSuccess,
			Topic:      t.Name,
			Partition:  &id,
			Messages:   &messages,
			NextOffset: &nextOffset,
		}

		data, err := protocol.EncodeResponse(response)

		if err != nil {
			return protocol.NewErrorResponse(
				req.Type,
				protocol.ErrStorage,
				"Failed to encode response",
			)
		}

		if len(data) <= protocol.MaxFrameSize {
			return response
		}

		if len(messages) <= 1 {
			return protocol.NewErrorResponse(
				req.Type,
				protocol.ErrStorage,
				"Response exceeds maximum frame size",
			)
		}

		messages = messages[:len(messages)-1]
	}
}
