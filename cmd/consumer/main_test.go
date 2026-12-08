package main

import (
	"bufio"
	"net"
	"testing"
	"time"

	"github.com/ShahdGalal22/Message-Queue-Broker-/internal/broker"
	"github.com/ShahdGalal22/Message-Queue-Broker-/internal/protocol"
)

func newTestConsumer(t *testing.T) *Consumer {
	t.Helper()

	b, err := broker.NewBroker(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	partitions := 1

	res := b.HandleRequest(protocol.Request{
		Type:       protocol.CreateTopic,
		Topic:      "orders",
		Partitions: &partitions,
	})

	if res.Status != protocol.StatusSuccess {
		t.Fatal("Topic creation failed")
	}

	for _, message := range []string{
		"Order 1", "Order 2", "Order 3",
	} {
		res := b.HandleRequest(protocol.Request{
			Type:    protocol.Produce,
			Topic:   "orders",
			Message: &message,
		})

		if res.Status != protocol.StatusSuccess {
			t.Fatal("Message creation failed")
		}
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}

	done := make(chan struct{})

	go func() {
		defer close(done)

		conn, err := ln.Accept()
		if err != nil {
			return
		}

		defer conn.Close()

		reader := bufio.NewReader(conn)

		for {
			data, err := protocol.ReadFrame(reader)
			if err != nil {
				return
			}

			req, err := protocol.DecodeRequest(data)
			if err != nil {
				return
			}

			res := b.HandleRequest(req)

			data, err = protocol.EncodeResponse(res)
			if err != nil {
				return
			}

			frame, err := protocol.EncodeFrame(data)
			if err != nil {
				return
			}

			conn.SetWriteDeadline(
				time.Now().Add(5 * time.Second),
			)

			for len(frame) > 0 {
				n, err := conn.Write(frame)
				if err != nil || n == 0 {
					return
				}

				frame = frame[n:]
			}
		}
	}()

	t.Cleanup(func() {
		ln.Close()
		<-done
	})

	c, err := NewConsumer(ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() {
		c.Close()
	})

	return c
}

func TestConsumerConnection(t *testing.T) {
	c := newTestConsumer(t)

	if c.conn == nil {
		t.Fatal("Connection failed")
	}
}

func TestConsumerFetch(t *testing.T) {
	c := newTestConsumer(t)

	res, err := c.Fetch("orders", 0, 0, 10)
	if err != nil {
		t.Fatal(err)
	}

	if res.Status != protocol.StatusSuccess ||
		res.Messages == nil ||
		len(*res.Messages) != 3 {
		t.Fatal("Expected three messages")
	}

	for i, message := range *res.Messages {
		if message.Offset != int64(i) {
			t.Fatal("Incorrect message ordering")
		}
	}
}

func TestConsumerFetchLimit(t *testing.T) {
	c := newTestConsumer(t)

	res, err := c.Fetch("orders", 0, 0, 2)
	if err != nil {
		t.Fatal(err)
	}

	if res.Messages == nil ||
		len(*res.Messages) != 2 ||
		res.NextOffset == nil ||
		*res.NextOffset != 2 {
		t.Fatal("Incorrect fetch limit")
	}
}

func TestConsumerReplay(t *testing.T) {
	c := newTestConsumer(t)

	for i := 0; i < 2; i++ {
		res, err := c.Fetch("orders", 0, 1, 10)
		if err != nil {
			t.Fatal(err)
		}

		if res.Messages == nil ||
			len(*res.Messages) != 2 ||
			(*res.Messages)[0].Message != "Order 2" ||
			(*res.Messages)[1].Message != "Order 3" {
			t.Fatal("Replay failed")
		}
	}
}

func TestConsumerNextOffset(t *testing.T) {
	c := newTestConsumer(t)

	res, err := c.Fetch("orders", 0, 0, 2)
	if err != nil {
		t.Fatal(err)
	}

	if res.NextOffset == nil ||
		*res.NextOffset != 2 {
		t.Fatal("Incorrect next offset")
	}

	res, err = c.Fetch(
		"orders", 0, *res.NextOffset, 2,
	)

	if err != nil {
		t.Fatal(err)
	}

	if res.Messages == nil ||
		len(*res.Messages) != 1 ||
		(*res.Messages)[0].Message != "Order 3" ||
		res.NextOffset == nil ||
		*res.NextOffset != 3 {
		t.Fatal("Offset tracking failed")
	}
}

func TestConsumerEmptyFetch(t *testing.T) {
	c := newTestConsumer(t)

	res, err := c.Fetch("orders", 0, 3, 10)
	if err != nil {
		t.Fatal(err)
	}

	if res.Status != protocol.StatusSuccess ||
		res.Messages == nil ||
		len(*res.Messages) != 0 ||
		res.NextOffset == nil ||
		*res.NextOffset != 3 {
		t.Fatal("Incorrect empty fetch response")
	}
}

func TestConsumerMissingTopic(t *testing.T) {
	c := newTestConsumer(t)

	res, err := c.Fetch("missing", 0, 0, 10)
	if err != nil {
		t.Fatal(err)
	}

	if res.ErrorCode != protocol.ErrTopicNotFound {
		t.Fatal("Expected TOPIC_NOT_FOUND")
	}
}

func TestConsumerInvalidPartition(t *testing.T) {
	c := newTestConsumer(t)

	res, err := c.Fetch("orders", 5, 0, 10)
	if err != nil {
		t.Fatal(err)
	}

	if res.ErrorCode != protocol.ErrPartitionNotFound {
		t.Fatal("Expected PARTITION_NOT_FOUND")
	}
}

func TestConsumerOffsetOutOfRange(t *testing.T) {
	c := newTestConsumer(t)

	res, err := c.Fetch("orders", 0, 100, 10)
	if err != nil {
		t.Fatal(err)
	}

	if res.ErrorCode != protocol.ErrOffsetOutOfRange {
		t.Fatal("Expected OFFSET_OUT_OF_RANGE")
	}
}

func TestConsumerInvalidOffset(t *testing.T) {
	c := newTestConsumer(t)

	_, err := c.Fetch("orders", 0, -1, 10)

	if err == nil {
		t.Fatal("Negative offset should be rejected")
	}
}

func TestConsumerDisconnected(t *testing.T) {
	c := newTestConsumer(t)

	c.Close()

	_, err := c.Fetch("orders", 0, 0, 10)

	if err == nil {
		t.Fatal("Expected connection error")
	}
}
