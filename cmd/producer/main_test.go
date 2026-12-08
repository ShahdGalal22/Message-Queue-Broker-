package main

import (
	"bufio"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/ShahdGalal22/Message-Queue-Broker-/internal/broker"
	"github.com/ShahdGalal22/Message-Queue-Broker-/internal/protocol"
)

func startMockBroker(t *testing.T) string {
	t.Helper()

	b, err := broker.NewBroker(t.TempDir())
	if err != nil {
		t.Fatal(err)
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

	return ln.Addr().String()
}

func newTestProducer(t *testing.T) *Producer {
	t.Helper()

	addr := startMockBroker(t)

	p, err := NewProducer(addr)
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() {
		p.Close()
	})

	return p
}

func TestProducerConnection(t *testing.T) {
	p := newTestProducer(t)

	if p.conn == nil {
		t.Fatal("Connection was not established")
	}
}

func TestProducerCreateTopic(t *testing.T) {
	p := newTestProducer(t)

	res, err := p.CreateTopic("orders", 3)

	if err != nil {
		t.Fatal(err)
	}

	if res.Status != protocol.StatusSuccess ||
		res.Partitions == nil ||
		*res.Partitions != 3 {
		t.Fatalf("Unexpected response: %+v", res)
	}
}

func TestProducerSendMessage(t *testing.T) {
	p := newTestProducer(t)

	res, err := p.CreateTopic("orders", 1)
	if err != nil || res.Status != protocol.StatusSuccess {
		t.Fatal("Topic creation failed")
	}

	res, err = p.Produce("orders", "Order 101")

	if err != nil {
		t.Fatal(err)
	}

	if res.Status != protocol.StatusSuccess ||
		res.Partition == nil ||
		*res.Partition != 0 ||
		res.Offset == nil ||
		*res.Offset != 0 {
		t.Fatalf("Invalid ACK: %+v", res)
	}
}

func TestProducerMultipleMessages(t *testing.T) {
	p := newTestProducer(t)

	res, err := p.CreateTopic("orders", 3)
	if err != nil || res.Status != protocol.StatusSuccess {
		t.Fatal("Topic creation failed")
	}

	for i := 0; i < 9; i++ {
		res, err := p.Produce(
			"orders",
			fmt.Sprintf("Message %d", i),
		)

		if err != nil {
			t.Fatal(err)
		}

		if res.Status != protocol.StatusSuccess ||
			res.Partition == nil ||
			*res.Partition != i%3 ||
			res.Offset == nil ||
			*res.Offset != int64(i/3) {
			t.Fatalf("Unexpected ACK: %+v", res)
		}
	}
}

func TestProducerMissingTopic(t *testing.T) {
	p := newTestProducer(t)

	res, err := p.Produce("missing", "Hello")

	if err != nil {
		t.Fatal(err)
	}

	if res.Status != protocol.StatusError ||
		res.ErrorCode != protocol.ErrTopicNotFound {
		t.Fatalf("Unexpected response: %+v", res)
	}
}

func TestProducerEmptyMessage(t *testing.T) {
	p := newTestProducer(t)

	_, err := p.Produce("orders", "")

	if err == nil {
		t.Fatal("Empty message should be rejected")
	}
}

func TestProducerDuplicateTopic(t *testing.T) {
	p := newTestProducer(t)

	res, err := p.CreateTopic("orders", 3)

	if err != nil || res.Status != protocol.StatusSuccess {
		t.Fatal("Topic creation failed")
	}

	res, err = p.CreateTopic("orders", 3)

	if err != nil {
		t.Fatal(err)
	}

	if res.ErrorCode != protocol.ErrTopicAlreadyExists {
		t.Fatalf("Unexpected response: %+v", res)
	}
}

func TestProducerDisconnected(t *testing.T) {
	p := newTestProducer(t)

	p.Close()

	_, err := p.Produce("orders", "Hello")

	if err == nil {
		t.Fatal("Expected connection error")
	}
}
