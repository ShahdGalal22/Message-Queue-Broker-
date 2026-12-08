package main

import (
	"bufio"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"time"

	"github.com/ShahdGalal22/Message-Queue-Broker-/internal/protocol"
)

type Consumer struct {
	conn   net.Conn
	reader *bufio.Reader
}

func NewConsumer(addr string) (*Consumer, error) {
	conn, err := net.DialTimeout(
		"tcp", addr, 5*time.Second,
	)

	if err != nil {
		return nil, err
	}

	return &Consumer{
		conn:   conn,
		reader: bufio.NewReader(conn),
	}, nil
}

func (c *Consumer) Close() error {
	return c.conn.Close()
}

func (c *Consumer) Fetch(
	topic string,
	partition int,
	offset int64,
	limit int,
) (protocol.Response, error) {

	var response protocol.Response

	req := protocol.Request{
		Type:      protocol.Fetch,
		Topic:     topic,
		Partition: &partition,
		Offset:    &offset,
		Limit:     &limit,
	}

	if err := protocol.ValidateRequest(req); err != nil {
		return response, err
	}

	data, err := protocol.EncodeRequest(req)
	if err != nil {
		return response, err
	}

	frame, err := protocol.EncodeFrame(data)
	if err != nil {
		return response, err
	}

	if err := c.conn.SetDeadline(
		time.Now().Add(30 * time.Second),
	); err != nil {
		return response, err
	}

	for len(frame) > 0 {
		n, err := c.conn.Write(frame)

		if err != nil {
			return response, err
		}

		if n == 0 {
			return response, io.ErrShortWrite
		}

		frame = frame[n:]
	}

	data, err = protocol.ReadFrame(c.reader)
	if err != nil {
		return response, err
	}

	response, err = protocol.DecodeResponse(data)
	if err != nil {
		return response, err
	}

	if response.Type != protocol.Fetch {
		return response, fmt.Errorf(
			"unexpected response type",
		)
	}

	if response.Status == protocol.StatusSuccess {
		if response.Messages == nil ||
			response.NextOffset == nil ||
			response.Partition == nil {
			return response, fmt.Errorf(
				"invalid broker response",
			)
		}

		if *response.Partition != partition {
			return response, fmt.Errorf(
				"unexpected partition",
			)
		}

		messages := *response.Messages

		if len(messages) > limit {
			return response, fmt.Errorf(
				"fetch limit exceeded",
			)
		}

		expectedOffset := offset

		for _, message := range messages {
			if message.Offset != expectedOffset {
				return response, fmt.Errorf(
					"invalid message offset sequence",
				)
			}

			expectedOffset++
		}

		if *response.NextOffset != expectedOffset {
			return response, fmt.Errorf(
				"invalid next offset",
			)
		}
	}

	return response, nil
}

func main() {
	addr := flag.String(
		"addr",
		"127.0.0.1:9092",
		"Broker TCP address",
	)

	topic := flag.String(
		"topic",
		"orders",
		"Topic to consume",
	)

	partition := flag.Int(
		"partition",
		0,
		"Partition to consume",
	)

	startOffset := flag.Int64(
		"offset",
		0,
		"Starting offset",
	)

	limit := flag.Int(
		"limit",
		10,
		"Maximum messages per fetch",
	)

	follow := flag.Bool(
		"follow",
		false,
		"Continuously poll for new messages",
	)

	interval := flag.Duration(
		"interval",
		time.Second,
		"Polling interval",
	)

	flag.Parse()

	if *interval <= 0 {
		log.Fatal("Polling interval must be positive")
	}

	consumer, err := NewConsumer(*addr)

	if err != nil {
		log.Fatal("Connection failed:", err)
	}

	defer consumer.Close()

	fmt.Println("Connected to broker:", *addr)
	fmt.Println("Consumer started")
	fmt.Println("Topic:", *topic)
	fmt.Println("Partition:", *partition)
	fmt.Println("Starting offset:", *startOffset)

	currentOffset := *startOffset

	for {
		res, err := consumer.Fetch(
			*topic,
			*partition,
			currentOffset,
			*limit,
		)

		if err != nil {
			log.Println("Fetch failed:", err)
			return
		}

		if res.Status == protocol.StatusError {
			fmt.Printf(
				"ERROR [%s]: %s\n",
				res.ErrorCode,
				res.Error,
			)

			return
		}

		messages := *res.Messages

		if len(messages) == 0 {
			if !*follow {
				fmt.Println("No more messages")
				break
			}

			time.Sleep(*interval)
			continue
		}

		for _, message := range messages {
			_, err := fmt.Printf(
				"Partition: %d | Offset: %d | Message: %s | Timestamp: %s\n",
				*partition,
				message.Offset,
				message.Message,
				message.Timestamp,
			)

			if err != nil {
				log.Println("Message processing failed:", err)
				return
			}

			currentOffset = message.Offset + 1
		}

		fmt.Println("Next offset:", currentOffset)
	}

	fmt.Println("Consumer disconnected")
}
