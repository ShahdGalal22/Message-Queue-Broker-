package main

import (
	"bufio"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"strings"
	"time"

	"github.com/ShahdGalal22/Message-Queue-Broker-/internal/protocol"
)

type Producer struct {
	conn   net.Conn
	reader *bufio.Reader
}

func NewProducer(addr string) (*Producer, error) {
	conn, err := net.DialTimeout(
		"tcp", addr, 5*time.Second,
	)

	if err != nil {
		return nil, err
	}

	return &Producer{
		conn:   conn,
		reader: bufio.NewReader(conn),
	}, nil
}

func (p *Producer) Close() error {
	return p.conn.Close()
}

func (p *Producer) SendRequest(
	req protocol.Request,
) (protocol.Response, error) {

	var response protocol.Response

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

	if err := p.conn.SetDeadline(
		time.Now().Add(30 * time.Second),
	); err != nil {
		return response, err
	}

	for len(frame) > 0 {
		n, err := p.conn.Write(frame)

		if err != nil {
			return response, err
		}

		if n == 0 {
			return response, io.ErrShortWrite
		}

		frame = frame[n:]
	}

	data, err = protocol.ReadFrame(p.reader)
	if err != nil {
		return response, err
	}

	response, err = protocol.DecodeResponse(data)
	if err != nil {
		return response, err
	}

	if response.Type != req.Type {
		return response, fmt.Errorf("unexpected response type")
	}

	return response, nil
}

func (p *Producer) CreateTopic(
	topic string,
	partitions int,
) (protocol.Response, error) {

	return p.SendRequest(protocol.Request{
		Type:       protocol.CreateTopic,
		Topic:      topic,
		Partitions: &partitions,
	})
}

func (p *Producer) Produce(
	topic string,
	message string,
) (protocol.Response, error) {

	return p.SendRequest(protocol.Request{
		Type:    protocol.Produce,
		Topic:   topic,
		Message: &message,
	})
}

func printResponse(res protocol.Response) {
	if res.Status == protocol.StatusError {
		fmt.Printf(
			"ERROR [%s]: %s\n",
			res.ErrorCode,
			res.Error,
		)
		return
	}

	switch res.Type {
	case protocol.CreateTopic:
		if res.Partitions == nil {
			fmt.Println("Invalid broker response")
			return
		}

		fmt.Printf(
			"Topic created: %s (%d partitions)\n",
			res.Topic,
			*res.Partitions,
		)

	case protocol.Produce:
		if res.Partition == nil || res.Offset == nil {
			fmt.Println("Invalid broker response")
			return
		}

		fmt.Printf(
			"ACK | Topic: %s | Partition: %d | Offset: %d\n",
			res.Topic,
			*res.Partition,
			*res.Offset,
		)
	}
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
		"Target topic",
	)

	partitions := flag.Int(
		"partitions",
		3,
		"Number of partitions",
	)

	create := flag.Bool(
		"create",
		false,
		"Create topic before producing",
	)

	message := flag.String(
		"message",
		"",
		"Send a single message",
	)

	flag.Parse()

	producer, err := NewProducer(*addr)
	if err != nil {
		log.Fatal("Connection failed:", err)
	}

	defer producer.Close()

	fmt.Println("Connected to broker:", *addr)

	if *create {
		res, err := producer.CreateTopic(
			*topic,
			*partitions,
		)

		if err != nil {
			log.Fatal(err)
		}

		printResponse(res)

		if res.Status == protocol.StatusError &&
			res.ErrorCode != protocol.ErrTopicAlreadyExists {
			return
		}
	}

	if *message != "" {
		res, err := producer.Produce(
			*topic,
			*message,
		)

		if err != nil {
			log.Fatal(err)
		}

		printResponse(res)
		return
	}

	fmt.Println("Producer started")
	fmt.Println("Topic:", *topic)
	fmt.Println("Type a message or /exit to quit")

	scanner := bufio.NewScanner(os.Stdin)

	scanner.Buffer(
		make([]byte, 4096),
		protocol.MaxMessageSize+2,
	)

	for {
		fmt.Print("> ")

		if !scanner.Scan() {
			break
		}

		text := scanner.Text()

		if strings.TrimSpace(text) == "/exit" {
			break
		}

		if strings.TrimSpace(text) == "" {
			continue
		}

		res, err := producer.Produce(*topic, text)

		if err != nil {
			log.Println("Produce failed:", err)
			return
		}

		printResponse(res)
	}

	if err := scanner.Err(); err != nil {
		log.Println("Input error:", err)
	}

	fmt.Println("Producer disconnected")
}
