package network

import (
	"bufio"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/ShahdGalal22/Message-Queue-Broker-/internal/broker"
	"github.com/ShahdGalal22/Message-Queue-Broker-/internal/protocol"
)

func startTestServer(t *testing.T) string {
	t.Helper()

	b, err := broker.NewBroker(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	s := NewServer("127.0.0.1:0", b)

	ln, err := net.Listen("tcp", s.addr)
	if err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	done := make(chan struct{})

	go func() {
		defer close(done)

		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}

			wg.Add(1)

			go func(c net.Conn) {
				defer wg.Done()
				s.handleConn(c)
			}(conn)
		}
	}()

	t.Cleanup(func() {
		ln.Close()
		<-done
		wg.Wait()
	})

	return ln.Addr().String()
}

func connectClient(t *testing.T, addr string) net.Conn {
	t.Helper()

	conn, err := net.DialTimeout(
		"tcp", addr, 5*time.Second,
	)

	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() {
		conn.Close()
	})

	return conn
}

func exchange(
	conn net.Conn,
	reader *bufio.Reader,
	request string,
) (protocol.Response, error) {

	var response protocol.Response

	if err := conn.SetDeadline(
		time.Now().Add(10 * time.Second),
	); err != nil {
		return response, err
	}

	frame, err := protocol.EncodeFrame([]byte(request))
	if err != nil {
		return response, err
	}

	for len(frame) > 0 {
		n, err := conn.Write(frame)
		if err != nil {
			return response, err
		}
		if n == 0 {
			return response, fmt.Errorf("empty write")
		}
		frame = frame[n:]
	}

	data, err := protocol.ReadFrame(reader)
	if err != nil {
		return response, err
	}

	return protocol.DecodeResponse(data)
}

func request(
	t *testing.T,
	conn net.Conn,
	reader *bufio.Reader,
	data string,
) protocol.Response {
	t.Helper()

	res, err := exchange(conn, reader, data)

	if err != nil {
		t.Fatal(err)
	}

	return res
}

func TestTCPCreateProduceFetch(t *testing.T) {
	addr := startTestServer(t)

	conn := connectClient(t, addr)
	reader := bufio.NewReader(conn)

	res := request(t, conn, reader,
		`{"type":"CREATE_TOPIC","topic":"orders","partitions":3}`)

	if res.Status != protocol.StatusSuccess {
		t.Fatal(res.Error)
	}

	res = request(t, conn, reader,
		`{"type":"PRODUCE","topic":"orders","message":"Order 101"}`)

	if res.Status != protocol.StatusSuccess ||
		res.Partition == nil ||
		*res.Partition != 0 ||
		res.Offset == nil ||
		*res.Offset != 0 {
		t.Fatalf("Produce failed: %+v", res)
	}

	res = request(t, conn, reader,
		`{"type":"FETCH","topic":"orders","partition":0,"offset":0,"limit":10}`)

	if res.Status != protocol.StatusSuccess ||
		res.Messages == nil ||
		len(*res.Messages) != 1 {
		t.Fatalf("Fetch failed: %+v", res)
	}

	if (*res.Messages)[0].Message != "Order 101" {
		t.Fatal("Incorrect message")
	}

	if res.NextOffset == nil || *res.NextOffset != 1 {
		t.Fatal("Incorrect next offset")
	}
}

func TestTCPInvalidJSON(t *testing.T) {
	addr := startTestServer(t)

	conn := connectClient(t, addr)
	reader := bufio.NewReader(conn)

	res := request(t, conn, reader, `{"invalid"`)

	if res.ErrorCode != protocol.ErrInvalidJSON {
		t.Fatalf("Unexpected response: %+v", res)
	}

	// Verify that the connection remains usable.
	res = request(t, conn, reader,
		`{"type":"CREATE_TOPIC","topic":"orders","partitions":1}`)

	if res.Status != protocol.StatusSuccess {
		t.Fatal("Connection failed after invalid JSON")
	}
}

func TestTCPInvalidRequest(t *testing.T) {
	addr := startTestServer(t)

	conn := connectClient(t, addr)
	reader := bufio.NewReader(conn)

	res := request(t, conn, reader,
		`{"type":"PRODUCE","topic":"orders"}`)

	if res.ErrorCode != protocol.ErrInvalidRequest {
		t.Fatalf("Unexpected response: %+v", res)
	}
}

func TestTCPUnknownOperation(t *testing.T) {
	addr := startTestServer(t)

	conn := connectClient(t, addr)
	reader := bufio.NewReader(conn)

	res := request(t, conn, reader,
		`{"type":"UNKNOWN","topic":"orders"}`)

	if res.ErrorCode != protocol.ErrUnknownType {
		t.Fatalf("Unexpected response: %+v", res)
	}
}

func TestTCPMultipleClients(t *testing.T) {
	addr := startTestServer(t)

	admin := connectClient(t, addr)
	reader := bufio.NewReader(admin)

	res := request(t, admin, reader,
		`{"type":"CREATE_TOPIC","topic":"orders","partitions":1}`)

	if res.Status != protocol.StatusSuccess {
		t.Fatal(res.Error)
	}

	const total = 20

	var wg sync.WaitGroup
	results := make(chan error, total)

	for i := 0; i < total; i++ {
		wg.Add(1)

		go func(id int) {
			defer wg.Done()

			conn, err := net.DialTimeout(
				"tcp", addr, 5*time.Second,
			)

			if err != nil {
				results <- err
				return
			}

			defer conn.Close()

			data := fmt.Sprintf(
				`{"type":"PRODUCE","topic":"orders","message":"Message %d"}`,
				id,
			)

			res, err := exchange(
				conn,
				bufio.NewReader(conn),
				data,
			)

			if err != nil {
				results <- err
				return
			}

			if res.Status != protocol.StatusSuccess {
				results <- fmt.Errorf(
					"produce failed: %s", res.Error,
				)
				return
			}

			results <- nil
		}(i)
	}

	wg.Wait()
	close(results)

	for err := range results {
		if err != nil {
			t.Fatal(err)
		}
	}

	res = request(t, admin, reader,
		`{"type":"FETCH","topic":"orders","partition":0,"offset":0,"limit":100}`)

	if res.Status != protocol.StatusSuccess ||
		res.Messages == nil ||
		len(*res.Messages) != total {
		t.Fatal("Messages were lost")
	}

	for i, message := range *res.Messages {
		if message.Offset != int64(i) {
			t.Fatal("Incorrect offset sequence")
		}
	}
}
