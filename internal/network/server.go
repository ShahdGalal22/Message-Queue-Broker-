package network

import (
	"bufio"
	"errors"
	"io"
	"log"
	"net"
	"time"

	"github.com/ShahdGalal22/Message-Queue-Broker-/internal/broker"
	"github.com/ShahdGalal22/Message-Queue-Broker-/internal/protocol"
)

type Server struct {
	addr     string
	listener net.Listener
	broker   *broker.Broker
}

func NewServer(addr string, b *broker.Broker) *Server {
	return &Server{
		addr:   addr,
		broker: b,
	}
}

func (s *Server) Start() error {
	ln, err := net.Listen("tcp", s.addr)
	if err != nil {
		return err
	}

	s.listener = ln
	defer ln.Close()

	log.Println("Broker listening on", ln.Addr())

	for {
		conn, err := ln.Accept()
		if err != nil {
			return err
		}

		go s.handleConn(conn)
	}
}

func (s *Server) handleConn(conn net.Conn) {
	defer conn.Close()

	log.Println("Client connected:", conn.RemoteAddr())

	defer log.Println(
		"Client disconnected:",
		conn.RemoteAddr(),
	)

	reader := bufio.NewReader(conn)

	for {
		data, err := protocol.ReadFrame(reader)

		if err != nil {
			if !errors.Is(err, io.EOF) {
				log.Println("Read error:", err)
			}
			return
		}

		request, err := protocol.DecodeRequest(data)

		var response protocol.Response

		if err != nil {
			var protocolErr *protocol.ProtocolError

			if errors.As(err, &protocolErr) {
				response = protocol.NewErrorResponse(
					request.Type,
					protocolErr.Code,
					protocolErr.Message,
				)
			} else {
				response = protocol.NewErrorResponse(
					request.Type,
					protocol.ErrInvalidRequest,
					err.Error(),
				)
			}
		} else {
			response = s.broker.HandleRequest(request)
		}

		if err := sendResponse(conn, response); err != nil {
			log.Println("Write error:", err)
			return
		}
	}
}

func sendResponse(conn net.Conn, response protocol.Response) error {
	data, err := protocol.EncodeResponse(response)
	if err != nil {
		return err
	}

	frame, err := protocol.EncodeFrame(data)
	if err != nil {
		return err
	}

	if err := conn.SetWriteDeadline(
		time.Now().Add(30 * time.Second),
	); err != nil {
		return err
	}

	for len(frame) > 0 {
		n, err := conn.Write(frame)

		if err != nil {
			return err
		}

		if n == 0 {
			return io.ErrShortWrite
		}

		frame = frame[n:]
	}

	return nil
}
