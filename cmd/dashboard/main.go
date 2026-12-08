package main

import (
	"bufio"
	"embed"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"log"
	"net"
	"net/http"
	"time"

	"github.com/ShahdGalal22/Message-Queue-Broker-/internal/protocol"
)

//go:embed web/*
var webFiles embed.FS

func sendRequest(addr string, req protocol.Request) (protocol.Response, error) {
	var response protocol.Response

	if err := protocol.ValidateRequest(req); err != nil {
		return response, err
	}

	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		return response, err
	}
	defer conn.Close()

	if err := conn.SetDeadline(time.Now().Add(30 * time.Second)); err != nil {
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

	for len(frame) > 0 {
		n, err := conn.Write(frame)
		if err != nil {
			return response, err
		}
		if n == 0 {
			return response, io.ErrShortWrite
		}
		frame = frame[n:]
	}

	reader := bufio.NewReader(conn)

	data, err = protocol.ReadFrame(reader)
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

func writeJSON(w http.ResponseWriter, status int, data any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(data)
}

func main() {
	brokerAddr := flag.String(
		"broker",
		"127.0.0.1:9092",
		"Broker TCP address",
	)

	httpAddr := flag.String(
		"addr",
		"127.0.0.1:8080",
		"Dashboard HTTP address",
	)

	flag.Parse()

	mux := http.NewServeMux()

	mux.HandleFunc("/api/status", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}

		conn, err := net.DialTimeout(
			"tcp",
			*brokerAddr,
			2*time.Second,
		)

		connected := err == nil

		if connected {
			conn.Close()
		}

		writeJSON(w, http.StatusOK, map[string]any{
			"connected": connected,
			"broker":    *brokerAddr,
		})
	})

	mux.HandleFunc("/api/request", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}

		r.Body = http.MaxBytesReader(
			w,
			r.Body,
			int64(protocol.MaxFrameSize),
		)
		defer r.Body.Close()

		data, err := io.ReadAll(r.Body)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{
				"status": "error",
				"error":  "Invalid request body",
			})
			return
		}

		req, err := protocol.DecodeRequest(data)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{
				"status": "error",
				"error":  err.Error(),
			})
			return
		}

		response, err := sendRequest(*brokerAddr, req)
		if err != nil {
			writeJSON(w, http.StatusBadGateway, map[string]string{
				"status": "error",
				"error":  err.Error(),
			})
			return
		}

		writeJSON(w, http.StatusOK, response)
	})

	staticFiles, err := fs.Sub(webFiles, "web")
	if err != nil {
		log.Fatal(err)
	}

	mux.Handle("/", http.FileServer(http.FS(staticFiles)))

	server := &http.Server{
		Addr:              *httpAddr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      40 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	log.Println("Dashboard running at http://" + *httpAddr)
	log.Println("Broker address:", *brokerAddr)

	log.Fatal(server.ListenAndServe())
}
