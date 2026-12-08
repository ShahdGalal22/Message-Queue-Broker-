package main

import (
	"flag"
	"log"

	"github.com/ShahdGalal22/Message-Queue-Broker-/internal/broker"
	"github.com/ShahdGalal22/Message-Queue-Broker-/internal/network"
)

func main() {
	addr := flag.String(
		"addr",
		"127.0.0.1:9092",
		"Broker TCP address",
	)

	dataDir := flag.String(
		"data",
		"data",
		"Persistent storage directory",
	)

	flag.Parse()

	b, err := broker.NewBroker(*dataDir)

	if err != nil {
		log.Fatal("Failed to initialize broker:", err)
	}

	srv := network.NewServer(*addr, b)

	if err := srv.Start(); err != nil {
		log.Fatal("Server error:", err)
	}
}
