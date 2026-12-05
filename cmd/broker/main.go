package main

import (
	"log"

	"github.com/ShahdGalal22/Message-Queue-Broker-/internal/network"
)

func main() {
	srv := network.NewServer(":9092")
	if err := srv.Start(); err != nil {
		log.Fatal(err)
	}
}
