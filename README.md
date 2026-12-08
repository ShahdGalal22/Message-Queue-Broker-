# Message Queue Broker (Mini Kafka)

## Overview

A lightweight Kafka-inspired message queue broker developed
in Go for the System Programming course.

## Features

- TCP client-server communication.
- JSON-based communication protocol.
- Multiple producers and consumers.
- Topics and partitions.
- Round Robin message distribution.
- Persistent append-only logs.
- Offset management and message replay.
- Automatic recovery after broker restart.
- Concurrent request handling.
- Mutex-based synchronization.

## Technologies

- Go
- TCP Sockets
- JSON
- Goroutines
- Mutexes
- WaitGroups
- File System
- Git and GitHub
- GitHub Actions

## Architecture

    Producer --> TCP Broker --> Persistent Storage
                      |
                      v
                Consumer (Pull)

## Running the Project

### Requirements

- Go installed.
- Windows PowerShell.

### Start the Broker

    go run ./cmd/broker

### Start the Producer

    go run ./cmd/producer -topic orders -create -partitions 3

Type messages and press Enter.
Type /exit to disconnect.

### Start the Consumer

    go run ./cmd/consumer -topic orders -partition 0 -offset 0

### Continuous Polling

    go run ./cmd/consumer -topic orders -partition 0 -offset 0 -follow

### Message Replay

    go run ./cmd/consumer -topic orders -partition 0 -offset 0

Messages remain in storage after consumption.

## Testing

    go build ./...
    go vet ./...
    go test -v ./...
    go test -count=1 -race ./...

## Stress Testing Results

| Metric | Result |
|---|---|
| Concurrent producers | 10 |
| Concurrent consumers | 4 |
| Total messages | 1000 |
| Acknowledged messages | 1000 |
| Received messages | 1000 |
| Observed message loss | 0% |
| Duplicate offsets | 0 |
| Race detection | Passed |
| Throughput with race detector | 87.26 messages/sec |
| Average produce latency | 8.75 ms |
| Maximum produce latency | 19.21 ms |
| Process crash recovery | Passed |

Performance measurements are from local broker-core tests.
Results may vary depending on hardware and workload.

## Current Limitations

- Storage operations use a shared mutex.
- Append and read operations scan partition logs.
- Consumer offsets are tracked in memory.
- Consumers read one partition at a time.
- No authentication or TLS encryption.
- No distributed replication.
- Power-loss durability has not been verified.

## Project Status

All nine development tasks have been implemented,
integrated, and tested.

Developed as an academic System Programming project.
