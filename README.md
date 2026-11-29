# Message Queue Broker (Mini Kafka)

A lightweight message queue broker built from scratch in Go
for a university System Programming project.

## Project Overview

The system allows producers to publish messages to topics
and consumers to retrieve messages from the broker.

Messages are stored persistently on disk and organized into
topics and partitions, with support for offsets, replay,
recovery, and concurrent client connections.

## Technologies

- Go (Golang)
- Go Standard Library
- TCP Sockets
- JSON Communication Protocol
- File System and Persistent Storage
- Goroutines and Mutexes
- Git and GitHub
- GitHub Actions

## System Architecture

Producer --> Broker --> Consumer

The broker handles networking, request processing,
topic management, message storage, and message retrieval.

## Developer Tasks

| Developer | Task | Location |
|---|---|---|
| Dev 1 | TCP Server & Networking | internal/network/ |
| Dev 2 | Communication Protocol & Validation | internal/protocol/ |
| Dev 3 | Broker Core | internal/broker/ |
| Dev 4 | Producer Client | cmd/producer/ |
| Dev 5 | Consumer Client | cmd/consumer/ |
| Dev 6 | Topics & Partitions | internal/topic/ |
| Dev 7 | Persistent Storage | internal/storage/ |
| Dev 8 | Offsets, Replay & Recovery | internal/offset/ and internal/recovery/ |
| Dev 9 | Concurrency & Synchronization | Shared packages and tests/ |

## Project Structure

```text
Message-Queue-Broker/
├── cmd/
│   ├── broker/
│   ├── producer/
│   └── consumer/
├── internal/
│   ├── network/
│   ├── protocol/
│   ├── broker/
│   ├── topic/
│   ├── storage/
│   ├── offset/
│   └── recovery/
├── tests/
├── docs/
├── .github/workflows/
├── .gitignore
├── go.mod
└── README.md
```

## Requirements

- Go 1.27.4 or a compatible newer version
- Git

## Running the Project

After implementation, run each program in a separate terminal.

### Broker

```bash
go run ./cmd/broker
```

### Producer

```bash
go run ./cmd/producer
```

### Consumer

```bash
go run ./cmd/consumer
```

## Building and Testing

```bash
go build ./...
go vet ./...
go test ./...
go test -race ./...
```

## Contribution Guidelines

- Work on your assigned feature branch.
- Implement and test your assigned module.
- Coordinate shared interfaces with other developers.
- Open a pull request to the develop branch.
- Resolve errors before merging.
- Do not push directly to the main branch.

## Project Status

Under Development - Initial Project Setup
