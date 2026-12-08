# Topics and Partitions - Task 6

## Overview

This module manages topics and partitions within the
Message Queue Broker.

## Features

- Topic creation and validation.
- Configurable partition count.
- Unique partition IDs.
- Case-insensitive topic lookup.
- Duplicate topic detection.
- Round Robin partition selection.
- Thread-safe topic management.

## Round Robin Algorithm

Messages are distributed across partitions in sequence.

Example with three partitions:

    Message 1 -> Partition 0
    Message 2 -> Partition 1
    Message 3 -> Partition 2
    Message 4 -> Partition 0

## Synchronization

- Mutex protects Round Robin partition selection.
- RWMutex protects the topic manager.

## Testing

    go test -v ./internal/topic
    go test -race ./internal/topic

## Current Limitations

- Partition count is fixed after topic creation.
- Round Robin position resets after broker restart.
- Distributed partition replication is not supported.

## Status

Implemented, integrated, and tested successfully.
