
# Persistent Storage - Task 7

## Overview

The storage module provides durable, disk-based message
storage for the Message Queue Broker.

## Features

- Append-only log files.
- Separate log file for each partition.
- Sequential offsets starting from zero.
- Message persistence across restarts.
- Message retrieval using offsets.
- Message replay without deletion.
- Thread-safe storage operations.
- Corrupted and incomplete log detection.
- UTC timestamps.
- Disk synchronization before successful append.

## Storage Structure

    data/
      orders/
        partition-0.log
        partition-1.log
        partition-2.log

Each partition has an independent log file.

## Record Format

Messages are stored using JSON Lines.

Example:

    {"offset":0,"message":"Order 101","timestamp":"2026-12-08T10:00:00Z"}

## Public Functions

| Function | Responsibility |
|---|---|
| NewStorage | Initialize the storage directory |
| CreatePartition | Create a partition log file |
| Append | Persist a message and assign its offset |
| Read | Retrieve messages using offset and limit |
| NextOffset | Return the next available offset |

## Durability

The Append function uses file.Sync() before returning
success. The broker must send an ACK only after a
successful append.

## Concurrency

A mutex protects storage operations within a single
Storage instance and prevents concurrent offset conflicts.

## Testing

    go test -v ./internal/storage
    go test -race ./internal/storage

## Current Limitations

- Each append and read scans the entire partition log.
- Storage operations share a single mutex.
- Multiple storage instances must not write to the same
  directory concurrently.
- Automatic crash recovery is implemented and tested.
- End-to-end broker integration completed and tested.

