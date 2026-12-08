
# Offsets, Replay and Recovery - Task 8

## Features

- Sequential offset management.
- Offset and fetch limit validation.
- Replay from previous offsets.
- Offset overflow protection.
- Topic and partition discovery.
- Recovery of next offsets.
- Incomplete log tail recovery.
- Corrupted log detection.
- Topic manager restoration.

## Recovery Policy

- Preserve valid complete records.
- Remove incomplete trailing records.
- Reject corrupted complete records.
- Restore topics from existing partition logs.
- Restore the next available offset.

## Integration

Recovery must run before the broker starts accepting
client connections.

Offset assignment remains inside the storage module
to prevent concurrent offset conflicts.

## Testing

    go test -v ./internal/offset
    go test -v ./internal/recovery
    go test -race ./...

## Current Limitations

- Topic metadata is not implemented yet.
- Round Robin state resets after restart.
- Recovery must run without concurrent writers.
- Broker process crash testing passed.
- End-to-end integration completed and tested.

