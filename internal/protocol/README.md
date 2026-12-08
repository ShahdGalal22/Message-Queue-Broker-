# Communication Protocol

## 1. Overview

The Message Queue Broker uses a custom application-layer
protocol over TCP.

Requests and responses are encoded using JSON and separated
by a newline character (`\n`).

The protocol is implemented using the Go standard library
without external dependencies.

## 2. Supported Operations

| Operation | Description |
|---|---|
| CREATE_TOPIC | Create a topic with a specified number of partitions. |
| PRODUCE | Publish a message to a topic. |
| FETCH | Retrieve messages from a specific partition and offset. |

## 3. Request and Response Examples

### CREATE_TOPIC

Request:

```json
{"type":"CREATE_TOPIC","topic":"orders","partitions":3}
```

Success response:

```json
{"type":"CREATE_TOPIC","status":"success","topic":"orders","partitions":3}
```

### PRODUCE

Request:

```json
{"type":"PRODUCE","topic":"orders","message":"Order 101"}
```

Success response:

```json
{"type":"PRODUCE","status":"success","topic":"orders","partition":1,"offset":4}
```

The broker assigns the partition and offset.

A successful response must only be sent after the message
has been successfully persisted.

### FETCH

Request:

```json
{"type":"FETCH","topic":"orders","partition":1,"offset":4,"limit":5}
```

Success response:

```json
{"type":"FETCH","status":"success","topic":"orders","partition":1,"messages":[{"offset":4,"message":"Order 101","timestamp":"2026-11-29T02:54:00Z"}],"next_offset":5}
```

Empty response:

```json
{"type":"FETCH","status":"success","topic":"orders","partition":1,"messages":[],"next_offset":5}
```

Fetching messages does not delete them.
Consumers can replay messages by requesting an earlier offset.

## 4. Error Responses

Example:

```json
{"type":"FETCH","status":"error","error_code":"TOPIC_NOT_FOUND","error":"Topic does not exist"}
```

| Error Code | Description |
|---|---|
| INVALID_JSON | Invalid JSON syntax. |
| INVALID_REQUEST | Missing, unexpected, or invalid request fields. |
| UNKNOWN_TYPE | Unsupported operation. |
| TOPIC_NOT_FOUND | Topic does not exist. |
| TOPIC_ALREADY_EXISTS | Topic already exists. |
| PARTITION_NOT_FOUND | Partition does not exist. |
| OFFSET_OUT_OF_RANGE | Requested offset is outside the valid range. |
| STORAGE_ERROR | Persistent storage operation failed. |

The protocol handles request format and validation errors.
The broker handles topic, partition, offset, and storage errors.

## 5. Validation Rules

| Field | Rule |
|---|---|
| Topic name | 1â€“64 ASCII letters, digits, underscores, or hyphens. |
| Partitions | 1â€“100. |
| Partition ID | Non-negative integer. |
| Offset | Non-negative integer. |
| Message | Non-empty, maximum 1 MiB. |
| Fetch limit | 1â€“100 messages. |
| Frame size | Maximum 8 MiB, excluding the newline delimiter. |

Additional rules:

- Required fields must be provided.
- Unknown fields are rejected.
- Duplicate JSON keys are rejected in requests.
- Null request fields are rejected.
- Reserved Windows file names are rejected.
- Partition IDs and offsets start at zero.

## 6. TCP Message Framing

Each JSON message must end with a newline character.

The framing layer supports:

- Multiple messages over the same TCP connection.
- Fragmented messages.
- Maximum frame size enforcement.
- Empty frame detection.
- Incomplete frame detection.
- Invalid delimiter detection.

A persistent buffered reader must be maintained for each
TCP connection.

Connections should be closed after oversized or incomplete
frame errors.

## 7. Public Functions

| Function | Purpose |
|---|---|
| EncodeRequest | Convert a Request into JSON bytes. |
| DecodeRequest | Decode and validate a JSON request. |
| EncodeResponse | Convert a Response into JSON bytes. |
| DecodeResponse | Decode and perform basic response validation. |
| ValidateRequest | Validate a Request structure. |
| EncodeFrame | Append the TCP newline delimiter. |
| ReadFrame | Read one complete frame from a buffered reader. |
| NewProtocolError | Create a structured protocol error. |
| NewErrorResponse | Create an error response. |

## 8. Package Usage

Import the protocol package:

```go
import "github.com/ShahdGalal22/Message-Queue-Broker-/internal/protocol"
```

### Encoding a Request

```go
message := "Order 101"

request := protocol.Request{
    Type:    protocol.Produce,
    Topic:   "orders",
    Message: &message,
}

data, err := protocol.EncodeRequest(request)
if err != nil {
    return err
}

frame, err := protocol.EncodeFrame(data)
if err != nil {
    return err
}

// Send the complete frame through the TCP connection.
```

### Reading a Request

```go
reader := bufio.NewReader(conn)

// Reuse this reader for the lifetime of the connection.
data, err := protocol.ReadFrame(reader)
if err != nil {
    return err
}

request, err := protocol.DecodeRequest(data)
if err != nil {
    return err
}

// Forward the validated request to the broker.
```

### Creating an Error Response

```go
response := protocol.NewErrorResponse(
    protocol.Fetch,
    protocol.ErrTopicNotFound,
    "Topic does not exist",
)
```

## 9. Integration Requirements

### TCP Server

- Use ReadFrame and EncodeFrame.
- Maintain one buffered reader per connection.
- Handle connection and framing errors.
- Ensure complete frame transmission.

### Broker Core

- Route requests according to their operation type.
- Generate appropriate success and error responses.
- Assign partitions and offsets to produced messages.
- Acknowledge messages only after successful persistence.
- Generate timestamps in UTC using RFC3339.
- Keep encoded FETCH responses within MaxFrameSize.

### Producer

- Encode PRODUCE requests.
- Send framed requests through TCP.
- Decode broker responses.
- Check the response status before reporting success.

### Consumer

- Encode FETCH requests.
- Decode returned messages.
- Update its offset after successful message processing.
- Support replay using earlier offsets.
- Handle empty responses and broker errors.

### Topics and Storage

- Enforce consistent topic naming across platforms.
- Prevent case-insensitive directory name collisions on Windows.
- Maintain independent offsets for each partition.

## 10. Testing

Run protocol tests:

```bash
go test -v ./internal/protocol/...
```

Run all project tests:

```bash
go test -count=1 ./...
```

Run race detection:

```bash
go test -race -count=1 ./...
```

Run static analysis:

```bash
go vet ./...
```

## 11. Implementation Status

- Protocol design: Completed
- Request and response structures: Completed
- JSON encoding and decoding: Completed
- Request validation: Completed
- Basic response validation: Completed
- Error handling: Completed
- TCP framing: Completed
- Unit testing: 56 test cases passed
- Race detection: Passed for current tests
- Integration testing: Passed

The protocol is ready for integration with the other
project components, subject to team review.

## 12. Current Limitations

- Response validation checks the basic response structure,
  not every operation-specific field.
- Topic name case-sensitivity policy requires team agreement.
- End-to-end integration testing passed.
