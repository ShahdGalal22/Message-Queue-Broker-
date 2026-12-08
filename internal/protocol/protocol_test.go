package protocol

import (
	"bufio"
	"io"
	"strings"
	"testing"
)

func TestDecodeRequest(t *testing.T) {
	tests := []struct {
		name     string
		input    string
		wantCode string
	}{
		{
			"Valid CREATE_TOPIC",
			`{"type":"CREATE_TOPIC","topic":"orders","partitions":3}`,
			"",
		},
		{
			"Valid PRODUCE",
			`{"type":"PRODUCE","topic":"orders","message":"Order 101"}`,
			"",
		},
		{
			"Valid FETCH",
			`{"type":"FETCH","topic":"orders","partition":0,"offset":0,"limit":5}`,
			"",
		},
		{
			"Invalid JSON",
			`{"type":`,
			ErrInvalidJSON,
		},
		{
			"Missing type",
			`{"topic":"orders"}`,
			ErrInvalidRequest,
		},
		{
			"Unknown type",
			`{"type":"DELETE","topic":"orders"}`,
			ErrUnknownType,
		},
		{
			"Missing topic",
			`{"type":"CREATE_TOPIC","partitions":3}`,
			ErrInvalidRequest,
		},
		{
			"Invalid topic name",
			`{"type":"CREATE_TOPIC","topic":"../orders","partitions":3}`,
			ErrInvalidRequest,
		},
		{
			"Reserved topic name",
			`{"type":"CREATE_TOPIC","topic":"CON","partitions":3}`,
			ErrInvalidRequest,
		},
		{
			"Missing partitions",
			`{"type":"CREATE_TOPIC","topic":"orders"}`,
			ErrInvalidRequest,
		},
		{
			"Zero partitions",
			`{"type":"CREATE_TOPIC","topic":"orders","partitions":0}`,
			ErrInvalidRequest,
		},
		{
			"Negative partitions",
			`{"type":"CREATE_TOPIC","topic":"orders","partitions":-1}`,
			ErrInvalidRequest,
		},
		{
			"Too many partitions",
			`{"type":"CREATE_TOPIC","topic":"orders","partitions":101}`,
			ErrInvalidRequest,
		},
		{
			"Missing message",
			`{"type":"PRODUCE","topic":"orders"}`,
			ErrInvalidRequest,
		},
		{
			"Empty message",
			`{"type":"PRODUCE","topic":"orders","message":""}`,
			ErrInvalidRequest,
		},
		{
			"Missing partition",
			`{"type":"FETCH","topic":"orders","offset":0,"limit":5}`,
			ErrInvalidRequest,
		},
		{
			"Negative partition",
			`{"type":"FETCH","topic":"orders","partition":-1,"offset":0,"limit":5}`,
			ErrInvalidRequest,
		},
		{
			"Missing offset",
			`{"type":"FETCH","topic":"orders","partition":0,"limit":5}`,
			ErrInvalidRequest,
		},
		{
			"Negative offset",
			`{"type":"FETCH","topic":"orders","partition":0,"offset":-1,"limit":5}`,
			ErrInvalidRequest,
		},
		{
			"Missing limit",
			`{"type":"FETCH","topic":"orders","partition":0,"offset":0}`,
			ErrInvalidRequest,
		},
		{
			"Invalid limit",
			`{"type":"FETCH","topic":"orders","partition":0,"offset":0,"limit":0}`,
			ErrInvalidRequest,
		},
		{
			"Limit exceeds maximum",
			`{"type":"FETCH","topic":"orders","partition":0,"offset":0,"limit":101}`,
			ErrInvalidRequest,
		},
		{
			"Wrong field type",
			`{"type":"CREATE_TOPIC","topic":"orders","partitions":"three"}`,
			ErrInvalidRequest,
		},
		{
			"Unexpected field",
			`{"type":"CREATE_TOPIC","topic":"orders","partitions":3,"message":"Hello"}`,
			ErrInvalidRequest,
		},
		{
			"Unknown field",
			`{"type":"CREATE_TOPIC","topic":"orders","partitions":3,"extra":true}`,
			ErrInvalidRequest,
		},
		{
			"Null field",
			`{"type":"CREATE_TOPIC","topic":"orders","partitions":null}`,
			ErrInvalidRequest,
		},
		{
			"Duplicate JSON key",
			`{"type":"CREATE_TOPIC","topic":"orders","topic":"payments","partitions":3}`,
			ErrInvalidRequest,
		},
		{
			"Empty input",
			"",
			ErrInvalidJSON,
		},
		{
			"Invalid root object",
			`[]`,
			ErrInvalidRequest,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := DecodeRequest([]byte(tt.input))

			if tt.wantCode == "" {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				return
			}

			if err == nil {
				t.Fatalf("expected error code %s, got nil", tt.wantCode)
			}

			protocolErr, ok := err.(*ProtocolError)
			if !ok {
				t.Fatalf("expected ProtocolError, got %T", err)
			}

			if protocolErr.Code != tt.wantCode {
				t.Errorf(
					"expected %s, got %s",
					tt.wantCode,
					protocolErr.Code,
				)
			}
		})
	}
}
func TestRequestRoundTrip(t *testing.T) {
	partition := 0
	offset := int64(0)
	limit := 5

	original := Request{
		Type:      Fetch,
		Topic:     "orders",
		Partition: &partition,
		Offset:    &offset,
		Limit:     &limit,
	}

	data, err := EncodeRequest(original)
	if err != nil {
		t.Fatal(err)
	}

	decoded, err := DecodeRequest(data)
	if err != nil {
		t.Fatal(err)
	}

	if decoded.Type != original.Type ||
		decoded.Topic != original.Topic {
		t.Fatal("request fields do not match")
	}

	if decoded.Partition == nil ||
		*decoded.Partition != partition {
		t.Fatal("partition does not match")
	}

	if decoded.Offset == nil ||
		*decoded.Offset != offset {
		t.Fatal("offset does not match")
	}

	if decoded.Limit == nil ||
		*decoded.Limit != limit {
		t.Fatal("limit does not match")
	}
}

func TestResponseRoundTrip(t *testing.T) {
	partition := 0
	offset := int64(0)

	original := Response{
		Type:      Produce,
		Status:    StatusSuccess,
		Topic:     "orders",
		Partition: &partition,
		Offset:    &offset,
	}

	data, err := EncodeResponse(original)
	if err != nil {
		t.Fatal(err)
	}

	decoded, err := DecodeResponse(data)
	if err != nil {
		t.Fatal(err)
	}

	if decoded.Type != original.Type ||
		decoded.Status != original.Status ||
		decoded.Topic != original.Topic {
		t.Fatal("response fields do not match")
	}

	if decoded.Partition == nil ||
		*decoded.Partition != partition {
		t.Fatal("partition does not match")
	}

	if decoded.Offset == nil ||
		*decoded.Offset != offset {
		t.Fatal("offset does not match")
	}
}

func TestErrorResponse(t *testing.T) {
	response := NewErrorResponse(
		Fetch,
		ErrTopicNotFound,
		"Topic does not exist",
	)

	data, err := EncodeResponse(response)
	if err != nil {
		t.Fatal(err)
	}

	decoded, err := DecodeResponse(data)
	if err != nil {
		t.Fatal(err)
	}

	if decoded.Type != Fetch ||
		decoded.Status != StatusError ||
		decoded.ErrorCode != ErrTopicNotFound ||
		decoded.Error != "Topic does not exist" {
		t.Fatal("incorrect error response")
	}
}

func TestEmptyFetchResponse(t *testing.T) {
	messages := []Message{}
	partition := 0
	nextOffset := int64(5)

	response := Response{
		Type:       Fetch,
		Status:     StatusSuccess,
		Topic:      "orders",
		Partition:  &partition,
		Messages:   &messages,
		NextOffset: &nextOffset,
	}

	data, err := EncodeResponse(response)
	if err != nil {
		t.Fatal(err)
	}

	expected := `{"type":"FETCH","status":"success","topic":"orders","partition":0,"messages":[],"next_offset":5}`

	if string(data) != expected {
		t.Errorf("unexpected response: %s", data)
	}
}
func TestEncodeFrame(t *testing.T) {
	data := []byte(`{"type":"PRODUCE"}`)

	frame, err := EncodeFrame(data)
	if err != nil {
		t.Fatal(err)
	}

	expected := string(data) + "\n"

	if string(frame) != expected {
		t.Errorf("incorrect frame: %q", frame)
	}
}

func TestReadFrame(t *testing.T) {
	input := "{\"type\":\"PRODUCE\"}\n"

	reader := bufio.NewReader(strings.NewReader(input))

	data, err := ReadFrame(reader)
	if err != nil {
		t.Fatal(err)
	}

	if string(data) != `{"type":"PRODUCE"}` {
		t.Errorf("incorrect frame: %s", data)
	}
}

func TestMultipleFrames(t *testing.T) {
	reader := bufio.NewReader(
		strings.NewReader("first\nsecond\n"),
	)

	for _, expected := range []string{"first", "second"} {
		data, err := ReadFrame(reader)
		if err != nil {
			t.Fatal(err)
		}

		if string(data) != expected {
			t.Errorf("expected %q, got %q", expected, data)
		}
	}

	_, err := ReadFrame(reader)
	if err != io.EOF {
		t.Errorf("expected EOF, got %v", err)
	}
}

func TestFragmentedFrame(t *testing.T) {
	message := strings.Repeat("a", 100)

	reader := bufio.NewReaderSize(
		strings.NewReader(message+"\n"),
		16,
	)

	data, err := ReadFrame(reader)
	if err != nil {
		t.Fatal(err)
	}

	if string(data) != message {
		t.Fatal("fragmented frame was not reconstructed")
	}
}

func TestIncompleteFrame(t *testing.T) {
	reader := bufio.NewReader(
		strings.NewReader("incomplete"),
	)

	_, err := ReadFrame(reader)

	if err != io.ErrUnexpectedEOF {
		t.Errorf("expected unexpected EOF, got %v", err)
	}
}

func TestEmptyFrame(t *testing.T) {
	reader := bufio.NewReader(
		strings.NewReader("\n"),
	)

	_, err := ReadFrame(reader)

	if err == nil {
		t.Fatal("expected empty frame error")
	}
}

func TestOversizedFrame(t *testing.T) {
	message := strings.Repeat("a", MaxFrameSize+1)

	reader := bufio.NewReader(
		strings.NewReader(message + "\n"),
	)

	_, err := ReadFrame(reader)
	if err == nil {
		t.Fatal("expected oversized frame error")
	}

	_, err = EncodeFrame([]byte(message))
	if err == nil {
		t.Fatal("expected oversized encoding error")
	}
}

func TestInvalidFrameDelimiter(t *testing.T) {
	_, err := EncodeFrame([]byte("first\nsecond"))

	if err == nil {
		t.Fatal("expected invalid delimiter error")
	}
}
func TestTopicNameBoundaries(t *testing.T) {
	if !isValidTopicName(strings.Repeat("a", MaxTopicNameLength)) {
		t.Fatal("maximum topic name length should be valid")
	}

	if isValidTopicName(strings.Repeat("a", MaxTopicNameLength+1)) {
		t.Fatal("oversized topic name should be rejected")
	}
}

func TestMessageSizeBoundaries(t *testing.T) {
	message := strings.Repeat("a", MaxMessageSize)

	request := Request{
		Type:    Produce,
		Topic:   "orders",
		Message: &message,
	}

	if err := ValidateRequest(request); err != nil {
		t.Fatalf("maximum message size should be valid: %v", err)
	}

	message = strings.Repeat("a", MaxMessageSize+1)

	if err := ValidateRequest(request); err == nil {
		t.Fatal("oversized message should be rejected")
	}
}

func TestMaximumPartitions(t *testing.T) {
	partitions := MaxPartitions

	request := Request{
		Type:       CreateTopic,
		Topic:      "orders",
		Partitions: &partitions,
	}

	if err := ValidateRequest(request); err != nil {
		t.Fatal(err)
	}
}

func TestMaximumFetchLimit(t *testing.T) {
	partition := 0
	offset := int64(0)
	limit := MaxFetchLimit

	request := Request{
		Type:      Fetch,
		Topic:     "orders",
		Partition: &partition,
		Offset:    &offset,
		Limit:     &limit,
	}

	if err := ValidateRequest(request); err != nil {
		t.Fatal(err)
	}
}

func TestMaximumFrameSize(t *testing.T) {
	message := strings.Repeat("a", MaxFrameSize)

	frame, err := EncodeFrame([]byte(message))
	if err != nil {
		t.Fatal(err)
	}

	reader := bufio.NewReader(
		strings.NewReader(string(frame)),
	)

	decoded, err := ReadFrame(reader)
	if err != nil {
		t.Fatal(err)
	}

	if string(decoded) != message {
		t.Fatal("frame content does not match")
	}
}
func TestInvalidResponses(t *testing.T) {
	inputs := []string{
		"",
		"null",
		"{}",
		"[]",
		`{"type":"FETCH"}`,
		`{"status":"success"}`,
		`{"type":"FETCH","status":"invalid"}`,
		`{"type":"DELETE","status":"success"}`,
		`{"type":"FETCH","status":"error"}`,
	}

	for _, input := range inputs {
		t.Run(input, func(t *testing.T) {
			_, err := DecodeResponse([]byte(input))

			if err == nil {
				t.Fatal("expected invalid response error")
			}
		})
	}
}

func TestReadInvalidDelimiter(t *testing.T) {
	reader := bufio.NewReader(
		strings.NewReader("first\rsecond\n"),
	)

	_, err := ReadFrame(reader)

	if err == nil {
		t.Fatal("expected invalid delimiter error")
	}
}
