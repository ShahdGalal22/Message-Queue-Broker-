package protocol

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"regexp"
	"strings"
)

// This file contains the protocol constants used in the message queue broker.
// Operation Types
const (
	CreateTopic = "CREATE_TOPIC"
	Produce     = "PRODUCE"
	Fetch       = "FETCH"
)

// Response Status
const (
	StatusSuccess = "success"
	StatusError   = "error"
)

// Error Codes
const (
	ErrInvalidJSON        = "INVALID_JSON"
	ErrInvalidRequest     = "INVALID_REQUEST"
	ErrUnknownType        = "UNKNOWN_TYPE"
	ErrTopicNotFound      = "TOPIC_NOT_FOUND"
	ErrTopicAlreadyExists = "TOPIC_ALREADY_EXISTS"
	ErrPartitionNotFound  = "PARTITION_NOT_FOUND"
	ErrOffsetOutOfRange   = "OFFSET_OUT_OF_RANGE"
	ErrStorage            = "STORAGE_ERROR"
)

const (
	MaxTopicNameLength = 64
	MaxPartitions      = 100
	MaxMessageSize     = 1024 * 1024
	MaxFetchLimit      = 100
	MaxFrameSize       = 8 * 1024 * 1024
)

// Request represents a request sent to the message queue broker.
type Request struct {
	Type  string `json:"type"`
	Topic string `json:"topic"`
	//Number of partitions(count)
	Partitions *int    `json:"partitions,omitempty"`
	Message    *string `json:"message,omitempty"`
	//partition number to fetch from
	Partition *int   `json:"partition,omitempty"`
	Offset    *int64 `json:"offset,omitempty"`
	Limit     *int   `json:"limit,omitempty"`
}

// Response struct
type Message struct {
	Offset    int64  `json:"offset"`
	Message   string `json:"message"`
	Timestamp string `json:"timestamp"`
}

// Response represents a response sent from the message queue broker.
type Response struct {
	Type       string     `json:"type"`
	Status     string     `json:"status"`
	Topic      string     `json:"topic,omitempty"`
	Partitions *int       `json:"partitions,omitempty"`
	Partition  *int       `json:"partition,omitempty"`
	Offset     *int64     `json:"offset,omitempty"`
	Messages   *[]Message `json:"messages,omitempty"`
	NextOffset *int64     `json:"next_offset,omitempty"`
	ErrorCode  string     `json:"error_code,omitempty"`
	Error      string     `json:"error,omitempty"`
}

func EncodeRequest(request Request) ([]byte, error) {
	data, err := json.Marshal(request)

	if err != nil {
		return nil, err
	}

	return data, nil
}
func DecodeRequest(data []byte) (Request, error) {
	if !json.Valid(data) {
		return Request{}, NewProtocolError(
			ErrInvalidJSON,
			"invalid JSON format",
		)
	}

	if err := validateUniqueKeys(data); err != nil {
		return Request{}, NewProtocolError(
			ErrInvalidRequest,
			err.Error(),
		)
	}

	var fields map[string]json.RawMessage

	if err := json.Unmarshal(data, &fields); err != nil || fields == nil {
		return Request{}, NewProtocolError(
			ErrInvalidRequest,
			"request must be a JSON object",
		)
	}

	var request Request

	if err := json.Unmarshal(data, &request); err != nil {
		return Request{}, NewProtocolError(
			ErrInvalidRequest,
			err.Error(),
		)
	}

	allowedFields := map[string]bool{
		"type":  true,
		"topic": true,
	}

	switch request.Type {
	case CreateTopic:
		allowedFields["partitions"] = true

	case Produce:
		allowedFields["message"] = true

	case Fetch:
		allowedFields["partition"] = true
		allowedFields["offset"] = true
		allowedFields["limit"] = true

	case "":
		return request, NewProtocolError(
			ErrInvalidRequest,
			"request type is required",
		)

	default:
		return request, NewProtocolError(
			ErrUnknownType,
			"unsupported request type",
		)
	}

	for field, value := range fields {
		if !allowedFields[field] {
			return request, NewProtocolError(
				ErrInvalidRequest,
				"unexpected field: "+field,
			)
		}

		if string(value) == "null" {
			return request, NewProtocolError(
				ErrInvalidRequest,
				"null value is not allowed: "+field,
			)
		}
	}

	if err := ValidateRequest(request); err != nil {
		return request, NewProtocolError(
			ErrInvalidRequest,
			err.Error(),
		)
	}

	return request, nil
}
func EncodeResponse(response Response) ([]byte, error) {
	return json.Marshal(response)
}

// DecodeResponse decodes a JSON response and checks its basic structure.
func DecodeResponse(data []byte) (Response, error) {
	var response Response

	if err := json.Unmarshal(data, &response); err != nil {
		return Response{}, err
	}

	if response.Type == "" {
		return Response{}, fmt.Errorf("response type is required")
	}

	switch response.Status {
	case StatusSuccess:
		switch response.Type {
		case CreateTopic, Produce, Fetch:
		default:
			return Response{}, fmt.Errorf("invalid response type")
		}

	case StatusError:
		if response.ErrorCode == "" || response.Error == "" {
			return Response{}, fmt.Errorf("incomplete error response")
		}

	default:
		return Response{}, fmt.Errorf("invalid response status")
	}

	return response, nil
}

var topicNamePattern = regexp.MustCompile(
	`^[a-zA-Z0-9_-]+$`,
)

func isValidTopicName(name string) bool {
	if len(name) == 0 || len(name) > MaxTopicNameLength {
		return false
	}

	if !topicNamePattern.MatchString(name) {
		return false
	}

	upperName := strings.ToUpper(name)

	switch upperName {
	case "CON", "PRN", "AUX", "NUL":
		return false
	}

	for i := 1; i <= 9; i++ {
		if upperName == fmt.Sprintf("COM%d", i) ||
			upperName == fmt.Sprintf("LPT%d", i) {
			return false
		}
	}

	return true
}
func ValidateRequest(request Request) error {
	if request.Type == "" {
		return fmt.Errorf("request type is required")
	}

	switch request.Type {
	case CreateTopic, Produce, Fetch:
	default:
		return fmt.Errorf("unsupported request type")
	}

	if !isValidTopicName(request.Topic) {
		return fmt.Errorf("invalid topic name")
	}

	switch request.Type {
	case CreateTopic:
		return validateCreateTopic(request)

	case Produce:
		return validateProduce(request)

	case Fetch:
		return validateFetch(request)
	}

	return nil
}

func validateCreateTopic(request Request) error {
	if request.Partitions == nil {
		return fmt.Errorf("partitions is required")
	}

	if *request.Partitions < 1 ||
		*request.Partitions > MaxPartitions {
		return fmt.Errorf(
			"partitions must be between 1 and %d",
			MaxPartitions,
		)
	}

	if request.Message != nil ||
		request.Partition != nil ||
		request.Offset != nil ||
		request.Limit != nil {
		return fmt.Errorf("unexpected fields in CREATE_TOPIC")
	}

	return nil
}

func validateProduce(request Request) error {
	if request.Message == nil {
		return fmt.Errorf("message is required")
	}

	if len(*request.Message) == 0 {
		return fmt.Errorf("message must not be empty")
	}

	if len(*request.Message) > MaxMessageSize {
		return fmt.Errorf(
			"message exceeds maximum size of %d bytes",
			MaxMessageSize,
		)
	}

	if request.Partitions != nil ||
		request.Partition != nil ||
		request.Offset != nil ||
		request.Limit != nil {
		return fmt.Errorf("unexpected fields in PRODUCE")
	}

	return nil
}

func validateFetch(request Request) error {
	if request.Partition == nil {
		return fmt.Errorf("partition is required")
	}

	if *request.Partition < 0 {
		return fmt.Errorf("partition must not be negative")
	}

	if request.Offset == nil {
		return fmt.Errorf("offset is required")
	}

	if *request.Offset < 0 {
		return fmt.Errorf("offset must not be negative")
	}

	if request.Limit == nil {
		return fmt.Errorf("limit is required")
	}

	if *request.Limit < 1 ||
		*request.Limit > MaxFetchLimit {
		return fmt.Errorf(
			"limit must be between 1 and %d",
			MaxFetchLimit,
		)
	}

	if request.Partitions != nil ||
		request.Message != nil {
		return fmt.Errorf("unexpected fields in FETCH")
	}

	return nil
}

type ProtocolError struct {
	Code    string
	Message string
}

func (e *ProtocolError) Error() string {
	return e.Message
}

func NewProtocolError(code, message string) *ProtocolError {
	return &ProtocolError{
		Code:    code,
		Message: message,
	}
}

func EncodeFrame(data []byte) ([]byte, error) {
	if len(data) == 0 {
		return nil, fmt.Errorf("empty frame")
	}

	if len(data) > MaxFrameSize {
		return nil, fmt.Errorf("frame exceeds maximum size")
	}

	if strings.ContainsAny(string(data), "\r\n") {
		return nil, fmt.Errorf("invalid frame delimiter")
	}

	frame := make([]byte, len(data)+1)
	copy(frame, data)
	frame[len(data)] = '\n'

	if strings.ContainsRune(string(frame), '\r') {
		return nil, fmt.Errorf("invalid frame delimiter")
	}
	return frame, nil
}
func ReadFrame(reader *bufio.Reader) ([]byte, error) {
	var frame []byte

	for {
		fragment, err := reader.ReadSlice('\n')

		if len(frame)+len(fragment) > MaxFrameSize+1 {
			return nil, fmt.Errorf("frame exceeds maximum size")
		}

		frame = append(frame, fragment...)

		if err == bufio.ErrBufferFull {
			continue
		}

		if err == io.EOF {
			if len(frame) == 0 {
				return nil, io.EOF
			}

			return nil, io.ErrUnexpectedEOF
		}

		if err != nil {
			return nil, err
		}

		frame = frame[:len(frame)-1]

		if len(frame) == 0 {
			return nil, fmt.Errorf("empty frame")
		}

		if strings.ContainsRune(string(frame), '\r') {
			return nil, fmt.Errorf("invalid frame delimiter")
		}

		return frame, nil
	}
}
func validateUniqueKeys(data []byte) error {
	decoder := json.NewDecoder(strings.NewReader(string(data)))

	token, err := decoder.Token()
	if err != nil {
		return err
	}

	if token != json.Delim('{') {
		return fmt.Errorf("request must be a JSON object")
	}

	seen := make(map[string]bool)

	for decoder.More() {
		token, err := decoder.Token()
		if err != nil {
			return err
		}

		key, ok := token.(string)
		if !ok {
			return fmt.Errorf("invalid JSON key")
		}

		if seen[key] {
			return fmt.Errorf("duplicate JSON key: %s", key)
		}

		seen[key] = true

		var value json.RawMessage

		if err := decoder.Decode(&value); err != nil {
			return err
		}
	}

	_, err = decoder.Token()
	return err
}
func NewErrorResponse(requestType, code, message string) Response {
	if requestType == "" {
		requestType = "UNKNOWN"
	}

	return Response{
		Type:      requestType,
		Status:    StatusError,
		ErrorCode: code,
		Error:     message,
	}
}
