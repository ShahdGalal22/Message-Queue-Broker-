package offset

import "errors"

var (
	ErrInvalidOffset    = errors.New("invalid offset")
	ErrInvalidLimit     = errors.New("invalid limit")
	ErrOffsetOutOfRange = errors.New("offset out of range")
	ErrInvalidSequence  = errors.New("invalid offset sequence")
)

const MaxFetchLimit = 100

func ValidateOffset(requested, nextOffset int64) error {
	if requested < 0 || nextOffset < 0 {
		return ErrInvalidOffset
	}

	if requested > nextOffset {
		return ErrOffsetOutOfRange
	}

	return nil
}

func ValidateLimit(limit int) error {
	if limit < 1 || limit > MaxFetchLimit {
		return ErrInvalidLimit
	}

	return nil
}

func CalculateNextOffset(offsets []int64) (int64, error) {
	for i, current := range offsets {
		if current != int64(i) {
			return 0, ErrInvalidSequence
		}
	}

	return int64(len(offsets)), nil
}

func FetchRange(
	requested int64,
	nextOffset int64,
	limit int,
) (int64, int64, error) {

	if err := ValidateOffset(requested, nextOffset); err != nil {
		return 0, 0, err
	}

	if err := ValidateLimit(limit); err != nil {
		return 0, 0, err
	}

	count := nextOffset - requested

	if count > int64(limit) {
		count = int64(limit)
	}

	return requested, requested + count, nil
}

func AdvanceOffset(
	current int64,
	received int,
) (int64, error) {

	const maxOffset int64 = 1<<63 - 1

	if current < 0 || received < 0 {
		return 0, ErrInvalidOffset
	}

	if int64(received) > maxOffset-current {
		return 0, ErrInvalidOffset
	}

	return current + int64(received), nil
}
