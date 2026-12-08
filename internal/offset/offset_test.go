package offset

import (
	"errors"
	"testing"
)

func TestValidateOffset(t *testing.T) {
	for _, requested := range []int64{0, 2, 5} {
		if err := ValidateOffset(requested, 5); err != nil {
			t.Fatal(err)
		}
	}
}

func TestNegativeOffset(t *testing.T) {
	err := ValidateOffset(-1, 5)

	if !errors.Is(err, ErrInvalidOffset) {
		t.Fatal("expected invalid offset error")
	}
}

func TestOffsetOutOfRange(t *testing.T) {
	err := ValidateOffset(6, 5)

	if !errors.Is(err, ErrOffsetOutOfRange) {
		t.Fatal("expected offset out of range error")
	}
}

func TestValidateLimit(t *testing.T) {
	for _, limit := range []int{1, 50, 100} {
		if err := ValidateLimit(limit); err != nil {
			t.Fatal(err)
		}
	}
}

func TestInvalidLimit(t *testing.T) {
	for _, limit := range []int{-1, 0, 101} {
		if !errors.Is(ValidateLimit(limit), ErrInvalidLimit) {
			t.Fatal("expected invalid limit error")
		}
	}
}

func TestCalculateNextOffset(t *testing.T) {
	next, err := CalculateNextOffset([]int64{0, 1, 2, 3})

	if err != nil || next != 4 {
		t.Fatal("expected next offset 4")
	}
}

func TestEmptyOffsets(t *testing.T) {
	next, err := CalculateNextOffset([]int64{})

	if err != nil || next != 0 {
		t.Fatal("expected next offset 0")
	}
}

func TestInvalidSequence(t *testing.T) {
	for _, offsets := range [][]int64{
		{0, 2, 3},
		{0, 1, 1},
		{1, 2, 3},
	} {
		_, err := CalculateNextOffset(offsets)

		if !errors.Is(err, ErrInvalidSequence) {
			t.Fatal("expected invalid sequence error")
		}
	}
}

func TestFetchRange(t *testing.T) {
	start, end, err := FetchRange(2, 10, 3)

	if err != nil || start != 2 || end != 5 {
		t.Fatal("expected range [2, 5)")
	}
}

func TestFetchRangeAtEnd(t *testing.T) {
	start, end, err := FetchRange(10, 10, 5)

	if err != nil || start != 10 || end != 10 {
		t.Fatal("expected empty range")
	}
}

func TestFetchRangeLimitedMessages(t *testing.T) {
	start, end, err := FetchRange(8, 10, 5)

	if err != nil || start != 8 || end != 10 {
		t.Fatal("expected range [8, 10)")
	}
}

func TestReplayRange(t *testing.T) {
	start, end, err := FetchRange(0, 10, 5)

	if err != nil || start != 0 || end != 5 {
		t.Fatal("expected replay from offset zero")
	}
}

func TestAdvanceOffset(t *testing.T) {
	next, err := AdvanceOffset(5, 3)

	if err != nil || next != 8 {
		t.Fatal("expected offset 8")
	}
}

func TestAdvanceEmptyBatch(t *testing.T) {
	next, err := AdvanceOffset(5, 0)

	if err != nil || next != 5 {
		t.Fatal("offset should remain unchanged")
	}
}

func TestAdvanceInvalidOffset(t *testing.T) {
	_, err := AdvanceOffset(-1, 3)

	if !errors.Is(err, ErrInvalidOffset) {
		t.Fatal("expected invalid offset error")
	}
}

func TestAdvanceOverflow(t *testing.T) {
	const maxOffset int64 = 1<<63 - 1

	_, err := AdvanceOffset(maxOffset, 1)

	if !errors.Is(err, ErrInvalidOffset) {
		t.Fatal("expected overflow error")
	}
}
