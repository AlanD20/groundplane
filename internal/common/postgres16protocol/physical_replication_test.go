package postgres16protocol

import (
	"math"
	"testing"
)

func TestParseWALLSNPersistsExactOffset(t *testing.T) {
	for _, test := range []struct {
		value string
		want  uint64
	}{
		{"0/1", 1},
		{"1/0", 1 << 32},
		{"FFFFFFFF/FFFFFFFF", math.MaxUint64},
		{"100000000/0", 0},
		{"0/101112131", 0},
		{"FFFFffff/FFFFFFFF", 0},
		{"0/01", 0},
		{"0/0", 0},
		{"1/+F", 0},
		{"1/0/0", 0},
	} {
		if got, err := ParseWALLSN(test.value); got != test.want || (err == nil) != (test.want != 0) {
			t.Errorf("ParseWALLSN(%q) = %d, %v; want %d", test.value, got, err, test.want)
		}
	}
}
