package backingfence

import (
	"bytes"
	"encoding/binary"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/moby/moby/api/pkg/stdcopy"
)

func TestMySQLOriginalLogRequiresCompleteBoundedDockerStderr(t *testing.T) {
	first := mysqlTestLogFrame(stdcopy.Stderr, "initial log\n")
	second := mysqlTestLogFrame(stdcopy.Stderr, "second record\n")
	exact := append(bytes.Clone(first), second...)
	got, err := readMySQLLogStream(t.Context(), bytes.NewReader(exact))
	if err != nil || string(got) != "initial log\nsecond record\n" {
		t.Fatalf("Docker stderr decoder lost the same-generation log: %v", err)
	}
	oversized := append(bytes.Clone(first), make([]byte, 8)...)
	oversized[len(first)] = byte(stdcopy.Stderr)
	binary.BigEndian.PutUint32(oversized[len(first)+4:], backingchange.MaximumMySQLFenceLogPrefix+1)
	for _, trial := range []struct {
		name string
		data []byte
	}{
		{"missing stderr", nil},
		{"truncated header", exact[:len(first)+4]},
		{"truncated payload", exact[:len(exact)-1]},
		{"oversized frame", oversized},
		{"unexpected stdout", mysqlTestLogFrame(stdcopy.Stdout, "Shutdown complete\n")},
		{"unframed TTY output", []byte("engine event\n")},
	} {
		t.Run(trial.name, func(t *testing.T) {
			got, err := readMySQLLogStream(t.Context(), bytes.NewReader(trial.data))
			if err == nil || got != nil {
				t.Fatal("foreign or incomplete Docker output became trusted log evidence")
			}
		})
	}
}

func mysqlTestLogFrame(kind stdcopy.StdType, value string) []byte {
	frame := make([]byte, 8, 8+len(value))
	frame[0] = byte(kind)
	binary.BigEndian.PutUint32(frame[4:], uint32(len(value)))
	return append(frame, value...)
}
