package backingfence

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"io"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/mysql84protocol"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/moby/moby/api/pkg/stdcopy"
	"github.com/moby/moby/client"
)

type mysqlEngineLogReader interface {
	ContainerLogs(context.Context, string, client.ContainerLogsOptions) (client.ContainerLogsResult, error)
}

const mysqlShutdownCompletionCode = "[MY-010910]"

func (executor *Executor) readMySQLOriginalLog(ctx context.Context, target Target) ([]byte, error) {
	reader, ok := executor.docker.(mysqlEngineLogReader)
	if !ok {
		return nil, invalidMySQLOriginalLog()
	}
	stream, err := reader.ContainerLogs(ctx, target.ContainerID, client.ContainerLogsOptions{
		ShowStderr: true, Since: target.StartedAt.UTC().Format(time.RFC3339Nano), Tail: "all",
	})
	if err != nil || stream == nil {
		return nil, invalidMySQLOriginalLog()
	}
	content, readErr := readMySQLLogStream(ctx, stream)
	closeErr := stream.Close()
	if readErr != nil || closeErr != nil {
		clear(content)
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, invalidMySQLOriginalLog()
	}
	return content, nil
}

// Verify the entire multiplexed stderr stream. In particular a partial final
// frame is never treated as EOF or as durable clean-shutdown evidence.
func readMySQLLogStream(ctx context.Context, stream io.Reader) ([]byte, error) {
	const maxFrames = 65536
	var captured bytes.Buffer
	for range maxFrames {
		if err := ctx.Err(); err != nil {
			clear(captured.Bytes())
			return nil, err
		}
		var header [8]byte
		count, err := io.ReadFull(stream, header[:])
		if count == 0 && err == io.EOF && captured.Len() != 0 {
			return captured.Bytes(), nil
		}
		size := int64(binary.BigEndian.Uint32(header[4:]))
		if err != nil || header[0] != byte(stdcopy.Stderr) || header[1] != 0 || header[2] != 0 || header[3] != 0 ||
			size < 1 || size > int64(backingchange.MaximumMySQLFenceLogPrefix-captured.Len()) {
			break
		}
		if _, err := io.CopyN(&captured, stream, size); err != nil {
			break
		}
	}
	clear(captured.Bytes())
	return nil, invalidMySQLOriginalLog()
}

func mySQLOriginalLogPrefix(raw []byte) (backingchange.MySQLFenceLogPrefix, error) {
	if len(raw) >= backingchange.MaximumMySQLFenceLogPrefix || !bytes.HasSuffix(raw, []byte("\n")) {
		return backingchange.MySQLFenceLogPrefix{}, invalidMySQLOriginalLog()
	}
	return backingchange.MySQLFenceLogPrefix{Size: uint32(len(raw)), SHA256: sha256.Sum256(raw)}, nil
}

func mySQLOriginalLogSuffix(raw []byte, prefix backingchange.MySQLFenceLogPrefix) ([]byte, error) {
	if !prefix.Valid() || uint64(len(raw)) < uint64(prefix.Size) ||
		len(raw) > backingchange.MaximumMySQLFenceLogPrefix ||
		raw[prefix.Size-1] != '\n' ||
		sha256.Sum256(raw[:prefix.Size]) != prefix.SHA256 ||
		!bytes.HasSuffix(raw, []byte("\n")) {
		return nil, invalidMySQLOriginalLog()
	}
	return raw[prefix.Size:], nil
}

func mySQLOriginalShutdownProof(raw []byte, prefix backingchange.MySQLFenceLogPrefix, grantedAt time.Time,
	observed Observation,
) ([sha256.Size]byte, error) {
	var zero [sha256.Size]byte
	added, err := mySQLOriginalLogSuffix(raw, prefix)
	if err != nil || observed.Status != Exited || observed.ExitCode != 0 || !observed.RestartDisabled ||
		observed.FinishedAt.Before(grantedAt) || observed.FinishedAt.Before(observed.StartedAt) {
		return zero, invalidMySQLOriginalLog()
	}
	var completion [sha256.Size]byte
	for line := range bytes.SplitSeq(added, []byte("\n")) {
		fields := strings.SplitN(string(line), " ", 6)
		if len(fields) < 4 || fields[3] != mysqlShutdownCompletionCode {
			continue
		}
		if len(fields) != 6 || fields[1] != "0" || fields[2] != "[System]" || fields[4] != "[Server]" ||
			!mySQLCompletionMessage(fields[5]) || completion != zero {
			return zero, invalidMySQLOriginalLog()
		}
		stamp, err := time.Parse(time.RFC3339Nano, fields[0])
		if err != nil || stamp.Before(grantedAt) || stamp.Before(observed.StartedAt) ||
			stamp.After(observed.FinishedAt) {
			return zero, invalidMySQLOriginalLog()
		}
		completion = sha256.Sum256(line)
	}
	if completion == zero {
		return zero, invalidMySQLOriginalLog()
	}
	return completion, nil
}

func mySQLCompletionMessage(message string) bool {
	executable, info, found := strings.Cut(message, " Shutdown complete (mysqld ")
	version, suffix, closed := strings.Cut(info, ")")
	return found && closed && (executable == "/usr/sbin/mysqld:" || executable == "mysqld:") &&
		(suffix == "" || suffix == "  MySQL Community Server - GPL." || suffix == " MySQL Community Server - GPL.") &&
		mysql84protocol.ValidateObservedServerVersion(version) == nil
}

func invalidMySQLOriginalLog() error {
	return errs.New(
		errs.KindStateConflict,
		"exact MySQL original engine log or graceful shutdown observation is unavailable",
	)
}
