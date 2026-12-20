package mysqlrestorecandidate

import (
	"archive/tar"
	"bytes"
	"context"
	"io"
	"strings"
	"time"

	"github.com/moby/moby/client"
)

const (
	handoffLogName    = ".groundplane-bootstrap-runtime.log"
	maximumHandoffLog = 8 * 1024 * 1024
)

func (executor *Executor) readHandoffLog(ctx context.Context, launch Launch) ([]byte, error) {
	copy, err := executor.docker.CopyFromContainer(ctx, launch.ContainerID, client.CopyFromContainerOptions{
		SourcePath: dataPath + "/" + handoffLogName,
	})
	if err != nil || copy.Content == nil {
		return nil, stateError(ctx, "cannot read the MySQL candidate engine shutdown log")
	}
	log, readErr := decodeHandoffLog(copy)
	closeErr := copy.Content.Close()
	if readErr != nil || closeErr != nil {
		clear(log)
		return nil, stateError(ctx, "MySQL candidate engine shutdown log is invalid")
	}
	return log, nil
}

func decodeHandoffLog(copy client.CopyFromContainerResult) ([]byte, error) {
	stat := copy.Stat
	if stat.Name != handoffLogName || !stat.Mode.IsRegular() || stat.LinkTarget != "" || stat.Size < 1 ||
		stat.Size > maximumHandoffLog {
		return nil, io.ErrUnexpectedEOF
	}
	bounded := &io.LimitedReader{R: copy.Content, N: maximumHandoffLog + 16*1024}
	archive := tar.NewReader(bounded)
	header, err := archive.Next()
	if err != nil || header.Name != handoffLogName || header.Linkname != "" || header.Typeflag != tar.TypeReg ||
		header.Size != stat.Size {
		return nil, io.ErrUnexpectedEOF
	}
	log, err := io.ReadAll(archive)
	if err != nil || int64(len(log)) != stat.Size {
		clear(log)
		return nil, io.ErrUnexpectedEOF
	}
	_, err = archive.Next()
	if err != io.EOF {
		clear(log)
		return nil, io.ErrUnexpectedEOF
	}
	trailing, err := io.ReadAll(bounded)
	if err != nil || bounded.N == 0 || len(bytes.Trim(trailing, "\x00")) != 0 {
		clear(log)
		return nil, io.ErrUnexpectedEOF
	}
	return log, nil
}

// MySQL emits MY-010910 only after completing shutdown. Require the strict
// root admission and completion records within the exact Docker generation
// and after the anchored log.
func reportsEngineShutdown(log []byte, version string, started, finished time.Time) bool {
	if !bytes.HasSuffix(log, []byte("\n")) {
		return false
	}
	var admission, completion time.Time
	for line := range bytes.SplitSeq(bytes.TrimSuffix(log, []byte("\n")), []byte("\n")) {
		// Limit tokenization to time, thread, level, code, logger and message.
		fields := strings.SplitN(string(line), " ", 6)
		if len(fields) != 6 || fields[2] != "[System]" || fields[4] != "[Server]" {
			continue
		}
		switch fields[3] {
		case "[MY-013172]":
			if !admission.IsZero() ||
				fields[5] != "Received SHUTDOWN from user root. Shutting down mysqld (Version: "+version+")." {
				return false
			}
			admission = shutdownTimestamp(fields[0], started, finished)
			if admission.IsZero() {
				return false
			}
		case "[MY-010910]":
			if !completion.IsZero() || fields[1] != "0" || admission.IsZero() ||
				!hasCompletionMessage(fields[5], version) {
				return false
			}
			completion = shutdownTimestamp(fields[0], admission, finished)
			if completion.IsZero() {
				return false
			}
		}
	}
	return !admission.IsZero() && !completion.IsZero()
}

func hasCompletionMessage(message, version string) bool {
	const prefix = " Shutdown complete (mysqld "
	binary, detail, found := strings.Cut(message, prefix)
	return found && (binary == "/usr/sbin/mysqld:" || binary == "mysqld:") && strings.HasPrefix(detail, version+")")
}

func shutdownTimestamp(raw string, earliest, latest time.Time) time.Time {
	stamp, err := time.Parse(time.RFC3339Nano, raw)
	if err != nil || stamp.Before(earliest) || stamp.After(latest) {
		return time.Time{}
	}
	return stamp
}
