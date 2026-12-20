package mysqlinstancebackup

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/mysql84protocol"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/moby/moby/client"
)

const (
	// ObservationName stays in the private stage beside dump/ for capture
	// reconciliation. The archive intake excludes this exact receipt name.
	ObservationName = ".groundplane-mysql84-observation.json"

	maximumObservationBytes = 512
	maximumObservationTar   = 16 * 1024
)

// CaptureEvidence is the sanitized receipt produced by the fixed tool on a
// successful capture. It deliberately omits SQL output, names, and credentials.
type CaptureEvidence struct {
	ServerUUID             string `json:"server_uuid"`
	SourceServerVersion    string `json:"source_server_version"`
	BackupToolVersion      string `json:"backup_tool_version"`
	CatalogInventorySHA256 string `json:"catalog_inventory_sha256"`
}

func (executor *Executor) readCaptureEvidence(
	ctx context.Context,
	request Request,
	helperID string,
) (CaptureEvidence, error) {
	result, err := executor.engine.CopyFromContainer(ctx, helperID, client.CopyFromContainerOptions{
		SourcePath: archiveRoot + "/" + ObservationName,
	})
	if err != nil || result.Content == nil {
		return CaptureEvidence{}, operationError(ctx, "read MySQL instance backup tool receipt")
	}
	evidence, readErr := decodeCaptureEvidence(request, result)
	closeErr := result.Content.Close()
	if readErr != nil {
		return CaptureEvidence{}, readErr
	}
	if closeErr != nil {
		return CaptureEvidence{}, operationError(ctx, "close MySQL instance backup tool receipt")
	}
	return evidence, nil
}

func decodeCaptureEvidence(request Request, result client.CopyFromContainerResult) (CaptureEvidence, error) {
	stat := result.Stat
	if stat.Name != ObservationName || !stat.Mode.IsRegular() || stat.LinkTarget != "" ||
		stat.Size < 1 || stat.Size > maximumObservationBytes {
		return CaptureEvidence{}, malformedEvidence()
	}
	bounded := &io.LimitedReader{R: result.Content, N: maximumObservationTar}
	archive := tar.NewReader(bounded)
	header, err := archive.Next()
	if err != nil || header.Name != ObservationName || header.Linkname != "" || header.Typeflag != tar.TypeReg ||
		header.Size != stat.Size {
		return CaptureEvidence{}, malformedEvidence()
	}
	value, err := io.ReadAll(archive)
	var evidence CaptureEvidence
	if err != nil || int64(len(value)) != stat.Size || json.Unmarshal(value, &evidence) != nil ||
		evidence.ServerUUID != request.Runtime.ServerUUID || strings.TrimSpace(evidence.SourceServerVersion) != evidence.SourceServerVersion ||
		strings.TrimSpace(evidence.BackupToolVersion) != evidence.BackupToolVersion ||
		mysql84protocol.ValidateObservedServerVersion(evidence.SourceServerVersion) != nil ||
		mysql84protocol.ValidateObservedServerVersion(evidence.BackupToolVersion) != nil ||
		!validCatalogDigest(evidence.CatalogInventorySHA256) {
		return CaptureEvidence{}, malformedEvidence()
	}
	canonical, err := json.Marshal(evidence)
	if err != nil || !bytes.Equal(bytes.TrimSpace(value), canonical) {
		return CaptureEvidence{}, malformedEvidence()
	}
	if _, err := archive.Next(); err != io.EOF {
		return CaptureEvidence{}, malformedEvidence()
	}
	trailing, err := io.ReadAll(bounded)
	if err != nil || bounded.N == 0 {
		return CaptureEvidence{}, malformedEvidence()
	}
	for _, value := range trailing {
		if value != 0 {
			return CaptureEvidence{}, malformedEvidence()
		}
	}
	return evidence, nil
}

func validCatalogDigest(value string) bool {
	if len(value) != 2*sha256.Size || strings.ToLower(value) != value {
		return false
	}
	var digest [sha256.Size]byte
	_, err := hex.Decode(digest[:], []byte(value))
	return err == nil && digest != [sha256.Size]byte{}
}

func malformedEvidence() error {
	return errs.New(errs.KindStateConflict, "MySQL instance backup tool receipt is malformed")
}
