package backingservices

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func instanceRestoreRuntimeInputID(
	at time.Time,
	reviewID string,
	settings *PostgresRuntimeChangeSettings,
) (string, error) {
	const purpose = "instance-restore-runtime"
	if settings == nil {
		return ids.DeriveAt(ids.KindPlan, at, reviewID, purpose), nil
	}
	// Bind the operator's settings to the sealed input ID even when an
	// explicit setting equals the acknowledged value it would otherwise keep.
	normalized := *settings
	if normalized.CPUs != nil {
		cpus := *normalized.CPUs + 0
		normalized.CPUs = &cpus
	}
	raw, err := json.Marshal(normalized)
	if err != nil {
		return "", errs.New(errs.KindValidationFailed, "PostgreSQL replacement settings are invalid")
	}
	digest := sha256.Sum256(raw)
	return ids.DeriveAt(ids.KindPlan, at, reviewID, purpose+"/"+hex.EncodeToString(digest[:])), nil
}
