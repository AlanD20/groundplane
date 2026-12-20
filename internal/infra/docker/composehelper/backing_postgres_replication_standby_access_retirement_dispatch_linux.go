//go:build linux

package composehelper

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

const postgresStandbyAccessRemovalDispatchPrefix = "remove-volume-"

type postgresStandbyAccessRemovalDispatch struct {
	GrantRevision int64               `json:"grant_revision"`
	RetryRevision int64               `json:"retry_revision"`
	RetryEvidence workexecution.Input `json:"retry_evidence"`
	SealSHA256    string              `json:"seal_sha256"`
	RecordedAt    time.Time           `json:"recorded_at"`
}

func postgresStandbyAccessRemovalDispatchName(revision int64) string {
	return postgresStandbyAccessRemovalDispatchPrefix + strconv.FormatInt(revision, 10) + ".json"
}

func (plan postgresStandbyAccessRetirementPlan) markVolumeDispatch(ctx context.Context, stage *os.File,
	seal postgresStandbyAccessRetirementSeal,
) error {
	grant := plan.grant
	if grant.Replay || grant.Retry == nil || !grant.Retry.Seal.Valid() {
		return invalidReplicationProbe()
	}
	marker := postgresStandbyAccessRemovalDispatch{GrantRevision: grant.Revision, RetryRevision: grant.RetryRevision,
		RetryEvidence: grant.RetryEvidence, SealSHA256: postgresStandbyAccessRetirementSealDigest(seal), RecordedAt: time.Now().UTC()}
	raw, err := json.Marshal(marker)
	if err != nil {
		return invalidReplicationProbe()
	}
	// The initial seal already fenced its own grant. A retry seals each
	// new dispatch separately so the original journal remains immutable.
	return publishPostgresReplicationSourceSealedRecord(
		ctx,
		stage,
		postgresStandbyAccessRemovalDispatchName(grant.Revision),
		raw,
		grant.ExpiresAt,
	)
}

func (plan postgresStandbyAccessRetirementPlan) inspectVolumeDispatch(
	stage *os.File, name string, seal postgresStandbyAccessRetirementSeal,
) (postgresReplicationRetirementFile, error) {
	var zero postgresReplicationRetirementFile
	prefix, suffix := strings.CutPrefix(name, postgresStandbyAccessRemovalDispatchPrefix)
	digits, ext := strings.CutSuffix(prefix, ".json")
	revision, err := strconv.ParseInt(digits, 10, 64)
	if !suffix || !ext || err != nil || name != postgresStandbyAccessRemovalDispatchName(revision) ||
		revision <= seal.GrantRevision || revision > plan.grant.Revision {
		return zero, invalidReplicationProbe()
	}
	uid, gid := uint32(os.Geteuid()), uint32(os.Getegid())
	entry, err := inspectPostgresReplicationRetirementFile(stage, name, plan.storage.Device, uid, gid)
	if err != nil {
		return zero, err
	}
	raw, id, err := inspectPostgresReplicationOwnedFile(stage, name, uid, gid, false)
	if err != nil || id != entry.File || postgresReplicationFileSHA(raw) != entry.SHA || len(raw) > 4096 {
		return zero, invalidReplicationProbe()
	}
	var marker postgresStandbyAccessRemovalDispatch
	if json.Unmarshal(raw, &marker) != nil {
		return zero, invalidReplicationProbe()
	}
	canonical, err := json.Marshal(marker)
	if err != nil || !bytes.Equal(raw, canonical) || marker.GrantRevision != revision ||
		marker.RetryRevision <= seal.GrantRevision || marker.RetryRevision > revision ||
		marker.RetryEvidence.Validate() != nil || marker.RetryEvidence.ID != plan.grant.RemovedEvidence.ID ||
		marker.SealSHA256 != postgresStandbyAccessRetirementSealDigest(
			seal,
		) || !marker.RecordedAt.After(seal.RecordedAt) ||
		marker.RecordedAt.After(time.Now()) {
		return zero, invalidReplicationProbe()
	}
	if revision == plan.grant.Revision && (marker.RetryRevision != plan.grant.RetryRevision ||
		marker.RetryEvidence != plan.grant.RetryEvidence || marker.RecordedAt.Before(plan.grant.AdmittedAt) ||
		!marker.RecordedAt.Before(plan.grant.ExpiresAt)) {
		return zero, invalidReplicationProbe()
	}
	return entry, nil
}

func (plan postgresStandbyAccessRetirementPlan) inspectVolumeDispatches(stage *os.File,
	seal postgresStandbyAccessRetirementSeal,
) ([]postgresReplicationRetirementFile, error) {
	names, err := postgresSourceRetirementNames(stage)
	if err != nil {
		return nil, err
	}
	var entries []postgresReplicationRetirementFile
	for _, name := range names {
		if !strings.HasPrefix(name, postgresStandbyAccessRemovalDispatchPrefix) {
			continue
		}
		entry, err := plan.inspectVolumeDispatch(stage, name, seal)
		if err != nil {
			return nil, err
		}
		entries = append(entries, entry)
	}
	return entries, nil
}
