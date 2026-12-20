package backingchange

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

const PostgresReplicationSeedHelperRetirementWindow = 15 * time.Second

// PostgresReplicationSeedHelperPreflight identifies a created-only helper.
// A zero Helper represents a positive lookup of the deterministic name.
type PostgresReplicationSeedHelperPreflight struct {
	SlotReceiptRevision int64                         `json:"slot_receipt_revision"`
	Helper              PostgresReplicationSeedLaunch `json:"helper,omitzero"`
	ObservedAt          time.Time                     `json:"observed_at"`
}

func (before PostgresReplicationSeedHelperPreflight) Validate(original workexecution.Attempt,
	receipt PostgresReplicationSlotReceipt, receiptRevision int64, receiptEvidence workexecution.Input,
) error {
	if original.Validate() != nil || original.StartedAt == nil || original.Direction != workexecution.Forward ||
		original.Executor.Executor != workexecution.Agent || receipt.Intent.Effect.Plan != original.Input ||
		receipt.Intent.TaskID != original.TaskID || receipt.Intent.WorkItemID != original.WorkItemID || receipt.Intent.AttemptID != original.ID ||
		receipt.GrantRevision <= 0 || receiptRevision <= receipt.GrantRevision || before.SlotReceiptRevision != receiptRevision ||
		receiptEvidence.Validate() != nil || receiptEvidence.ID != original.Input.ID ||
		!validPostgresReplicationCleanupInstant(before.ObservedAt) || before.ObservedAt.Before(original.Deadline) {
		return invalidPostgresReplication()
	}
	if before.Helper == (PostgresReplicationSeedLaunch{}) {
		return nil
	}
	helper, effect := before.Helper, receipt.Intent.Effect
	if helper.Validate(original.ID) != nil || helper.SlotReceiptRevision != receiptRevision ||
		helper.SlotReceiptEvidence != receiptEvidence ||
		helper.CandidateInput != effect.CandidateInput ||
		helper.CandidateVolume != effect.Target.VolumeID ||
		!validPostgresReplicationCleanupInstant(helper.ObservedAt) ||
		helper.ObservedAt.Before(original.Deadline) ||
		helper.ObservedAt.After(before.ObservedAt) {
		return invalidPostgresReplication()
	}
	return nil
}

// PostgresReplicationSeedHelperGrant permits one non-force removal of an
// exact created-only helper. Replay only permits verification of its absence.
type PostgresReplicationSeedHelperGrant struct {
	Preflight  PostgresReplicationSeedHelperPreflight `json:"preflight"`
	Actor      workexecution.Identity                 `json:"actor"`
	Revision   int64                                  `json:"revision"`
	AdmittedAt time.Time                              `json:"admitted_at"`
	ExpiresAt  time.Time                              `json:"expires_at"`
	Replay     bool                                   `json:"replay"`
}

func (grant PostgresReplicationSeedHelperGrant) Validate(
	original workexecution.Attempt,
	receipt PostgresReplicationSlotReceipt,
	receiptRevision int64,
	receiptEvidence workexecution.Input,
	actor workexecution.Identity,
) error {
	if grant.Preflight.Validate(original, receipt, receiptRevision, receiptEvidence) != nil ||
		grant.Revision <= receiptRevision ||
		!validPostgresReplicationCleanupActor(original.Executor, grant.Actor) ||
		!validPostgresReplicationCleanupActor(original.Executor, actor) ||
		grant.Actor != actor && (!grant.Replay || grant.Actor.Generation >= actor.Generation) ||
		!validPostgresReplicationCleanupInstant(grant.AdmittedAt) ||
		!validPostgresReplicationCleanupInstant(grant.ExpiresAt) ||
		grant.AdmittedAt.Before(grant.Preflight.ObservedAt) ||
		grant.AdmittedAt.Sub(grant.Preflight.ObservedAt) > PostgresReplicationSeedHelperRetirementWindow ||
		!grant.ExpiresAt.After(grant.AdmittedAt) ||
		grant.ExpiresAt.Sub(grant.AdmittedAt) > PostgresReplicationSeedHelperRetirementWindow {
		return invalidPostgresReplication()
	}
	return nil
}

// PostgresReplicationSeedHelperRetired acknowledges the positive absence of
// the helper name and, when admitted, its full container ID.
type PostgresReplicationSeedHelperRetired struct {
	GrantRevision int64                  `json:"grant_revision"`
	Actor         workexecution.Identity `json:"actor"`
	ObservedAt    time.Time              `json:"observed_at"`
}

func (retired PostgresReplicationSeedHelperRetired) Validate(
	grant PostgresReplicationSeedHelperGrant,
	actor workexecution.Identity,
) error {
	if grant.Revision <= 0 || retired.GrantRevision != grant.Revision || retired.Actor != actor ||
		actor.Validate() != nil ||
		!validPostgresReplicationCleanupInstant(retired.ObservedAt) ||
		retired.ObservedAt.Before(grant.AdmittedAt) ||
		actor != grant.Actor && retired.ObservedAt.Before(grant.ExpiresAt) {
		return invalidPostgresReplication()
	}
	return nil
}
