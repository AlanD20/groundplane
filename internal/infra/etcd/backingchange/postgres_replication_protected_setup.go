package backingchange

import (
	"context"
	"encoding/hex"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingcatalog"
	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const postgresReplicationProtectedSetupReviewKind = "backing-change-postgres-replication-protected-setup-review"

// PostgresReplicationProtectedSetupReview is the immutable runtime approval.
// Attempt-specific protected material is sealed only after Work starts.
type PostgresReplicationProtectedSetupReview struct {
	CandidateImage     string `json:"candidate_image"`
	SourceConfigSHA256 string `json:"source_config_sha256"`
}

type storedPostgresReplicationProtectedSetupReview struct {
	TaskID         string                                  `json:"task_id"`
	WorkID         string                                  `json:"work_id"`
	HostID         string                                  `json:"host_id"`
	Plan           workexecution.Input                     `json:"plan"`
	CandidateInput workexecution.Input                     `json:"candidate_input"`
	Review         PostgresReplicationProtectedSetupReview `json:"review"`
}

type PostgresReplicationProtectedSetupBasis struct {
	Review              PostgresReplicationProtectedSetupReview         `json:"review"`
	Plan                workexecution.Input                             `json:"plan"`
	CandidateInput      workexecution.Input                             `json:"candidate_input"`
	CandidateVolume     string                                          `json:"candidate_volume"`
	Source              change.PostgresReplicationRuntimePin            `json:"source"`
	Bridge              change.PostgresReplicationBridgeTopology        `json:"bridge"`
	Attached            change.PostgresReplicationAttachedPrivateBridge `json:"attached"`
	AttachedRevision    int64                                           `json:"attached_revision"`
	SlotReceipt         change.PostgresReplicationSlotReceipt           `json:"slot_receipt"`
	SlotReceiptRevision int64                                           `json:"slot_receipt_revision"`
	Seed                change.PostgresReplicationSeedReceipt           `json:"seed"`
	SeedEvidence        workexecution.Input                             `json:"seed_evidence"`
	SeedRevision        int64                                           `json:"seed_revision"`
}

type postgresReplicationProtectedSetup struct {
	Basis           PostgresReplicationProtectedSetupBasis
	Guards          []keyvalue.Condition
	ReviewRevision  int64
	Earliest        time.Time
	Deadline        time.Time
	AttemptDeadline time.Time
}

func postgresReplicationProtectedSetupReviewKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-protected-setup-review"
}

// PreparePostgresReplicationProtectedSetupReview is co-published with the
// reviewed runtime-change Task, slot policy, and private bridge topology.
func PreparePostgresReplicationProtectedSetupReview(task workexecution.Task, item workexecution.Item, plan change.Plan,
	review PostgresReplicationProtectedSetupReview,
) (workqueue.Change, error) {
	approved, err := plan.Reference()
	if err != nil {
		return workqueue.Change{}, err
	}
	if plan.Operation != change.ChangeRuntime || plan.PriorRuntime == nil || task.Validate() != nil ||
		item.Validate() != nil ||
		validateWork(plan, approved, task, item) != nil ||
		task.Intent != approved ||
		task.PublicationComplete ||
		task.Stop != nil ||
		task.FinishedAt != nil ||
		item.AttemptNumber != 0 ||
		item.Phase != workexecution.Waiting && item.Phase != workexecution.Ready ||
		!validPostgresReplicationProtectedSetupReview(review) {
		return workqueue.Change{}, invalidPostgresReplicationProtectedSetup()
	}
	key := postgresReplicationProtectedSetupReviewKey(item.ID)
	raw, err := encode(postgresReplicationProtectedSetupReviewKind, storedPostgresReplicationProtectedSetupReview{
		TaskID: task.ID, WorkID: item.ID, HostID: item.Placement.HostID, Plan: approved, CandidateInput: plan.CandidateInput, Review: review,
	})
	if err != nil {
		return workqueue.Change{}, err
	}
	return workqueue.Change{Conditions: []keyvalue.Condition{{Key: StateKey(item.ID)}, {Key: key}},
		Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}}}, nil
}

func (repository *Repository) loadPostgresReplicationProtectedSetup(
	ctx context.Context,
	ref AttemptRef,
	revision, verifyCandidateRevision int64,
	at time.Time,
) (postgresReplicationProtectedSetup, error) {
	var zero postgresReplicationProtectedSetup
	seed, err := repository.PreparePostgresReplicationSeedReceipt(ctx, ref, revision, verifyCandidateRevision, nil, at)
	if err != nil {
		return zero, err
	}
	bridge, err := repository.loadPostgresReplicationBridgeProgress(ctx, ref, revision, verifyCandidateRevision, at)
	if err != nil {
		return zero, err
	}
	if seed.ReplayRevision <= verifyCandidateRevision || bridge.AttachedRevision == 0 ||
		len(seed.Change.Mutations) != 0 {
		return zero, invalidPostgresReplicationProtectedSetup()
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	guards, err := JoinPostgresCredentialReadConditions(seed.Change.Conditions, bridge.Scope.Guards)
	if err != nil {
		return zero, err
	}
	binding := seed.Binding
	return repository.openPostgresReplicationProtectedSetupReview(ctx, ref, revision, verifyCandidateRevision,
		bridge.Scope.ReviewRevision, postgresReplicationProtectedSetup{Basis: PostgresReplicationProtectedSetupBasis{
			Plan: binding.SlotReceipt.Intent.Effect.Plan, CandidateInput: binding.CandidateInput, CandidateVolume: binding.CandidateVolume,
			Source: binding.Source, Bridge: bridge.Scope.Topology, Attached: bridge.Attached, AttachedRevision: bridge.AttachedRevision,
			SlotReceipt: binding.SlotReceipt, SlotReceiptRevision: binding.SlotReceiptRevision, Seed: seed.Receipt,
			SeedEvidence: seed.Evidence, SeedRevision: seed.ReplayRevision,
		}, Guards: guards, Earliest: laterPostgresReplicationProtectedSetupInstant(seed.RecordedAt, bridge.AttachedRecordedAt),
			Deadline: bridge.Scope.Deadline, AttemptDeadline: loaded.view.Attempt.Attempt.Deadline})
}

func (repository *Repository) openPostgresReplicationProtectedSetupReview(ctx context.Context, ref AttemptRef, revision,
	verifyCandidateRevision, reviewRevision int64, setup postgresReplicationProtectedSetup,
) (postgresReplicationProtectedSetup, error) {
	var zero postgresReplicationProtectedSetup
	key := postgresReplicationProtectedSetupReviewKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	row := rows[0]
	saved, err := decode[storedPostgresReplicationProtectedSetupReview](
		postgresReplicationProtectedSetupReviewKind,
		row,
		key,
		revision,
	)
	if err != nil || row.Version != 1 || row.ModRevision != reviewRevision ||
		row.ModRevision >= verifyCandidateRevision ||
		saved.TaskID != ref.TaskID ||
		saved.WorkID != ref.WorkID ||
		saved.HostID != ref.Executor.HostID ||
		saved.Plan != setup.Basis.Plan ||
		saved.CandidateInput != setup.Basis.CandidateInput ||
		!validPostgresReplicationProtectedSetupReview(saved.Review) ||
		saved.Review.SourceConfigSHA256 != setup.Basis.Source.ConfigHash {
		return zero, invalidPostgresReplicationProtectedSetup()
	}
	setup.Guards, err = JoinPostgresCredentialReadConditions(setup.Guards,
		[]keyvalue.Condition{{Key: key, ModRevision: row.ModRevision}})
	if err != nil {
		return zero, err
	}
	setup.Basis.Review, setup.ReviewRevision = saved.Review, row.ModRevision
	return setup, nil
}

func laterPostgresReplicationProtectedSetupInstant(first, second time.Time) time.Time {
	if first.Before(second) {
		return second
	}
	return first
}

func validPostgresReplicationProtectedSetupReview(review PostgresReplicationProtectedSetupReview) bool {
	return postgres16protocol.ValidDatabaseImage(review.CandidateImage) &&
		backingcatalog.ValidPinnedImage(review.CandidateImage) &&
		validPostgresReplicationProtectedSetupDigest(review.SourceConfigSHA256)
}

func validPostgresReplicationProtectedSetupDigest(digest string) bool {
	decoded, err := hex.DecodeString(digest)
	return err == nil && len(decoded) == 32 && strings.ToLower(digest) == digest && digest != strings.Repeat("0", 64)
}

func invalidPostgresReplicationProtectedSetup() error {
	return conflict(
		"PostgreSQL protected replication setup requires the exact reviewed materials and retained private replication authority",
	)
}
