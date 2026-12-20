package backingservices

import (
	"context"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const managedPostgresInstallKind = "backing-managed-postgres-installation"

type ManagedPostgresInstallation struct {
	Topology        backingchange.ManagedPostgresTopology `json:"topology"`
	InstalledBy     workexecution.Attempt                 `json:"installed_by"`
	AdoptionTaskID  string                                `json:"adoption_task_id,omitempty"`
	PromotionTaskID string                                `json:"promotion_task_id,omitempty"`
	RollbackTaskID  string                                `json:"rollback_task_id,omitempty"`
	RecoveryTaskID  string                                `json:"recovery_task_id,omitempty"`
}

type ManagedPostgresInstallationSnapshot struct {
	Installation   ManagedPostgresInstallation
	Reference      workexecution.Input
	ReadRevision   int64
	Revision       int64
	Version        int64
	Previous       *ManagedPostgresPreviousInstallation
	AdoptionHolder *backingchange.ManagedPostgresAdoptionHolder
	// PromotionRevision remains the logical publication revision after a
	// physical recovery refresh. Revision guards the current installed row.
	PromotionRevision int64
	Conditions        []keyvalue.Condition
	recoveryBase      *ManagedPostgresPreviousInstallation
}

func ManagedPostgresInstallationKey(projectID string) string {
	return "/v1/records/backing-managed-postgres-installations/" + projectID
}

// PrepareManagedPostgresInstallation joins the installed topology to its
// authenticated successful native Task and exact Backing ownership. Only
// initial installation is admitted here. Updating the serving generation
// requires its own acknowledged cutover.
func PrepareManagedPostgresInstallation(owner BackupOwner, source ManagedPostgresInstallation, envoyReadback []byte) (
	[]keyvalue.Condition, keyvalue.Mutation, error,
) {
	var zero keyvalue.Mutation
	if source.AdoptionTaskID != "" || source.PromotionTaskID != "" || source.RollbackTaskID != "" ||
		source.RecoveryTaskID != "" {
		return nil, zero, invalidManagedPostgresInstallation()
	}
	if err := validateManagedPostgresInstallation(owner, source); err != nil {
		return nil, zero, err
	}
	reference, err := backingchange.CaptureManagedPostgresInstallationEvidence(
		source.Topology,
		source.InstalledBy.Input.ID,
		envoyReadback,
	)
	if err != nil || reference != *source.InstalledBy.Result {
		return nil, zero, invalidManagedPostgresInstallation()
	}
	raw, err := recordcodec.Encode(managedPostgresInstallKind, source)
	if err != nil {
		return nil, zero, err
	}
	key := ManagedPostgresInstallationKey(owner.ProjectID)
	return append(slices.Clone(owner.Conditions), keyvalue.Condition{Key: key}),
		keyvalue.Mutation{Type: keyvalue.MutationPut, Key: key, Value: raw}, nil
}

// ReadManagedPostgresInstallation selects the currently installed topology
// from the exact owner view. Recreating a key or advancing the owned desired
// head cannot silently substitute a different listener for a reviewed plan.
func (repository *Repository) ReadManagedPostgresInstallation(ctx context.Context, owner BackupOwner) (
	ManagedPostgresInstallationSnapshot, error,
) {
	snapshot, found, err := repository.FindManagedPostgresInstallation(ctx, owner)
	if err != nil {
		return ManagedPostgresInstallationSnapshot{}, err
	}
	if !found {
		return ManagedPostgresInstallationSnapshot{}, invalidManagedPostgresInstallation()
	}
	return snapshot, nil
}

// FindManagedPostgresInstallation distinguishes exact absence from a missing
// or invalid snapshot. Only exact absence permits selecting Direct review.
func (repository *Repository) FindManagedPostgresInstallation(ctx context.Context, owner BackupOwner) (
	ManagedPostgresInstallationSnapshot, bool, error,
) {
	var zero ManagedPostgresInstallationSnapshot
	if repository == nil || keyvalue.ValidateContext(ctx) != nil || owner.ReadRevision <= 0 ||
		ids.Validate(ids.KindProject, owner.ProjectID) != nil {
		return zero, false, invalidManagedPostgresInstallation()
	}
	key := ManagedPostgresInstallationKey(owner.ProjectID)
	read, err := repository.store.GetMany(
		ctx,
		keyvalue.GetManyRequest{Revision: owner.ReadRevision, Keys: []string{key}},
	)
	if err != nil {
		return zero, false, err
	}
	if read == nil || read.ReadRevision != owner.ReadRevision || len(read.Values) != 1 {
		return zero, false, invalidManagedPostgresInstallation()
	}
	defer keyvalue.ClearValues(read.Values)
	row := read.Values[0]
	if row == nil {
		return zero, false, nil
	}
	if row.Key != key || row.Version <= 0 || row.ModRevision <= 0 || row.ModRevision > owner.ReadRevision {
		return zero, false, invalidManagedPostgresInstallation()
	}
	source, err := recordcodec.Decode[ManagedPostgresInstallation](row.Value, managedPostgresInstallKind)
	if err != nil || source.PromotionTaskID != "" && source.RollbackTaskID != "" ||
		source.AdoptionTaskID != "" && (source.PromotionTaskID != "" || source.RollbackTaskID != "") {
		return zero, false, invalidManagedPostgresInstallation()
	}
	snapshot := ManagedPostgresInstallationSnapshot{
		Installation: source,
		ReadRevision: read.ReadRevision,
		Revision:     row.ModRevision,
		Version:      row.Version,
		Conditions: append(
			slices.Clone(owner.Conditions),
			keyvalue.Condition{Key: key, ModRevision: row.ModRevision},
		),
	}
	if source.RecoveryTaskID != "" {
		recovered, err := repository.readManagedPostgresRecovery(ctx, owner, snapshot)
		return recovered, err == nil, err
	}
	if source.RollbackTaskID != "" {
		rollback, err := repository.readManagedPostgresRollbackInstallation(ctx, owner, snapshot)
		return rollback, err == nil, err
	}
	if source.PromotionTaskID != "" {
		promoted, err := repository.readManagedPostgresPromotion(ctx, owner, snapshot)
		if err == nil {
			promoted.PromotionRevision = snapshot.Revision
		}
		return promoted, err == nil, err
	}
	if source.AdoptionTaskID != "" {
		adopted, err := repository.readManagedPostgresAdoptionInstallation(ctx, owner, snapshot)
		return adopted, err == nil, err
	}
	if row.Version != 1 || validateManagedPostgresInstallation(owner, source) != nil {
		return zero, false, invalidManagedPostgresInstallation()
	}
	snapshot.Reference = *source.InstalledBy.Result
	return snapshot, true, nil
}

func validateManagedPostgresInstallation(owner BackupOwner, source ManagedPostgresInstallation) error {
	prior, attempt := source.Topology.Primary, source.InstalledBy
	if owner.Adapter != "postgres" || owner.AdapterVersion != "16" || owner.ReadRevision <= 0 ||
		source.Topology.RenderGeneration != owner.RenderGeneration ||
		!slices.Contains(
			owner.Conditions,
			keyvalue.Condition{Key: blueprints.EnvironmentBlueprintHeadKey(owner.EnvironmentID),
				ModRevision: source.Topology.OwnerHeadRevision},
		) || prior.ProjectID != owner.ProjectID || prior.EnvironmentID != owner.EnvironmentID ||
		source.Topology.ConsumerNetwork.ID != owner.BackingNetworkID || source.Topology.ServiceID != owner.ServiceID || prior.ServiceID == owner.ServiceID ||
		source.Topology.Proxy.ServiceID == owner.ServiceID || !owner.OwnsRetainedVolume(prior.DataVolumeID, prior.DataVolumeKey) ||
		attempt.Validate() != nil || attempt.Direction != workexecution.Forward || attempt.Executor.Executor != workexecution.Agent ||
		attempt.Executor.HostID != source.Topology.HostID || attempt.StartedAt == nil || attempt.FinishedAt == nil ||
		prior.AppliedPlanID != attempt.Input.ID || source.Topology.Proxy.AppliedPlanID != attempt.Input.ID ||
		prior.StartedAt.Before(*attempt.StartedAt) || source.Topology.Proxy.StartedAt.Before(*attempt.StartedAt) ||
		attempt.Outcome != workexecution.Succeeded || attempt.Result == nil || source.Topology.ObservedAt.Before(*attempt.StartedAt) ||
		source.Topology.ObservedAt.After(*attempt.FinishedAt) {
		return invalidManagedPostgresInstallation()
	}
	reference, err := source.Topology.Reference(attempt.Input.ID)
	if err != nil || reference != *attempt.Result || reference == attempt.Input {
		return invalidManagedPostgresInstallation()
	}
	return nil
}

func invalidManagedPostgresInstallation() error {
	return errs.New(
		errs.KindStateConflict,
		"Managed PostgreSQL requires its exact installed proxy, private bridge and active primary",
	)
}
