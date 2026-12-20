package backingservices

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/imagefence"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/networkreservations"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/zones"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const managedPostgresAdoptionPlanKind = "backing-managed-postgres-adoption-plan"

type managedPostgresAdoptionReservation struct {
	ProjectID  string               `json:"project_id"`
	Approved   workexecution.Input  `json:"approved"`
	Plan       []byte               `json:"plan"`
	Conditions []keyvalue.Condition `json:"conditions"`
}

func ManagedPostgresAdoptionReservationKey(projectID string) string {
	return "/v1/records/backing-managed-postgres-adoption-plans/" + projectID
}

// ManagedPostgresAdoptionConditionsSHA256 hashes the exact ordered CAS set
// sealed by the Controller and checked by native reservation.
func ManagedPostgresAdoptionConditionsSHA256(conditions []keyvalue.Condition, revision int64) (string, error) {
	if revision <= 0 || len(conditions) == 0 || len(conditions) >= keyvalue.MaximumOperations {
		return "", invalidManagedPostgresAdoptionReservation()
	}
	for i, condition := range conditions {
		if condition.Key == "" || condition.Prefix || condition.ModRevision < 0 || condition.ModRevision > revision ||
			i > 0 && condition.Key <= conditions[i-1].Key {
			return "", invalidManagedPostgresAdoptionReservation()
		}
	}
	raw, err := json.Marshal(conditions)
	if err != nil {
		return "", errs.Wrap(errs.KindInternal, err)
	}
	digest := sha256.Sum256(raw)
	return hex.EncodeToString(digest[:]), nil
}

// ReadManagedPostgresAdoptionUpstream selects the unused subnet from the
// incumbent's existing Zone index without altering the consumer Zone.
func (repository *Repository) ReadManagedPostgresAdoptionUpstream(ctx context.Context, owner BackupOwner,
	upstreamID string,
) (networkreservations.ManagedPostgresNetworkPreparation, error) {
	var zero networkreservations.ManagedPostgresNetworkPreparation
	if repository == nil || owner.Adapter != "postgres" || owner.AdapterVersion != "16" || owner.ReadRevision <= 0 {
		return zero, invalidManagedPostgresAdoptionReservation()
	}
	projection, found, err := blueprints.ReadCurrentProjection(
		ctx,
		repository.store,
		owner.EnvironmentID,
		owner.ReadRevision,
	)
	if err != nil {
		return zero, err
	}
	if !found || projection.ReadRevision != owner.ReadRevision ||
		projection.Record.RenderGeneration != owner.RenderGeneration ||
		projection.Record.ManagedPostgresProvision != nil ||
		len(projection.Record.DesiredZones) != 1 {
		return zero, invalidManagedPostgresAdoptionReservation()
	}
	zone := projection.Record.DesiredZones[0]
	if zone.EnvironmentID != owner.EnvironmentID || zone.Desired.ID != owner.BackingNetworkID {
		return zero, invalidManagedPostgresAdoptionReservation()
	}
	consumer, err := zones.NewRecord(zone.EnvironmentID, zone.Desired)
	if err != nil {
		return zero, err
	}
	return networkreservations.NewPlanner(repository.store).
		PrepareManagedPostgresAdoptionUpstream(ctx, owner.Environment,
			consumer, upstreamID, owner.ReadRevision)
}

// PrepareManagedPostgresAdoptionReservation returns the two writes that must
// commit together with native Work admission. A historical read remains safe:
// the transaction must still match each reviewed row and both absent owners.
func (repository *Repository) PrepareManagedPostgresAdoptionReservation(ctx context.Context, encoded []byte,
	approved workexecution.Input, conditions []keyvalue.Condition, volumeRoot string,
) (workqueue.Change, error) {
	var zero workqueue.Change
	if repository == nil || keyvalue.ValidateContext(ctx) != nil {
		return zero, invalidManagedPostgresAdoptionReservation()
	}
	plan, err := executionplan.OpenManagedPostgresAdoptionPlan(encoded, approved, volumeRoot)
	if err != nil {
		return zero, err
	}
	digest, err := ManagedPostgresAdoptionConditionsSHA256(conditions, plan.ReadRevision)
	if err != nil || digest != plan.ConditionsSHA256 ||
		!slices.ContainsFunc(
			conditions,
			func(condition keyvalue.Condition) bool { return condition.Key == imagefence.Key },
		) {
		return zero, invalidManagedPostgresAdoptionReservation()
	}
	target, err := executionplan.OpenPostgresRecoveryCatalogTarget(plan.PriorBytes, plan.Prior, volumeRoot)
	if err != nil {
		return zero, err
	}
	prior := target.Predecessor.Target
	owner, err := repository.ReadBackupOwner(ctx, prior.ProjectID, plan.ReadRevision)
	if err != nil {
		return zero, err
	}
	if owner.EnvironmentID != prior.EnvironmentID || owner.ServiceID != prior.ServiceID ||
		owner.RenderGeneration != prior.RenderGeneration || owner.BackingNetworkID != plan.Preflight.ConsumerNetworkID ||
		!owner.OwnsRetainedVolume(prior.DataVolumeID, prior.DataVolumeKey) {
		return zero, invalidManagedPostgresAdoptionReservation()
	}
	for _, current := range owner.Conditions {
		if !slices.Contains(conditions, current) {
			return zero, invalidManagedPostgresAdoptionReservation()
		}
	}
	upstream, err := repository.ReadManagedPostgresAdoptionUpstream(ctx, owner, plan.UpstreamNetworkID)
	if err != nil {
		return zero, err
	}
	selection := upstream.Networks
	if !slices.Contains(conditions, upstream.Change.Conditions[0]) ||
		selection.Consumer.Desired.Subnet != plan.Preflight.ConsumerSubnet.String() ||
		selection.Upstream.Desired.Subnet != plan.UpstreamSubnet.String() ||
		selection.PrimaryIP != plan.PrimaryUpstreamIP || selection.ProxyIP != plan.ProxyUpstreamIP || selection.SpareIP != plan.SpareIP {
		return zero, invalidManagedPostgresAdoptionReservation()
	}
	if err := keyvalue.CheckExactConditions(ctx, repository.store, conditions, plan.ReadRevision); err != nil {
		return zero, err
	}
	return repository.prepareReviewedManagedPostgresAdoption(ctx, owner, encoded, approved, conditions, upstream)
}

func (repository *Repository) prepareReviewedManagedPostgresAdoption(ctx context.Context, owner BackupOwner,
	encoded []byte, approved workexecution.Input, conditions []keyvalue.Condition,
	upstream networkreservations.ManagedPostgresNetworkPreparation,
) (workqueue.Change, error) {
	var zero workqueue.Change
	key := ManagedPostgresAdoptionReservationKey(owner.ProjectID)
	installation := keyvalue.Condition{Key: ManagedPostgresInstallationKey(owner.ProjectID)}
	if !slices.Contains(conditions, installation) ||
		slices.ContainsFunc(conditions, func(condition keyvalue.Condition) bool { return condition.Key == key }) {
		return zero, invalidManagedPostgresAdoptionReservation()
	}
	read, err := repository.store.GetMany(
		ctx,
		keyvalue.GetManyRequest{Revision: owner.ReadRevision, Keys: []string{key, installation.Key}},
	)
	if err != nil {
		return zero, err
	}
	if read == nil || read.ReadRevision != owner.ReadRevision || len(read.Values) != 2 {
		return zero, invalidManagedPostgresAdoptionReservation()
	}
	defer keyvalue.ClearValues(read.Values)
	if read.Values[0] != nil || read.Values[1] != nil {
		return zero, invalidManagedPostgresAdoptionReservation()
	}
	value, err := recordcodec.Encode(
		managedPostgresAdoptionPlanKind,
		managedPostgresAdoptionReservation{
			ProjectID:  owner.ProjectID,
			Approved:   approved,
			Plan:       encoded,
			Conditions: conditions,
		},
	)
	if err != nil {
		return zero, err
	}
	return workqueue.Change{
		Conditions: append(slices.Clone(conditions), keyvalue.Condition{Key: key}),
		Mutations: append(
			upstream.Change.Mutations,
			keyvalue.Mutation{Type: keyvalue.MutationPut, Key: key, Value: value},
		),
	}, nil
}

// ReadManagedPostgresAdoptionReservation reopens the immutable planning
// witness at the Work claim's original atomic publication revision.
func (repository *Repository) ReadManagedPostgresAdoptionReservation(ctx context.Context,
	projectID string, approved workexecution.Input, publishedAt int64, volumeRoot string,
) (executionplan.ManagedPostgresAdoptionPlan, keyvalue.Condition, error) {
	read, err := repository.readManagedPostgresAdoptionReservation(
		ctx,
		projectID,
		approved,
		publishedAt,
		publishedAt,
		volumeRoot,
	)
	return read.plan, read.guard, err
}

type managedAdoptionReservationSnapshot struct {
	plan   executionplan.ManagedPostgresAdoptionPlan
	prior  executionplan.PostgresRecoveryCatalogTarget
	guard  keyvalue.Condition
	source []keyvalue.Condition
}

func (repository *Repository) readManagedPostgresAdoptionReservation(ctx context.Context,
	projectID string, approved workexecution.Input, readRevision, publishedAt int64, volumeRoot string,
) (managedAdoptionReservationSnapshot, error) {
	var zero managedAdoptionReservationSnapshot
	if repository == nil || keyvalue.ValidateContext(ctx) != nil || ids.Validate(ids.KindProject, projectID) != nil ||
		approved.Validate() != nil || publishedAt <= 0 || readRevision < publishedAt {
		return zero, invalidManagedPostgresAdoptionReservation()
	}
	key := ManagedPostgresAdoptionReservationKey(projectID)
	read, err := repository.store.GetMany(ctx, keyvalue.GetManyRequest{Revision: readRevision, Keys: []string{key}})
	if err != nil {
		return zero, err
	}
	if read == nil || read.ReadRevision != readRevision || len(read.Values) != 1 {
		return zero, invalidManagedPostgresAdoptionReservation()
	}
	defer keyvalue.ClearValues(read.Values)
	row := read.Values[0]
	if row == nil || row.Key != key || row.Version != 1 || row.ModRevision != publishedAt {
		return zero, invalidManagedPostgresAdoptionReservation()
	}
	reservation, err := recordcodec.Decode[managedPostgresAdoptionReservation](
		row.Value,
		managedPostgresAdoptionPlanKind,
	)
	if err != nil || reservation.ProjectID != projectID || reservation.Approved != approved {
		return zero, invalidManagedPostgresAdoptionReservation()
	}
	plan, err := executionplan.OpenManagedPostgresAdoptionPlan(reservation.Plan, approved, volumeRoot)
	if err != nil || plan.ReadRevision >= publishedAt {
		return zero, invalidManagedPostgresAdoptionReservation()
	}
	digest, err := ManagedPostgresAdoptionConditionsSHA256(reservation.Conditions, plan.ReadRevision)
	if err != nil || digest != plan.ConditionsSHA256 {
		return zero, invalidManagedPostgresAdoptionReservation()
	}
	target, err := executionplan.OpenPostgresRecoveryCatalogTarget(plan.PriorBytes, plan.Prior, volumeRoot)
	if err != nil || target.Predecessor.Target.ProjectID != projectID {
		return zero, invalidManagedPostgresAdoptionReservation()
	}
	if err := networkreservations.NewPlanner(repository.store).VerifyManagedPostgresAdoptionUpstream(ctx,
		target.Predecessor.Target.EnvironmentID, plan.Preflight.ConsumerNetworkID, plan.UpstreamNetworkID,
		plan.Preflight.ConsumerSubnet, plan.UpstreamSubnet, readRevision, publishedAt); err != nil {
		return zero, err
	}
	return managedAdoptionReservationSnapshot{plan: plan, prior: target,
		guard: keyvalue.Condition{Key: key, ModRevision: publishedAt}, source: reservation.Conditions}, nil
}

func invalidManagedPostgresAdoptionReservation() error {
	return errs.New(
		errs.KindStateConflict,
		"Managed PostgreSQL adoption reservation differs from the reviewed Direct owner and Zone index",
	)
}
