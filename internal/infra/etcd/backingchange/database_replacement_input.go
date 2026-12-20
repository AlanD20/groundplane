package backingchange

import (
	"context"
	"path/filepath"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/backingcatalog"
	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupplanning"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// PrepareDatabaseReplacementInputs persists the approved source and the full
// consumer closure. Excluded consumers retain claims even though their
// credentials cannot be provisioned on the candidate primary.
func PrepareDatabaseReplacementInputs(item workexecution.Item, plan change.Plan,
	selected backupplanning.DatabaseReplacementSelection, exclusions workexecution.Input, runtime, priorRuntime []byte,
) (workqueue.Change, error) {
	owner := selected.Backing
	approval, err := plan.Reference()
	if err != nil {
		return workqueue.Change{}, err
	}
	if plan.Operation != change.ReplaceWithDatabase || plan.Mode != change.Direct || plan.PriorRuntime == nil ||
		item.Validate() != nil || item.Operation != workexecution.BackingChange || item.TargetID != plan.Service ||
		item.Input == nil || *item.Input != approval || plan.Service != owner.ServiceID ||
		plan.BackingProject != owner.ProjectID || plan.Environment != owner.EnvironmentID ||
		plan.RecoveryPoint != selected.Point.Record.ID || plan.Database != selected.Database.Database ||
		selected.Postgres == nil || item.Placement.HostID != selected.Primary.HostID ||
		plan.PriorRuntime.SHA256 != selected.Postgres.Target.PriorReference.SHA256 ||
		!matchesDatabaseReplacementClaims(item.Claims, plan, selected.Consumers) {
		return workqueue.Change{}, conflict("database replacement input differs from its owned Task and review")
	}
	raw, err := sealDatabaseReplacementArtifact(plan, selected, exclusions)
	if err != nil {
		return workqueue.Change{}, err
	}
	defer clear(raw)
	inputs := InstanceInputs{Artifact: raw, Runtime: runtime, PriorRuntime: priorRuntime, Access: selected.Consumers,
		ReplacementCatalog: selected.Postgres}
	instance, predecessor, err := inputs.validate(plan, item.Placement.HostID)
	if err != nil {
		return workqueue.Change{}, err
	}
	if instance.GetCompose().GetAuthorizedVolumeDir() != owner.Environment.VolumeDir || predecessor.Runtime == nil ||
		predecessor.Runtime.ConsumerNetworkID != owner.BackingNetworkID || predecessor.Runtime.ServingRevision > owner.ReadRevision {
		return workqueue.Change{}, conflict("database replacement changed the reviewed storage or consumer network")
	}
	return encodeInstanceInputChange(item.ID, inputs)
}

// PrepareManagedDatabaseReplacementInputs publishes the isolated candidate,
// installed endpoint, and reviewed catalog as one native authority.
func PrepareManagedDatabaseReplacementInputs(
	ctx context.Context,
	backings *backingservices.Repository,
	item workexecution.Item,
	selected backupplanning.DatabaseReplacementSelection,
	prepared executionplan.ManagedPostgresPreparation,
	exclusions workexecution.Input,
) (workqueue.Change, error) {
	plan, authority, owner := prepared.Plan, prepared.Authority, selected.Backing
	approval, err := plan.Reference()
	if err != nil {
		return workqueue.Change{}, err
	}
	if backings == nil || keyvalue.ValidateContext(ctx) != nil || plan.Operation != change.ReplaceWithDatabase ||
		plan.Mode != change.Managed || plan.PriorRuntime == nil || item.Validate() != nil ||
		item.Operation != workexecution.BackingChange || item.TargetID != plan.Service || item.Input == nil || *item.Input != approval ||
		owner.Adapter != "postgres" || owner.AdapterVersion != "16" || owner.ServiceID != plan.Service ||
		owner.ProjectID != plan.BackingProject || owner.EnvironmentID != plan.Environment ||
		selected.Point.Record.ID != plan.RecoveryPoint || selected.Database.Database != plan.Database || selected.Postgres == nil ||
		item.Placement.HostID != authority.HostID || item.Placement.HostID != selected.Primary.HostID ||
		!matchesDatabaseReplacementClaims(item.Claims, plan, selected.Consumers) {
		return workqueue.Change{}, invalidManagedPostgresInstanceInputs()
	}
	installed, err := backings.ReadManagedPostgresInstallation(ctx, owner)
	if err != nil {
		return workqueue.Change{}, err
	}
	catalog := selected.Postgres.Target.Managed
	installationKey := backingservices.ManagedPostgresInstallationKey(owner.ProjectID)
	if installed.Revision != catalog.InstallationRevision || installed.Reference != catalog.InstallationReference ||
		catalog != selected.Inventory.Managed || installed.Installation.Topology != catalog.Topology ||
		!slices.Contains(
			selected.Conditions,
			keyvalue.Condition{Key: installationKey, ModRevision: installed.Revision},
		) {
		return workqueue.Change{}, invalidManagedPostgresInstanceInputs()
	}
	prior, err := captureManagedPostgresInstancePredecessor(plan, authority, owner, installed)
	if err != nil {
		return workqueue.Change{}, err
	}
	defer clear(prior)
	artifact, err := sealDatabaseReplacementArtifact(plan, selected, exclusions)
	if err != nil {
		return workqueue.Change{}, err
	}
	defer clear(artifact)
	inputs := InstanceInputs{
		Artifact:           artifact,
		Runtime:            prepared.RuntimeInput,
		PriorRuntime:       prior,
		Access:             selected.Consumers,
		ReplacementCatalog: selected.Postgres,
	}
	runtime, err := openManagedDatabaseReplacementInputs(
		plan,
		authority,
		prepared.AuthorityInput,
		item.Placement.HostID,
		inputs,
	)
	if err != nil {
		return workqueue.Change{}, err
	}
	if runtime.GetCompose().GetAuthorizedVolumeDir() != owner.Environment.VolumeDir {
		return workqueue.Change{}, invalidManagedPostgresInstanceInputs()
	}
	endpoint, err := PrepareManagedEndpointPublication(item, plan, authority, prepared.AuthorityInput)
	if err != nil {
		return workqueue.Change{}, err
	}
	stored, err := encodeInstanceInputChange(item.ID, inputs)
	if err != nil {
		keyvalue.ClearMutationValues(endpoint.Mutations)
		return workqueue.Change{}, err
	}
	joined, err := workqueue.JoinChanges(endpoint, stored, workqueue.Change{Conditions: installed.Conditions})
	if err != nil {
		keyvalue.ClearMutationValues(endpoint.Mutations)
		keyvalue.ClearMutationValues(stored.Mutations)
		return workqueue.Change{}, err
	}
	return joined, nil
}

func sealDatabaseReplacementArtifact(plan change.Plan, selected backupplanning.DatabaseReplacementSelection,
	exclusions workexecution.Input,
) ([]byte, error) {
	artifact, err := selected.PostgresLogicalArtifact(plan.CandidateVolume, plan.Consumers, exclusions)
	if err != nil {
		return nil, err
	}
	raw, ref, err := executionplan.CaptureBackupInstanceRestoreArtifact(plan.RestoreArtifact.ID, artifact)
	if err != nil {
		return nil, err
	}
	if ref != *plan.RestoreArtifact {
		clear(raw)
		return nil, conflict("database replacement source or exclusions changed since review")
	}
	return raw, nil
}

func openManagedDatabaseReplacementInputs(
	plan change.Plan,
	authority change.ManagedEndpointAuthority,
	approved workexecution.Input,
	hostID string,
	inputs InstanceInputs,
) (*agentpb.BackingInstanceRuntime, error) {
	if plan.Operation != change.ReplaceWithDatabase || plan.Mode != change.Managed || plan.PriorRuntime == nil ||
		plan.RestoreArtifact == nil || len(inputs.PriorAbsence) != 0 || inputs.ReplacementCatalog == nil {
		return nil, invalidManagedPostgresInstanceInputs()
	}
	topology, err := executionplan.OpenManagedPostgresPredecessor(plan, authority, inputs.PriorRuntime)
	if err != nil {
		return nil, err
	}
	runtime, err := executionplan.OpenManagedPostgresPreparation(plan, authority, approved, hostID, inputs.Runtime)
	if err != nil {
		return nil, err
	}
	artifact, err := executionplan.OpenBackupInstanceRestoreArtifact(inputs.Artifact, *plan.RestoreArtifact)
	if err != nil {
		return nil, err
	}
	if err := validateDatabaseReplacementInput(plan, artifact, runtime, inputs.Access); err != nil {
		return nil, err
	}
	catalog := inputs.ReplacementCatalog
	dir := runtime.GetCompose().GetAuthorizedVolumeDir()
	volumeRoot := filepath.Dir(filepath.Dir(filepath.Dir(dir)))
	if catalog.Target.Validate(volumeRoot) != nil ||
		catalog.Target.Managed.InstallationReference != *plan.PriorRuntime ||
		catalog.Target.Managed.Topology != topology ||
		catalog.Target.Predecessor.AuthorizedVolumeDirectory != dir ||
		catalog.Storage != topology.PrimaryStorage ||
		catalog.SQLPrimary.Validate() != nil ||
		catalog.CatalogSHA256 == (postgres16protocol.Digest{}) {
		return nil, invalidManagedPostgresInstanceInputs()
	}
	return runtime, nil
}

func validateDatabaseReplacementCatalog(plan change.Plan, prior *change.DirectPredecessor,
	catalog *backupplanning.PostgresDatabaseReplacementEvidence,
) error {
	if prior == nil || prior.Target.Engine != change.Postgres || catalog == nil ||
		catalog.Target.Predecessor != *prior ||
		catalog.Target.PriorReference.Validate() != nil ||
		catalog.Target.PriorReference.SHA256 != plan.PriorRuntime.SHA256 ||
		!catalog.Storage.Valid() ||
		catalog.SQLPrimary.Validate() != nil ||
		catalog.CatalogSHA256 == (postgres16protocol.Digest{}) {
		return conflict("database replacement requires the exact reviewed PostgreSQL catalog and predecessor")
	}
	return nil
}

func matchesDatabaseReplacementClaims(claims []workexecution.Claim, plan change.Plan,
	access []backupplanning.InstanceRestoreConsumer,
) bool {
	expected := map[string]bool{plan.Service: true, plan.Environment: true}
	for _, consumer := range access {
		expected[consumer.EnvironmentID] = true
	}
	if len(claims) != len(expected) {
		return false
	}
	for _, claim := range claims {
		if !expected[claim.ScopeID] || claim != (workexecution.Claim{ScopeID: claim.ScopeID}) {
			return false
		}
		delete(expected, claim.ScopeID)
	}
	return true
}

func validateDatabaseReplacementInput(plan change.Plan, artifact *agentpb.BackupInstanceRestoreArtifact,
	runtime *agentpb.BackingInstanceRuntime, access []backupplanning.InstanceRestoreConsumer,
) error {
	logical := artifact.GetPostgresLogicalReplacement()
	if err := executionplan.ValidateBackupInstanceRestoreArtifactForPlan(plan, artifact); err != nil {
		return err
	}
	if (plan.Mode != change.Direct && plan.Mode != change.Managed) || plan.PriorRuntime == nil ||
		!backingcatalog.ValidImage("postgres", "16", runtime.GetImageReference()) {
		return conflict("database replacement requires its exact PostgreSQL runtime")
	}
	attachIDs := slices.Clone(logical.GetRetainedConsumerAttachIds())
	for _, excluded := range logical.GetExcludedDatabases() {
		attachIDs = append(attachIDs, excluded.GetConsumerAttachIds()...)
	}
	slices.Sort(attachIDs)
	attachIDs = slices.Compact(attachIDs)
	if len(attachIDs) != len(access) {
		return conflict("database replacement lost a reviewed consumer")
	}
	for index, consumer := range access {
		if consumer.AttachID != attachIDs[index] {
			return conflict("database replacement consumer closure differs from the sealed exclusions")
		}
		if consumer.AttachID == logical.GetSourceAttachId() &&
			(consumer.ServiceID != logical.GetSourceConsumerServiceId() ||
				consumer.EnvironmentID != logical.GetSourceEnvironmentId() || consumer.ProjectID != logical.GetSourceProjectId() ||
				consumer.TenantID != logical.GetSourceTenantId()) {
			return conflict("database replacement lost the point's source consumer")
		}
	}
	return nil
}
