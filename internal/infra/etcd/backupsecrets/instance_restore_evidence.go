package backupsecrets

import (
	"context"
	"crypto/sha256"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	changestore "github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backuppolicy"
	connectorrecord "github.com/AlanD20/groundplane/internal/infra/etcd/connectors"
	deletionrecord "github.com/AlanD20/groundplane/internal/infra/etcd/deletions"
	hierarchyrecord "github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type InstanceRestoreWorkEvidence struct {
	Evidence   Evidence
	Attempt    workexecution.Attempt
	Plan       backingchange.Plan
	Effect     backingchange.Effect
	Artifact   []byte
	Purposes   []agentpb.BackupSecretSlotPurpose
	Conditions []keyvalue.Condition
}

// ResolveInstanceRestoreWorkEvidence opens only encrypted evidence. A caller
// must commit the credential delivery grant with every returned condition
// before opening plaintext. No predecessor runtime or credential is selected.
func (reader *Reader) ResolveInstanceRestoreWorkEvidence(ctx context.Context, queue *workqueue.Repository,
	changes *changestore.Repository, authorization agentregistration.WorkAuthorization,
	claimed *agentpb.WorkAttemptIdentity, ordinal uint32,
) (InstanceRestoreWorkEvidence, error) {
	if reader == nil || reader.now == nil || queue == nil || changes == nil {
		return InstanceRestoreWorkEvidence{}, errs.New(
			errs.KindInternal,
			"Backing Service restore credential reader is unavailable",
		)
	}
	if ordinal != 0 {
		return InstanceRestoreWorkEvidence{}, errs.New(
			errs.KindStateConflict,
			"Backing Service restore has one credential source",
		)
	}
	guards, err := authorization.Conditions()
	if err != nil {
		return InstanceRestoreWorkEvidence{}, err
	}
	identity := authorization.Identity()
	attempt, err := workexecution.DecodeAgentAttempt(claimed, identity)
	if err != nil {
		return InstanceRestoreWorkEvidence{}, err
	}
	view, err := queue.ReadResume(ctx, attempt.TaskID, attempt.WorkItemID, attempt.ID, identity)
	if err != nil {
		return InstanceRestoreWorkEvidence{}, err
	}
	if !workexecution.SameAssignment(attempt, view.Attempt.Attempt) {
		return InstanceRestoreWorkEvidence{}, errs.New(
			errs.KindStateConflict,
			"Backing Service restore credential attempt changed",
		)
	}
	revision := view.Work.ReadRevision
	ref := changestore.AttemptRef{
		TaskID:    attempt.TaskID,
		WorkID:    attempt.WorkItemID,
		AttemptID: attempt.ID,
		Executor:  identity,
	}
	snapshot, err := changes.Read(ctx, ref, revision)
	if err != nil {
		return InstanceRestoreWorkEvidence{}, err
	}
	if (snapshot.Plan.Operation != backingchange.RestoreInstance && snapshot.Plan.Operation != backingchange.ReplaceWithDatabase) ||
		snapshot.Cutover.Pending == nil ||
		snapshot.Cutover.Pending.Step != backingchange.VerifyCandidate {
		return InstanceRestoreWorkEvidence{}, errs.New(
			errs.KindStateConflict,
			"Backing Service restore candidate has no pending grant",
		)
	}
	grant, err := changes.PrepareInstanceGrant(ctx, ref, revision, snapshot.Cutover.Pending.Sequence, reader.now())
	if err != nil {
		return InstanceRestoreWorkEvidence{}, err
	}
	defer keyvalue.ClearMutationValues(grant.Change.Mutations)
	if grant.ReplayRevision <= 0 || grant.Effect != *snapshot.Cutover.Pending || len(grant.Change.Mutations) != 0 {
		return InstanceRestoreWorkEvidence{}, errs.New(
			errs.KindStateConflict,
			"Backing Service restore candidate grant is uncommitted",
		)
	}
	artifact, purposes, err := executionplan.OpenBackingInstanceRestoreSecretSource(view.Attempt.Attempt, snapshot.Plan,
		grant.Effect, grant.Inputs.Artifact)
	if err != nil {
		return InstanceRestoreWorkEvidence{}, err
	}
	tracked := &credentialReadGuards{
		store:      reader.store,
		revision:   revision,
		conditions: make(map[string]keyvalue.Condition),
	}
	local := &Reader{store: tracked, now: reader.now}
	evidence, err := local.readInstanceRestoreCredentialRecords(ctx, revision, artifact)
	if err != nil {
		return InstanceRestoreWorkEvidence{}, err
	}
	guards = append(guards, grant.Change.Conditions...)
	guards = append(guards, tracked.sortedConditions()...)
	return InstanceRestoreWorkEvidence{Evidence: evidence, Attempt: view.Attempt.Attempt, Plan: snapshot.Plan,
		Effect: grant.Effect, Artifact: grant.Inputs.Artifact, Purposes: purposes, Conditions: guards}, nil
}

func (reader *Reader) readInstanceRestoreCredentialRecords(ctx context.Context, revision int64,
	artifact *agentpb.BackupInstanceRestoreArtifact,
) (Evidence, error) {
	environment, project := artifact.EnvironmentId, artifact.BackingProjectId
	kind, tenant := hierarchyrecord.ProjectKindBacking, ""
	if logical := artifact.GetPostgresLogicalReplacement(); logical != nil {
		environment, project = logical.GetSourceEnvironmentId(), logical.GetSourceProjectId()
		kind, tenant = hierarchyrecord.ProjectKindTenant, logical.GetSourceTenantId()
	}
	authority := artifact.GetObject().GetConnector()
	encryption := artifact.GetEncryption()
	usesAge := encryption.GetKind() == agentpb.BackupEncryption_BACKUP_ENCRYPTION_AGE
	connector := authority.GetConnectorId()
	dynamic := newBackupSecretDynamicRead()
	dynamic.environment = dynamic.add(hierarchyrecord.EnvironmentKey(environment))
	dynamic.environmentFence = dynamic.add(
		deletionrecord.TombstoneKey(string(deletionrecord.DeletionTargetEnvironment), environment),
	)
	projectPosition := dynamic.add(hierarchyrecord.ProjectKey(project))
	dynamic.connectors[connector] = dynamic.add(connectorrecord.RecordKey(connector))
	dynamic.connectorFences[connector] = dynamic.add(
		deletionrecord.TombstoneKey(string(deletionrecord.DeletionTargetConnector), connector),
	)
	dynamic.connectorAuthorities[connector] = authority
	dynamic.credentials[connector] = dynamic.add(connectorrecord.CredentialValueKey(connector))
	if usesAge {
		dynamic.currentAgeKey = dynamic.add(backuppolicy.BackupKeyKey(environment))
		dynamic.currentAgeValue = dynamic.add(backuppolicy.BackupKeyValueKey(environment))
	}
	first, err := reader.readFixed(ctx, dynamic.keys, revision)
	if err != nil {
		return Evidence{}, err
	}
	defer keyvalue.ClearValues(first.Values)
	envValue, projectValue := first.Values[dynamic.environment], first.Values[projectPosition]
	if envValue == nil || projectValue == nil {
		return Evidence{}, errs.New(errs.KindStateConflict, "Backing Service restore credential scope is unavailable")
	}
	ownedProject, err := hierarchyrecord.DecodeProject(projectValue.Value)
	if err != nil || ownedProject.ID != project || ownedProject.Kind != kind || ownedProject.TenantID != tenant {
		return Evidence{}, errs.New(
			errs.KindStateConflict,
			"Backing Service restore requires its exact source Project",
		)
	}
	dynamic.scope = &agentpb.BackupPlanScope{
		EnvironmentId: environment,
		Environment:   instanceCredentialDigest(envValue),
		ProjectId:     project,
		Project:       instanceCredentialDigest(projectValue),
	}
	evidence := Evidence{ReadRevision: revision}
	if err := reader.decodeCommonDynamicEvidence(first, dynamic, &evidence, environment, dynamic.connectors, connector); err != nil {
		return Evidence{}, err
	}
	if evidence.Environment.ProjectID != project {
		return Evidence{}, errs.New(
			errs.KindStateConflict,
			"Backing Service restore Connector belongs to another Project",
		)
	}
	if evidence.Connector.Connector.Bucket != artifact.GetObject().GetBucket() {
		return Evidence{}, errs.New(
			errs.KindStateConflict,
			"Backing Service restore object is outside the sealed Connector bucket",
		)
	}
	if usesAge {
		if err := decodeSealedCurrentAgeIdentity(&evidence, environment, "", encryption.GetKeyEra(), encryption,
			first.Values[dynamic.currentAgeKey], first.Values[dynamic.currentAgeValue]); err != nil {
			return Evidence{}, err
		}
	}
	second, err := reader.readFixed(ctx, dynamic.keys, revision)
	if err != nil {
		evidence.Clear()
		return Evidence{}, err
	}
	defer keyvalue.ClearValues(second.Values)
	if err := reader.resolveEncryptedCredentialValues(ctx, revision, dynamic, &evidence, second); err != nil {
		evidence.Clear()
		return Evidence{}, err
	}
	return evidence, nil
}

func instanceCredentialDigest(value *keyvalue.KeyValue) *agentpb.RevisionDigest {
	digest := sha256.Sum256(value.Value)
	return &agentpb.RevisionDigest{ModRevision: value.ModRevision, Sha256: digest[:]}
}
