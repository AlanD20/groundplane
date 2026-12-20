package backingservices

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"slices"
	"strings"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"google.golang.org/protobuf/proto"
)

const managedPostgresPromotionKind = "backing-managed-postgres-promotion"

// ManagedPostgresCommittedServing is the secret-free evidence bound to the
// native VerifyServing receipt. ArtifactSHA256 names the reviewed Compose
// artifact while the observation carries Docker's normalized config digest.
type ManagedPostgresCommittedServing struct {
	Witness        environmentprojection.BackingPostgresRestoreWitness `json:"witness"`
	ArtifactSHA256 string                                              `json:"artifact_sha256"`
	RestartPolicy  change.RestartPolicy                                `json:"restart_policy"`
	SwitchProof    workexecution.Input                                 `json:"switch_proof"`
	RestartProof   workexecution.Input                                 `json:"restart_proof"`
	Replication    *ManagedPostgresReplicationRestartEvidence          `json:"replication,omitempty"`
}

type ManagedPostgresReplicationRestartEvidence struct {
	Grant      executionplan.PostgresReplicationReplacementRestartGrant `json:"grant"`
	Observed   executionplan.PostgresReplicationReplacementRestarted    `json:"observed"`
	RecordHash string                                                   `json:"record_hash"`
}

// Reference is the result to commit with the exact native serving receipt.
func (serving ManagedPostgresCommittedServing) Reference(plan workexecution.Input) (workexecution.Input, error) {
	if plan.Validate() != nil || serving.SwitchProof.Validate() != nil || serving.SwitchProof.ID != plan.ID ||
		!recordcodec.ValidSHA256(serving.ArtifactSHA256) {
		return workexecution.Input{}, invalidManagedPostgresInstallation()
	}
	if replication := serving.Replication; replication != nil {
		proof, err := replication.Observed.Reference(replication.Grant)
		basis := replication.Grant.OriginalGrant.Basis
		if err != nil || proof != serving.RestartProof || basis.Serving != serving.Witness.Observation ||
			basis.ServingProof.ID != plan.ID || !recordcodec.ValidSHA256(replication.RecordHash) {
			return workexecution.Input{}, invalidManagedPostgresInstallation()
		}
		return basis.ServingProof, nil
	}
	raw, err := environmentprojection.EncodeBackingPostgresRestoreWitness(serving.Witness)
	if err != nil {
		return workexecution.Input{}, err
	}
	digest := sha256.Sum256(raw)
	return workexecution.Input{ID: plan.ID, SHA256: hex.EncodeToString(digest[:])}, nil
}

type ManagedPostgresPreviousInstallation struct {
	Topology  change.ManagedPostgresTopology `json:"topology"`
	Reference workexecution.Input            `json:"reference"`
	Revision  int64                          `json:"revision"`
	Version   int64                          `json:"version"`
}

type ManagedPostgresPromotionInput struct {
	PriorReference workexecution.Input
	PriorRevision  int64
	Plan           change.Plan
	Authority      change.ManagedEndpointAuthority
	Cutover        change.Cutover
	Switch         change.ManagedEndpointSwitchReport
	Serving        ManagedPostgresCommittedServing
	Terminal       workexecution.Attempt
	RuntimeInput   []byte
	PriorAbsence   []byte
	AttemptGuard   keyvalue.Condition
	SwitchGuard    keyvalue.Condition
	ServingGuard   keyvalue.Condition
	RestartGuard   keyvalue.Condition
}

type managedPostgresPromotion struct {
	Previous        ManagedPostgresPreviousInstallation `json:"previous"`
	Plan            change.Plan                         `json:"plan"`
	Authority       change.ManagedEndpointAuthority     `json:"authority"`
	Cutover         change.Cutover                      `json:"cutover"`
	Switch          change.ManagedEndpointSwitchReport  `json:"switch"`
	Serving         ManagedPostgresCommittedServing     `json:"serving"`
	Terminal        workexecution.Attempt               `json:"terminal"`
	HeadRevision    int64                               `json:"head_revision"`
	SwitchRevision  int64                               `json:"switch_revision"`
	ServingRevision int64                               `json:"serving_revision"`
	RestartRevision int64                               `json:"restart_revision"`
	PriorAbsence    []byte                              `json:"prior_absence,omitempty"`
	PriorVolumeDir  string                              `json:"prior_volume_dir,omitempty"`
}

func ManagedPostgresPromotionKey(projectID, taskID string) string {
	return ManagedPostgresInstallationKey(projectID) + "/promotion/" + taskID
}

// PrepareManagedPostgresPromotion prepares the successor topology only. Its
// caller joins authenticated native completion and the new Blueprint head in
// the same transaction. The new head revision is verified from that commit on
// read. The retired primary's address is reserved for later reuse and still
// requires a fresh vacancy observation before a subsequent restore.
func (repository *Repository) PrepareManagedPostgresPromotion(ctx context.Context, owner BackupOwner,
	input ManagedPostgresPromotionInput,
) (workqueue.Change, error) {
	var zero workqueue.Change
	current, err := repository.ReadManagedPostgresInstallation(ctx, owner)
	if err != nil {
		return zero, err
	}
	if input.PriorReference != current.Reference || input.PriorRevision != current.Revision ||
		!validManagedPromotionGuards(owner, input) {
		return zero, invalidManagedPostgresInstallation()
	}
	if err := repository.requireManagedPostgresPromotionAttempt(ctx, owner, input); err != nil {
		return zero, err
	}
	var head int64
	for _, condition := range owner.Conditions {
		if condition.Key == blueprints.EnvironmentBlueprintHeadKey(owner.EnvironmentID) && !condition.Prefix {
			head = condition.ModRevision
			break
		}
	}
	record := managedPostgresPromotion{
		Previous: ManagedPostgresPreviousInstallation{Topology: current.Installation.Topology,
			Reference: current.Reference, Revision: current.Revision, Version: current.Version},
		Plan:            input.Plan,
		Authority:       input.Authority,
		Cutover:         input.Cutover,
		Switch:          input.Switch,
		Serving:         input.Serving,
		Terminal:        input.Terminal,
		HeadRevision:    head,
		SwitchRevision:  input.SwitchGuard.ModRevision,
		ServingRevision: input.ServingGuard.ModRevision,
		RestartRevision: input.RestartGuard.ModRevision,
	}
	if len(input.PriorAbsence) != 0 {
		record.PriorAbsence, record.PriorVolumeDir = input.PriorAbsence, owner.Environment.VolumeDir
	}
	next, err := managedPromotedPostgresTopology(record)
	if err != nil {
		return zero, err
	}
	reference, err := input.Authority.Reference(input.Plan)
	if err != nil {
		return zero, err
	}
	runtime, err := executionplan.OpenManagedPostgresPreparation(
		input.Plan,
		input.Authority,
		reference,
		next.HostID,
		input.RuntimeInput,
	)
	if err != nil {
		return zero, err
	}
	candidate := input.Serving.Witness.Observation.Candidate.Prepared
	artifact, err := (proto.MarshalOptions{Deterministic: true}).Marshal(runtime.GetCompose())
	if err != nil || candidate.ArtifactID != runtime.GetCompose().GetArtifactId() ||
		candidate.LocalImageID != "sha256:"+hex.EncodeToString(runtime.GetLocalImageIdSha256()) ||
		input.Serving.ArtifactSHA256 != managedPromotionSHA(artifact) ||
		runtime.GetCompose().GetAuthorizedVolumeDir() != owner.Environment.VolumeDir {
		return zero, invalidManagedPostgresInstallation()
	}
	return prepareManagedPostgresPromotionChange(current, record, next, input)
}

func validManagedPromotionGuards(owner BackupOwner, input ManagedPostgresPromotionInput) bool {
	guards := []keyvalue.Condition{input.AttemptGuard, input.SwitchGuard, input.ServingGuard, input.RestartGuard}
	seen := make(map[string]bool, len(guards))
	for _, guard := range guards {
		if guard.Key == "" || seen[guard.Key] || guard.Prefix || guard.ModRevision <= 0 ||
			guard.ModRevision > owner.ReadRevision {
			return false
		}
		seen[guard.Key] = true
	}
	return input.AttemptGuard.Key == workqueue.AttemptKey(input.Terminal.ID) &&
		input.SwitchGuard.ModRevision > input.PriorRevision && input.ServingGuard.ModRevision > input.SwitchGuard.ModRevision &&
		input.RestartGuard.ModRevision > input.ServingGuard.ModRevision
}

func (repository *Repository) requireManagedPostgresPromotionAttempt(ctx context.Context, owner BackupOwner,
	input ManagedPostgresPromotionInput,
) error {
	guards := []keyvalue.Condition{input.AttemptGuard, input.SwitchGuard, input.ServingGuard, input.RestartGuard}
	read, err := repository.store.GetMany(ctx, keyvalue.GetManyRequest{Revision: owner.ReadRevision,
		Keys: []string{input.AttemptGuard.Key, input.SwitchGuard.Key, input.ServingGuard.Key, input.RestartGuard.Key}})
	if err != nil {
		return err
	}
	if read == nil || read.ReadRevision != owner.ReadRevision || len(read.Values) != len(guards) {
		return invalidManagedPostgresInstallation()
	}
	defer keyvalue.ClearValues(read.Values)
	for index, guard := range guards {
		row := read.Values[index]
		if row == nil || row.Key != guard.Key || row.ModRevision != guard.ModRevision ||
			index != 0 && row.Version != 1 {
			return invalidManagedPostgresInstallation()
		}
	}
	restartHash := input.Serving.RestartProof.SHA256
	if replica := input.Serving.Replication; replica != nil {
		restartHash = replica.RecordHash
	}
	if len(input.Cutover.Receipts) != 6 ||
		managedPromotionSHA(read.Values[1].Value) != input.Cutover.Receipts[4].Proof.SHA256 ||
		managedPromotionSHA(read.Values[2].Value) != input.Cutover.Receipts[5].Proof.SHA256 ||
		managedPromotionSHA(read.Values[3].Value) != restartHash {
		return invalidManagedPostgresInstallation()
	}
	running, err := workqueue.DecodeAttempt(read.Values[0].Value)
	terminal := input.Terminal
	if err != nil || !workexecution.SameAssignment(running, terminal) || running.FinishedAt != nil ||
		running.StartedAt == nil || terminal.StartedAt == nil || !running.StartedAt.Equal(*terminal.StartedAt) {
		return invalidManagedPostgresInstallation()
	}
	return nil
}

func prepareManagedPostgresPromotionChange(current ManagedPostgresInstallationSnapshot, record managedPostgresPromotion,
	next change.ManagedPostgresTopology, input ManagedPostgresPromotionInput,
) (workqueue.Change, error) {
	key, history := ManagedPostgresInstallationKey(
		next.Primary.ProjectID,
	), ManagedPostgresPromotionKey(
		next.Primary.ProjectID,
		record.Terminal.TaskID,
	)
	installed := ManagedPostgresInstallation{
		Topology:        next,
		InstalledBy:     current.Installation.InstalledBy,
		PromotionTaskID: record.Terminal.TaskID,
	}
	row, err := recordcodec.Encode(managedPostgresInstallKind, installed)
	if err != nil {
		return workqueue.Change{}, err
	}
	witness, err := recordcodec.Encode(managedPostgresPromotionKind, record)
	if err != nil {
		return workqueue.Change{}, err
	}
	return workqueue.JoinChanges(workqueue.Change{Conditions: current.Conditions}, workqueue.Change{
		Conditions: []keyvalue.Condition{
			{Key: history},
			input.AttemptGuard,
			input.SwitchGuard,
			input.ServingGuard,
			input.RestartGuard,
		},
		Mutations: []keyvalue.Mutation{
			{Type: keyvalue.MutationPut, Key: key, Value: row},
			{Type: keyvalue.MutationPut, Key: history, Value: witness},
		},
	})
}

func managedPromotedPostgresTopology(record managedPostgresPromotion) (change.ManagedPostgresTopology, error) {
	var zero change.ManagedPostgresTopology
	old, attempt, plan := record.Previous.Topology, record.Terminal, record.Plan
	before, err := old.Reference(old.Primary.AppliedPlanID)
	authority := record.Authority
	if err != nil || before != record.Previous.Reference || record.Previous.Version <= 0 ||
		record.Previous.Revision <= 0 ||
		record.HeadRevision <= 0 ||
		plan.Mode != change.Managed ||
		plan.Maintenance ||
		plan.PriorVolume != old.Primary.DataVolumeID ||
		plan.Service != old.ServiceID ||
		plan.BackingProject != old.Primary.ProjectID ||
		plan.Environment != old.Primary.EnvironmentID ||
		attempt.Validate() != nil ||
		attempt.Direction != workexecution.Forward ||
		attempt.Executor.Executor != workexecution.Agent ||
		attempt.Executor.HostID != old.HostID ||
		attempt.Outcome != workexecution.Succeeded ||
		attempt.Result == nil ||
		attempt.StartedAt == nil ||
		attempt.FinishedAt == nil ||
		attempt.Input != record.Cutover.Plan ||
		!managedAuthorityMatchesOldTopology(authority, old) ||
		record.Cutover.Validate(plan) != nil ||
		record.Cutover.Pending != nil ||
		len(record.Cutover.Receipts) != 6 {
		return zero, invalidManagedPostgresInstallation()
	}
	switchReceipt, servingReceipt := record.Cutover.Receipts[4], record.Cutover.Receipts[5]
	report, serving := record.Switch, record.Serving
	proof, err := serving.Reference(record.Cutover.Plan)
	endpoint, endpointErr := authority.Reference(plan)
	observation := serving.Witness.Observation
	started := observation.Candidate
	candidate, candidateErr := started.Prepared.Generation()
	if !validManagedPostgresPromotionLineage(record, before, proof) {
		return zero, invalidManagedPostgresInstallation()
	}
	if err != nil || endpointErr != nil || candidateErr != nil ||
		executionplan.ValidateManagedPostgresCandidateNetwork(started, authority) != nil ||
		record.RestartRevision <= record.ServingRevision ||
		serving.RestartProof.Validate() != nil ||
		serving.RestartProof.ID != plan.ID ||
		serving.RestartProof == proof ||
		serving.RestartProof == serving.SwitchProof ||
		serving.RestartPolicy != old.Primary.RestartPolicy ||
		serving.RestartPolicy != (change.RestartPolicy{Name: "unless-stopped"}) ||
		servingReceipt.Effect.Step != change.VerifyServing ||
		servingReceipt.Proof != proof ||
		serving.Witness.AttemptID != attempt.ID ||
		serving.Witness.GrantRevision <= record.SwitchRevision ||
		serving.Witness.GrantRevision >= record.ServingRevision ||
		serving.SwitchProof != switchReceipt.Proof ||
		servingReceipt.Effect.After != switchReceipt.Proof ||
		switchReceipt.Effect.Step != change.SwitchEndpoint ||
		switchReceipt.Observed != candidate ||
		servingReceipt.Observed != candidate ||
		switchReceipt.ObservedEndpointEpoch != authority.Transition.After.Generation ||
		servingReceipt.ObservedEndpointEpoch != authority.Transition.After.Generation ||
		report.Authority != endpoint ||
		report.Original != authority.Original ||
		report.Candidate != candidate ||
		report.Proxy != old.Proxy ||
		!report.Observation.Converged(authority.Transition.After.Generation) ||
		report.GrantRevision <= record.Previous.Revision ||
		report.DispatchRevision <= report.GrantRevision ||
		record.SwitchRevision <= report.DispatchRevision ||
		record.ServingRevision <= record.SwitchRevision ||
		report.ObservedAt.Before(started.StartedAt) ||
		started.StartedAt.Before(*attempt.StartedAt) ||
		observation.ObservedAt.Before(report.ObservedAt) ||
		observation.ObservedAt.After(*attempt.FinishedAt) ||
		started.Prepared.ContainerID == old.Primary.ContainerID ||
		started.EndpointID == old.PrimaryEndpointID ||
		started.Prepared.Input != plan.CandidateInput ||
		started.Prepared.DataVolumeID != plan.CandidateVolume {
		return zero, invalidManagedPostgresInstallation()
	}
	storage := change.PostgresStorageIdentity{Device: started.Prepared.DataDevice, Inode: started.Prepared.DataInode}
	if storage == old.PrimaryStorage || started.Prepared.ArtifactID == old.PrimaryArtifactID {
		return zero, invalidManagedPostgresInstallation()
	}
	next := old
	next.OwnerHeadRevision, next.RenderGeneration = record.HeadRevision, authority.CandidateRenderGeneration
	next.Primary = change.FenceTarget{
		Engine:           change.Postgres,
		ContainerID:      started.Prepared.ContainerID,
		ImageID:          started.Prepared.LocalImageID,
		StartedAt:        started.StartedAt,
		ProjectID:        plan.BackingProject,
		EnvironmentID:    plan.Environment,
		ServiceID:        authority.CandidateServiceID,
		ComposeName:      authority.CandidateComposeName,
		AppliedPlanID:    plan.ID,
		RenderGeneration: authority.CandidateRenderGeneration,
		DataVolumeID:     plan.CandidateVolume,
		DataVolumeKey:    "db-" + strings.ToLower(plan.CandidateVolume),
		RestartPolicy:    serving.RestartPolicy,
	}
	next.PrimaryStorage, next.PrimaryEndpointID = storage, started.EndpointID
	next.PrimaryArtifactID, next.PrimaryArtifactSHA256 = started.Prepared.ArtifactID, serving.ArtifactSHA256
	next.Route, next.SpareIP = authority.Transition.After, old.Route.Upstream
	next.ConfigSHA256, next.ObservedAt = report.ConfigSHA256, observation.ObservedAt
	if _, err := next.Reference(plan.ID); err != nil {
		return zero, err
	}
	return next, nil
}

func validManagedPostgresPromotionLineage(
	record managedPostgresPromotion,
	before, servingProof workexecution.Input,
) bool {
	plan, terminal, serving := record.Plan, record.Terminal, record.Serving
	if plan.Operation.ReplacesFromRecoveryPoint() {
		if serving.Replication != nil || *terminal.Result != servingProof {
			return false
		}
		if plan.PriorRuntime != nil {
			return *plan.PriorRuntime == before && len(record.PriorAbsence) == 0 && record.PriorVolumeDir == ""
		}
		proof, err := executionplan.OpenManagedPostgresPredecessorAbsenceFromVolumeDirectory(record.PriorAbsence, plan,
			record.Authority, record.PriorVolumeDir)
		return err == nil && proof.Installation == before && proof.Topology == record.Previous.Topology
	}
	replica := serving.Replication
	if plan.Operation != change.ChangeRuntime || replica == nil || plan.PriorRuntime == nil ||
		len(record.PriorAbsence) != 0 || record.PriorVolumeDir != "" {
		return false
	}
	grant, old := replica.Grant, record.Previous.Topology
	original := grant.OriginalGrant.Basis.Fence.Intent.Original
	prior, err := original.Reference(plan.PriorRuntime.ID)
	return err == nil && prior.Runtime == *plan.PriorRuntime && original.Target == old.Primary &&
		original.Storage == old.PrimaryStorage &&
		grant.OriginalGrant.Basis.ServingRevision == record.ServingRevision &&
		replica.Observed.Policy == serving.RestartPolicy &&
		grant.Revision < record.RestartRevision &&
		*terminal.Result == serving.RestartProof &&
		!replica.Observed.Serving.ObservedAt.After(*terminal.FinishedAt)
}

func managedAuthorityMatchesOldTopology(
	authority change.ManagedEndpointAuthority,
	old change.ManagedPostgresTopology,
) bool {
	return authority.HostID == old.HostID && authority.Proxy == old.Proxy &&
		authority.OriginalVolumeKey == old.Primary.DataVolumeKey &&
		authority.ConsumerNetwork == old.ConsumerNetwork &&
		authority.ConsumerEndpointID == old.ConsumerEndpointID &&
		authority.ConsumerIP == old.ConsumerIP &&
		authority.UpstreamNetwork == old.UpstreamNetwork &&
		authority.Transition.Before == old.Route &&
		authority.Transition.After.Upstream == old.SpareIP &&
		authority.Transition.Port == old.Port &&
		authority.CandidateRenderGeneration == old.RenderGeneration+1 &&
		authority.CandidateServiceID != old.Primary.ServiceID &&
		authority.Transition.After.ReleaseID != old.Route.ReleaseID
}

func (repository *Repository) readManagedPostgresPromotion(
	ctx context.Context,
	owner BackupOwner,
	snapshot ManagedPostgresInstallationSnapshot,
) (
	ManagedPostgresInstallationSnapshot, error,
) {
	var zero ManagedPostgresInstallationSnapshot
	source, topology := snapshot.Installation, snapshot.Installation.Topology
	origin := source.InstalledBy
	if snapshot.Version < 2 || ids.Validate(ids.KindTask, source.PromotionTaskID) != nil ||
		owner.Adapter != "postgres" || owner.AdapterVersion != "16" || owner.RenderGeneration != topology.RenderGeneration ||
		!managedOwnerHead(
			owner,
			snapshot.Revision,
		) || topology.ServiceID != owner.ServiceID || topology.Primary.ProjectID != owner.ProjectID ||
		topology.Primary.EnvironmentID != owner.EnvironmentID || topology.ConsumerNetwork.ID != owner.BackingNetworkID ||
		!owner.OwnsRetainedVolume(topology.Primary.DataVolumeID, topology.Primary.DataVolumeKey) ||
		origin.Validate() != nil || origin.Direction != workexecution.Forward || origin.Executor.Executor != workexecution.Agent ||
		origin.Executor.HostID != topology.HostID || origin.Outcome != workexecution.Succeeded || origin.Result == nil ||
		origin.StartedAt == nil || origin.FinishedAt == nil || origin.Input.ID != topology.Proxy.AppliedPlanID ||
		topology.Proxy.StartedAt.Before(*origin.StartedAt) || topology.Proxy.StartedAt.After(*origin.FinishedAt) {
		return zero, invalidManagedPostgresInstallation()
	}
	key := ManagedPostgresPromotionKey(owner.ProjectID, source.PromotionTaskID)
	read, err := repository.store.GetMany(
		ctx,
		keyvalue.GetManyRequest{Revision: owner.ReadRevision, Keys: []string{key}},
	)
	if err != nil {
		return zero, err
	}
	if read == nil || read.ReadRevision != owner.ReadRevision || len(read.Values) != 1 {
		return zero, invalidManagedPostgresInstallation()
	}
	defer keyvalue.ClearValues(read.Values)
	row := read.Values[0]
	if row == nil || row.Key != key || row.Version != 1 || row.ModRevision != snapshot.Revision {
		return zero, invalidManagedPostgresInstallation()
	}
	record, err := recordcodec.Decode[managedPostgresPromotion](row.Value, managedPostgresPromotionKind)
	if err != nil || record.Terminal.TaskID != source.PromotionTaskID ||
		record.Previous.Version != snapshot.Version-1 ||
		record.HeadRevision >= row.ModRevision ||
		record.RestartRevision >= row.ModRevision ||
		record.Previous.Version == 1 && record.Previous.Reference != *origin.Result ||
		record.Terminal.StartedAt == nil ||
		record.Terminal.StartedAt.Before(*origin.FinishedAt) {
		return zero, invalidManagedPostgresInstallation()
	}
	derived, err := managedPromotedPostgresTopology(record)
	if err != nil || derived != topology {
		return zero, invalidManagedPostgresInstallation()
	}
	ref, err := derived.Reference(record.Plan.ID)
	if err != nil {
		return zero, err
	}
	snapshot.Reference, snapshot.Previous = ref, &record.Previous
	snapshot.Conditions = append(snapshot.Conditions, keyvalue.Condition{Key: key, ModRevision: row.ModRevision})
	return snapshot, nil
}

func managedPromotionSHA(raw []byte) string {
	digest := sha256.Sum256(raw)
	return hex.EncodeToString(digest[:])
}

func managedOwnerHead(owner BackupOwner, revision int64) bool {
	return revision > 0 &&
		slices.Contains(
			owner.Conditions,
			keyvalue.Condition{Key: blueprints.EnvironmentBlueprintHeadKey(owner.EnvironmentID), ModRevision: revision},
		)
}
