package backingchange

import (
	"context"
	"encoding/hex"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupplanning"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// MySQLInstanceAccessObservation identifies the live isolated candidate after
// its original loader has completed and the Agent has verified its catalog.
// The Agent must reattest this incarnation before using delivered credentials.
type MySQLInstanceAccessObservation struct {
	ContainerID, PrivateNetworkID, DataVolume, LocalImageID string
	ServerUUID, ServerVersion, LoaderID, CatalogSHA256      string
	StartedAt, ObservedAt                                   time.Time
	DataDevice, DataInode                                   uint64
}

type MySQLInstanceAccessRequest struct {
	Scope                          *agentpb.BackingChangeLaunchRequest
	ProcessGeneration              [16]byte
	LaunchRevision, LoaderRevision int64
	Observation                    MySQLInstanceAccessObservation
	ExpectedReview                 workexecution.Input
}

// MySQLInstanceAccess contains encrypted current Attach facts only. Before
// opening them, the delivery owner must confirm Conditions together with the
// authenticated Controller channel and the exact request's recipient.
type MySQLInstanceAccess struct {
	Attempt       workexecution.Attempt
	Effect        change.Effect
	GrantRevision int64
	ConsumersRef  workexecution.Input
	Consumers     []backupplanning.InstanceRestoreConsumer
	Credentials   []PostgresCandidateCredential
	Conditions    []keyvalue.Condition
	basis         mySQLInstanceAccessBasis
	candidate     mySQLInstanceAccessCandidate
}

func (access *MySQLInstanceAccess) Clear() {
	for index := range access.Credentials {
		facts := &access.Credentials[index].Facts.Record
		clear(facts.Ciphertext)
		facts.Ciphertext = nil
	}
	access.Credentials = nil
}

// PrepareMySQLInstanceAccess opens only the private Stage 1 access closure of
// the active attempt. It reads a fixed revision and prepares no mutations.
func (repository *Repository) PrepareMySQLInstanceAccess(ctx context.Context, ref AttemptRef, revision int64,
	request MySQLInstanceAccessRequest, at time.Time,
) (MySQLInstanceAccess, error) {
	key := mysqlInstanceAccessProofKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return MySQLInstanceAccess{}, err
	}
	defer keyvalue.ClearValues(rows)
	if rows[0] != nil {
		return MySQLInstanceAccess{}, conflict("MySQL private credentials are closed after reconciliation")
	}
	access, err := repository.PrepareMySQLInstanceAccessProofReview(ctx, ref, revision, request, at)
	if err != nil {
		return MySQLInstanceAccess{}, err
	}
	access.Conditions, err = JoinPostgresCredentialReadConditions(access.Conditions, []keyvalue.Condition{{Key: key}})
	if err != nil {
		access.Clear()
		return MySQLInstanceAccess{}, err
	}
	return access, nil
}

// PrepareMySQLInstanceAccessProofReview is Controller-only. Reopening the
// current encrypted cohort here permits deriving its exact public review for
// a report or an exact report retry, without authorizing Agent delivery.
func (repository *Repository) PrepareMySQLInstanceAccessProofReview(ctx context.Context, ref AttemptRef, revision int64,
	request MySQLInstanceAccessRequest, at time.Time,
) (MySQLInstanceAccess, error) {
	if request.Observation == (MySQLInstanceAccessObservation{}) {
		return MySQLInstanceAccess{}, invalidMySQLInstanceAccess()
	}
	shutdownGuard, err := repository.requireMySQLInstanceAccessBeforeShutdown(ctx, ref.WorkID, revision)
	if err != nil {
		return MySQLInstanceAccess{}, err
	}
	access, err := repository.readMySQLInstanceAccess(ctx, ref, revision, request, at)
	if err != nil {
		return MySQLInstanceAccess{}, err
	}
	access.Conditions, err = JoinPostgresCredentialReadConditions(
		access.Conditions,
		[]keyvalue.Condition{shutdownGuard},
	)
	if err != nil {
		access.Clear()
		return MySQLInstanceAccess{}, err
	}
	return access, nil
}

func (repository *Repository) readMySQLInstanceAccess(ctx context.Context, ref AttemptRef, revision int64,
	request MySQLInstanceAccessRequest, at time.Time,
) (MySQLInstanceAccess, error) {
	var zero MySQLInstanceAccess
	scope := request.Scope
	if !scope.GetLookup() || scope.GetEffectSequence() != 1 || scope.GetGrantRevision() <= 0 ||
		request.LaunchRevision <= scope.GetGrantRevision() || request.LoaderRevision <= request.LaunchRevision ||
		request.LoaderRevision > revision || request.ProcessGeneration == ([16]byte{}) {
		return zero, invalidMySQLInstanceAccess()
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	plan := loaded.state.Plan
	pending := loaded.state.Cutover.Pending
	if plan.Mode != change.Direct || plan.Operation != change.RestoreInstance || pending == nil ||
		pending.Step != change.VerifyCandidate {
		return zero, invalidMySQLInstanceAccess()
	}
	process, processGuard, err := repository.readMySQLCurrentStartProcess(
		ctx,
		ref,
		revision,
		loaded.view.ExecutorRevision,
	)
	if err != nil {
		return zero, err
	}
	if process != request.ProcessGeneration {
		return zero, invalidMySQLInstanceAccess()
	}
	launch, err := repository.PrepareCandidateLaunch(ctx, ref, revision, scope, at)
	if err != nil {
		return zero, err
	}
	loader, err := repository.PrepareMySQLLoader(ctx, ref, revision, scope, nil, at)
	if err != nil {
		return zero, err
	}
	if launch.LaunchRevision != request.LaunchRevision || loader.ReplayRevision != request.LoaderRevision ||
		loader.Observation == nil || len(launch.Change.Mutations) != 0 || len(loader.Change.Mutations) != 0 {
		return zero, invalidMySQLInstanceAccess()
	}
	inputs, inputsGuard, err := repository.readInstanceInputs(ctx, ref, revision, loaded)
	if err != nil {
		return zero, err
	}
	defer clearInterruptedPostgresServingInputs(inputs)
	artifact, err := executionplan.OpenBackingInstanceRestoreCandidateArtifact(
		loaded.view.Attempt.Attempt,
		plan,
		*pending,
		inputs.Artifact,
	)
	if err != nil {
		return zero, err
	}
	runtime, err := executionplan.OpenBackingInstanceRuntime(inputs.Runtime, plan)
	if err != nil {
		return zero, err
	}
	candidate := mySQLInstanceAccessCandidate{
		launch:   launch.Launch,
		loader:   *loader.Observation,
		artifact: artifact,
		runtime:  runtime,
	}
	if request.Observation != (MySQLInstanceAccessObservation{}) && !candidate.matches(request.Observation, at) {
		return zero, invalidMySQLInstanceAccess()
	}
	reviewed, err := repository.readPostgresCandidateAccess(ctx, plan, inputs.Access, revision)
	if err != nil {
		return zero, err
	}
	guards, err := JoinPostgresCredentialReadConditions(loader.Change.Conditions,
		[]keyvalue.Condition{processGuard, inputsGuard}, reviewed.Conditions)
	if err != nil {
		reviewed.Clear()
		return zero, err
	}
	return MySQLInstanceAccess{
		Attempt:       loaded.view.Attempt.Attempt,
		Effect:        *pending,
		GrantRevision: scope.GetGrantRevision(),
		ConsumersRef:  plan.Consumers,
		Consumers:     reviewed.Consumers,
		Credentials:   reviewed.Credentials,
		Conditions:    guards,
		basis: mySQLInstanceAccessBasis{
			Attempt:           ref,
			ProcessGeneration: process,
			GrantRevision:     scope.GetGrantRevision(),
			LaunchRevision:    request.LaunchRevision,
			LoaderRevision:    request.LoaderRevision,
			RuntimeInput:      plan.CandidateInput,
			Artifact:          *plan.RestoreArtifact,
			Consumers:         plan.Consumers,
			Deadline:          loaded.view.Attempt.Attempt.Deadline,
		},
		candidate: candidate,
	}, nil
}

type mySQLInstanceAccessCandidate struct {
	launch   *agentpb.BackingChangeCandidateLaunch
	loader   executionplan.MySQLLoaderObservation
	artifact *agentpb.BackupInstanceRestoreArtifact
	runtime  *agentpb.BackingInstanceRuntime
}

func (candidate mySQLInstanceAccessCandidate) matches(observed MySQLInstanceAccessObservation, at time.Time) bool {
	return matchesMySQLInstanceAccess(
		observed,
		candidate.launch,
		candidate.loader,
		candidate.artifact,
		candidate.runtime,
		at,
	)
}

func (repository *Repository) requireMySQLInstanceAccessBeforeShutdown(
	ctx context.Context,
	workID string,
	revision int64,
) (keyvalue.Condition, error) {
	key := mysqlHandoffKey(workID, executionplan.MySQLShutdownIntent)
	values, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return keyvalue.Condition{}, err
	}
	defer keyvalue.ClearValues(values)
	if values[0] != nil {
		return keyvalue.Condition{}, conflict("MySQL private candidate access is closed after shutdown intent")
	}
	return keyvalue.Condition{Key: key}, nil
}

func matchesMySQLInstanceAccess(observed MySQLInstanceAccessObservation, launch *agentpb.BackingChangeCandidateLaunch,
	loader executionplan.MySQLLoaderObservation, artifact *agentpb.BackupInstanceRestoreArtifact,
	runtime *agentpb.BackingInstanceRuntime, at time.Time,
) bool {
	boot, archive := launch.GetMysql(), artifact.GetArchive()
	return boot != nil &&
		archive.GetFormat() == agentpb.BackupInstanceArchiveFormat_BACKUP_INSTANCE_ARCHIVE_FORMAT_MYSQL_SHELL_DUMP_V1 &&
		observed.ContainerID == launch.GetContainerId() &&
		observed.ContainerID == loader.ContainerID &&
		observed.PrivateNetworkID == boot.GetNetworkId() &&
		observed.DataVolume == boot.GetDataVolume() &&
		observed.LocalImageID == "sha256:"+hex.EncodeToString(runtime.GetLocalImageIdSha256()) &&
		observed.ServerUUID == loader.ServerUUID &&
		observed.ServerVersion == loader.ServerVersion &&
		observed.LoaderID == loader.HelperID &&
		observed.CatalogSHA256 == hex.EncodeToString(archive.GetCatalogInventorySha256()) &&
		observed.StartedAt.UnixNano() == loader.StartedAtUnixNano &&
		!observed.ObservedAt.Before(observed.StartedAt) &&
		!observed.ObservedAt.After(at) &&
		observed.DataDevice != 0 &&
		observed.DataInode != 0 &&
		(observed.DataDevice != loader.StageDevice || observed.DataInode != loader.StageInode)
}

func invalidMySQLInstanceAccess() error {
	return conflict(
		"MySQL private candidate access requires its active Agent process, committed loader and verified isolated runtime",
	)
}
