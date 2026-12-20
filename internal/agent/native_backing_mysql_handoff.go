package agent

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/agent/backupruntime"
	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backupformat"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/mysql84protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/mysqlrestorecandidate"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

// PrepareDirectMySQLCandidateHandoff finishes the isolated engine and adopts
// its copied data into the separately approved managed directory. It records
// exact evidence before returning and never prepares or starts serving Compose.
func (exchange *nativeExchange) PrepareDirectMySQLCandidateHandoff(
	ctx context.Context, assignment *agentpb.BackingChangeAssignment, started workexecution.Attempt,
	staging *backupruntime.Staging, volumeRoot string,
) (_ mysqlrestorecandidate.StorageTransferEvidence, resultErr error) {
	var zero mysqlrestorecandidate.StorageTransferEvidence
	if ctx == nil || exchange == nil || staging == nil {
		return zero, invalidDirectMySQLCandidate()
	}
	bound, err := executionplan.OpenBackingChangeAssignment(assignment, exchange.identity)
	if err != nil {
		return zero, err
	}
	effect, err := directMySQLCandidateEffect(bound, started, time.Now())
	if err != nil {
		return zero, err
	}
	pin := bound.Runtime.GetMysqlServingRoot()
	if err := executionplan.ValidateMySQLServingRootPin(pin); err != nil {
		return zero, err
	}
	target, err := mySQLCandidateTransferTarget(bound, volumeRoot)
	if err != nil {
		return zero, err
	}
	scoped, cancel := context.WithDeadline(ctx, started.Deadline)
	defer cancel()
	revision, replay, err := exchange.BackingChangeGrant(scoped, started, effect)
	if err != nil {
		return zero, err
	}
	if bound.PendingGrantRevision != 0 && (!replay || revision != bound.PendingGrantRevision) {
		return zero, invalidDirectMySQLCandidate()
	}
	checkpoint := func(ctx context.Context, stage agentpb.BackingChangeMySQLHandoffStage, proof *agentpb.BackingChangeMySQLHandoffObservation) (*agentpb.BackingChangeMySQLHandoffObservation, error) {
		return exchange.mySQLHandoffCheckpoint(ctx, started, effect, revision, stage, proof)
	}
	retained, err := exchange.lookupMySQLHandoff(scoped, started, effect, revision, bound, checkpoint)
	if err != nil {
		return zero, err
	}
	candidate, err := mysqlrestorecandidate.New()
	if err != nil {
		return zero, err
	}
	defer func() {
		if err := candidate.Close(); err != nil {
			resultErr = errs.WrapJoined(errs.KindStorageUnavailable, resultErr, err)
		}
	}()
	var request mysqlrestorecandidate.Request
	var stopped mysqlrestorecandidate.HandoffEvidence
	if retained != nil {
		request = retained.request
		stopped, err = candidate.ResumeHandoff(scoped, request, retained.intent)
	} else {
		var result backupruntime.MySQLInstanceCandidateResult
		result, err = exchange.PrepareDirectMySQLCandidate(scoped, assignment, started, staging, nil)
		if err != nil {
			return zero, err
		}
		request = result.Request
		scope := MySQLCandidateBootstrapScope{TaskID: started.TaskID, WorkItemID: started.WorkItemID, AttemptID: started.ID,
			Executor: started.Executor, Effect: effect, GrantRevision: revision, RuntimeInput: bound.Plan.CandidateInput, Deadline: started.Deadline}
		var certificate [sha256.Size]byte
		certificate, err = exchange.reconcileMySQLPrivateAccess(scoped, started, scope, bound.Plan.Consumers, result, candidate)
		if err != nil {
			return zero, err
		}
		stopped, err = exchange.stopMySQLCandidate(scoped, candidate, result, staging, started, scope, pin, certificate, checkpoint)
	}
	if err != nil {
		return zero, err
	}
	if err := ensureMySQLHandoffCheckpoint(scoped, checkpoint, executionplan.MySQLCleanStop, mySQLCleanStopProof(stopped)); err != nil {
		return zero, err
	}
	return transferMySQLCandidate(scoped, candidate, request, stopped, target, checkpoint)
}

type mySQLHandoffCheckpointExchange func(context.Context, agentpb.BackingChangeMySQLHandoffStage,
	*agentpb.BackingChangeMySQLHandoffObservation) (*agentpb.BackingChangeMySQLHandoffObservation, error)

type retainedMySQLHandoff struct {
	request mysqlrestorecandidate.Request
	intent  mysqlrestorecandidate.HandoffIntent
}

func (exchange *nativeExchange) lookupMySQLHandoff(
	ctx context.Context,
	started workexecution.Attempt,
	effect backingchange.Effect,
	revision int64,
	bound executionplan.BoundBackingChange,
	checkpoint mySQLHandoffCheckpointExchange,
) (*retainedMySQLHandoff, error) {
	launch, err := exchange.LookupBackingChangeLaunch(ctx, started, effect, revision)
	if err != nil || launch == nil {
		return nil, err
	}
	loader, err := exchange.LookupBackingChangeMySQLLoader(ctx, started, effect, revision)
	if err != nil || loader == nil {
		return nil, err
	}
	proof, err := checkpoint(ctx, executionplan.MySQLShutdownIntent, nil)
	if err != nil || proof == nil {
		return nil, err
	}
	return openMySQLHandoff(bound, started, launch, *loader, proof)
}

func openMySQLHandoff(bound executionplan.BoundBackingChange, started workexecution.Attempt,
	boot *agentpb.BackingChangeCandidateLaunch, loader executionplan.MySQLLoaderObservation,
	observation *agentpb.BackingChangeMySQLHandoffObservation,
) (*retainedMySQLHandoff, error) {
	proof := observation.GetShutdownIntent()
	request := mysqlrestorecandidate.Request{TaskID: started.TaskID, AttemptID: started.ID,
		PointID: bound.Plan.RecoveryPoint, ServiceID: bound.Plan.Service,
		ImageReference: bound.Runtime.GetImageReference(), ImageID: "sha256:" + hex.EncodeToString(bound.Runtime.GetLocalImageIdSha256()),
		ExpectedCatalogInventorySHA256: hex.EncodeToString(bound.Artifact.GetArchive().GetCatalogInventorySha256())}
	digest, err := request.Digest()
	if err != nil || proof.GetCandidateId() != boot.GetContainerId() ||
		proof.GetSourceVolume() != boot.GetMysql().GetDataVolume() ||
		proof.GetLoaderId() != loader.HelperID ||
		hex.EncodeToString(proof.GetCatalogSha256()) != request.ExpectedCatalogInventorySHA256 ||
		hex.EncodeToString(digest[:]) != hex.EncodeToString(boot.GetMysql().GetRequestSha256()) ||
		len(proof.GetLogPrefixSha256()) != sha256.Size {
		return nil, invalidMySQLHandoffReply()
	}
	launch := mysqlrestorecandidate.Launch{
		ContainerID:   boot.GetContainerId(),
		NetworkID:     boot.GetMysql().GetNetworkId(),
		DataVolume:    boot.GetMysql().GetDataVolume(),
		RequestSHA256: hex.EncodeToString(digest[:]),
	}
	restored := mysqlrestorecandidate.RestoredEvidence{
		Boot: mysqlrestorecandidate.BootEvidence{ServerVersion: loader.ServerVersion,
			Runtime: mysql84protocol.InstanceRuntime{ContainerID: launch.ContainerID, ImageID: request.ImageID,
				StartedAt: time.Unix(0, loader.StartedAtUnixNano).
					UTC(),
				ServiceID: request.ServiceID, ServerUUID: loader.ServerUUID,
				DataVolume: launch.DataVolume, IsolationNetwork: launch.NetworkID}},
		LoaderContainerID:      loader.HelperID,
		CatalogInventorySHA256: request.ExpectedCatalogInventorySHA256,
		UserDatabases:          proof.GetUserDatabases(),
	}
	storage := mysqlrestorecandidate.HandoffStorage{
		VolumeName:      proof.GetSourceVolume(),
		Mountpoint:      proof.GetSourceMountpoint(),
		VolumeCreatedAt: proof.GetSourceVolumeCreatedAt(),
		Device:          proof.GetSourceDevice(),
		Inode:           proof.GetSourceInode(),
		UID:             proof.GetSourceUid(),
		GID:             proof.GetSourceGid(),
		Mode:            proof.GetSourceMode(),
	}
	return &retainedMySQLHandoff{
		request: request,
		intent: mysqlrestorecandidate.HandoffIntent{Launch: launch, Restored: restored,
			Storage: storage, LogPrefixSize: int(proof.GetLogPrefixSize()), LogPrefixHash: [sha256.Size]byte(proof.GetLogPrefixSha256())},
	}, nil
}

func (exchange *nativeExchange) stopMySQLCandidate(ctx context.Context, candidate *mysqlrestorecandidate.Executor,
	result backupruntime.MySQLInstanceCandidateResult, staging *backupruntime.Staging, started workexecution.Attempt,
	scope MySQLCandidateBootstrapScope, pin *agentpb.BackingInstanceMySQLServingRoot, certificate [sha256.Size]byte,
	checkpoint mySQLHandoffCheckpointExchange,
) (mysqlrestorecandidate.HandoffEvidence, error) {
	var stopped mysqlrestorecandidate.HandoffEvidence
	if err := staging.RequireInstanceRestoreSourceReleased(started, result.Request.PointID); err != nil {
		return stopped, err
	}
	err := exchange.mySQLCandidateBootstrapSource(started)(ctx, scope, func(bootstrap []byte) error {
		var err error
		stopped, err = candidate.PrepareHandoff(ctx, result.Request, result.Launch, result.Restored, bootstrap,
			func(ctx context.Context, intent mysqlrestorecandidate.HandoffIntent) error {
				if certificate != ([sha256.Size]byte{}) {
					current, err := candidate.ReadPrivateServingCertificatePin(
						ctx,
						result.Request,
						result.Launch,
						result.Restored,
						intent.Storage,
					)
					if err != nil {
						return err
					}
					if current != certificate {
						return invalidMySQLPrivateAccess()
					}
				}
				proof, err := mySQLShutdownIntentProof(intent)
				if err != nil {
					return err
				}
				return ensureMySQLHandoffCheckpoint(ctx, checkpoint, executionplan.MySQLShutdownIntent, proof)
			}, func(ctx context.Context, intent mysqlrestorecandidate.HandoffIntent, consume func([]byte) error) error {
				proof, err := mySQLShutdownIntentProof(intent)
				if err != nil {
					return err
				}
				digest, err := executionplan.MySQLShutdownIntentDigest(proof)
				if err != nil {
					return err
				}
				return exchange.useMySQLCandidateServingRoot(ctx, started, scope, pin, digest, consume)
			})
		return err
	})
	if err != nil {
		return mysqlrestorecandidate.HandoffEvidence{}, err
	}
	if !stopped.RequiresManagedVolumeTransfer {
		return mysqlrestorecandidate.HandoffEvidence{}, invalidDirectMySQLCandidate()
	}
	return stopped, nil
}

func transferMySQLCandidate(
	ctx context.Context,
	candidate *mysqlrestorecandidate.Executor,
	request mysqlrestorecandidate.Request,
	stopped mysqlrestorecandidate.HandoffEvidence,
	target mysqlrestorecandidate.StorageTarget,
	checkpoint mySQLHandoffCheckpointExchange,
) (mysqlrestorecandidate.StorageTransferEvidence, error) {
	var zero mysqlrestorecandidate.StorageTransferEvidence
	saved, err := checkpoint(ctx, executionplan.MySQLTransferIntent, nil)
	if err != nil {
		return zero, err
	}
	var result mysqlrestorecandidate.StorageTransferEvidence
	if saved != nil {
		observation := saved.GetTransferIntent()
		intent := mysqlrestorecandidate.StorageTransferIntent{Target: target, Source: stopped,
			Device: observation.GetDevice(), Inode: observation.GetInode()}
		transferred, checkpointErr := checkpoint(ctx, executionplan.MySQLTransferred, nil)
		if checkpointErr != nil {
			return zero, checkpointErr
		}
		if transferred != nil {
			expected, err := openTransferredMySQLStorage(intent, transferred)
			if err != nil {
				return zero, err
			}
			if err := candidate.VerifyTransferredStorage(ctx, request, expected); err != nil {
				return zero, err
			}
			return expected, nil
		}
		result, err = candidate.ResumeStorageTransfer(ctx, request, intent)
	} else {
		result, err = candidate.PrepareStorageTransfer(ctx, request, stopped, target,
			func(ctx context.Context, intent mysqlrestorecandidate.StorageTransferIntent) error {
				proof := &agentpb.BackingChangeMySQLHandoffObservation{Evidence: &agentpb.BackingChangeMySQLHandoffObservation_TransferIntent{
					TransferIntent: &agentpb.BackingChangeMySQLTransferIntent{Device: intent.Device, Inode: intent.Inode}}}
				return ensureMySQLHandoffCheckpoint(ctx, checkpoint, executionplan.MySQLTransferIntent, proof)
			})
	}
	if err != nil {
		return zero, err
	}
	proof := &agentpb.BackingChangeMySQLHandoffObservation{
		Evidence: &agentpb.BackingChangeMySQLHandoffObservation_Transferred{
			Transferred: &agentpb.BackingChangeMySQLTransferred{
				DockerVolume: result.DockerVolume,
				ServerUuid:   result.ServerUUID,
				TreeSha256:   result.TreeSHA256[:],
				Bytes:        result.Bytes,
				Entries:      result.Entries,
				TargetDevice: result.Intent.Device,
				TargetInode:  result.Intent.Inode,
			}},
	}
	if err := ensureMySQLHandoffCheckpoint(ctx, checkpoint, executionplan.MySQLTransferred, proof); err != nil {
		return zero, err
	}
	return result, nil
}

func openTransferredMySQLStorage(intent mysqlrestorecandidate.StorageTransferIntent,
	observation *agentpb.BackingChangeMySQLHandoffObservation,
) (mysqlrestorecandidate.StorageTransferEvidence, error) {
	proof := observation.GetTransferred()
	if proof == nil || len(proof.GetTreeSha256()) != sha256.Size ||
		proof.GetTargetDevice() != intent.Device || proof.GetTargetInode() != intent.Inode ||
		proof.GetServerUuid() != intent.Source.Intent.Restored.Boot.Runtime.ServerUUID {
		return mysqlrestorecandidate.StorageTransferEvidence{}, invalidMySQLHandoffReply()
	}
	return mysqlrestorecandidate.StorageTransferEvidence{Intent: intent, DockerVolume: proof.GetDockerVolume(),
		ServerUUID: proof.GetServerUuid(), TreeSHA256: [sha256.Size]byte(proof.GetTreeSha256()),
		Bytes: proof.GetBytes(), Entries: proof.GetEntries()}, nil
}

func ensureMySQLHandoffCheckpoint(ctx context.Context, checkpoint mySQLHandoffCheckpointExchange,
	stage agentpb.BackingChangeMySQLHandoffStage, proof *agentpb.BackingChangeMySQLHandoffObservation,
) error {
	ack, err := checkpoint(ctx, stage, proof)
	if err != nil {
		return err
	}
	if !proto.Equal(ack, proof) {
		return invalidMySQLHandoffReply()
	}
	return nil
}

func mySQLShutdownIntentProof(
	intent mysqlrestorecandidate.HandoffIntent,
) (*agentpb.BackingChangeMySQLHandoffObservation, error) {
	catalog, err := hex.DecodeString(intent.Restored.CatalogInventorySHA256)
	if err != nil || intent.LogPrefixSize < 1 || intent.LogPrefixSize > executionplan.MaximumMySQLHandoffLog {
		return nil, invalidMySQLHandoffReply()
	}
	return &agentpb.BackingChangeMySQLHandoffObservation{
		Evidence: &agentpb.BackingChangeMySQLHandoffObservation_ShutdownIntent{
			ShutdownIntent: &agentpb.BackingChangeMySQLShutdownIntent{CandidateId: intent.Launch.ContainerID,
				LoaderId: intent.Restored.LoaderContainerID, CatalogSha256: catalog, UserDatabases: intent.Restored.UserDatabases,
				SourceVolume: intent.Storage.VolumeName, SourceMountpoint: intent.Storage.Mountpoint,
				SourceVolumeCreatedAt: intent.Storage.VolumeCreatedAt, SourceDevice: intent.Storage.Device,
				SourceInode: intent.Storage.Inode, SourceUid: intent.Storage.UID, SourceGid: intent.Storage.GID,
				SourceMode: intent.Storage.Mode, LogPrefixSize: uint32(intent.LogPrefixSize), LogPrefixSha256: intent.LogPrefixHash[:]},
		},
	}, nil
}

func mySQLCleanStopProof(stopped mysqlrestorecandidate.HandoffEvidence) *agentpb.BackingChangeMySQLHandoffObservation {
	return &agentpb.BackingChangeMySQLHandoffObservation{
		Evidence: &agentpb.BackingChangeMySQLHandoffObservation_CleanStop{
			CleanStop: &agentpb.BackingChangeMySQLCleanStop{FinishedAtUnixNano: stopped.FinishedAt.UnixNano(),
				ShutdownLogSha256: stopped.ShutdownLogHash[:]},
		},
	}
}

func mySQLCandidateTransferTarget(
	bound executionplan.BoundBackingChange,
	root string,
) (mysqlrestorecandidate.StorageTarget, error) {
	var zero mysqlrestorecandidate.StorageTarget
	plan, compose := bound.Plan, bound.Runtime.GetCompose()
	volumeDir, err := environmentpath.Derive(
		root,
		environmentpath.Scope{ProjectKind: environmentpath.ProjectKindBacking,
			ProjectID: plan.BackingProject, EnvironmentID: plan.Environment},
	)
	if err != nil || compose.GetAuthorizedVolumeDir() != volumeDir {
		return zero, invalidDirectMySQLCandidate()
	}
	candidateKey := "db-" + strings.ToLower(plan.CandidateVolume)
	var candidateFound bool
	for _, volume := range compose.GetVolumes() {
		if volume.GetVolumeId() == plan.CandidateVolume && volume.GetComposeName() == candidateKey &&
			volume.GetDockerName() == executionplan.MySQLCandidateManagedVolume(plan) {
			candidateFound = true
			break
		}
	}
	if !candidateFound {
		return zero, invalidDirectMySQLCandidate()
	}
	var priorKey string
	if plan.PriorRuntime != nil {
		prior := bound.Prior
		if prior == nil || prior.Validate(root) != nil || prior.HostID != bound.Attempt.Executor.HostID ||
			prior.AuthorizedVolumeDirectory != volumeDir || prior.Target.Engine != backingchange.MySQL ||
			prior.Target.DataVolumeID != plan.PriorVolume {
			return zero, invalidDirectMySQLCandidate()
		}
		priorKey = prior.Target.DataVolumeKey
	} else {
		absence := bound.PriorAbsence
		if absence == nil || absence.Validate(root) != nil || absence.HostID != bound.Attempt.Executor.HostID ||
			absence.AuthorizedVolumeDirectory != volumeDir || absence.ServiceID != plan.Service {
			return zero, invalidDirectMySQLCandidate()
		}
		if absence.RetainedVolume != nil {
			if absence.RetainedVolume.ID != plan.PriorVolume {
				return zero, invalidDirectMySQLCandidate()
			}
			priorKey = absence.RetainedVolume.Key
		} else if plan.PriorVolume != "" {
			return zero, invalidDirectMySQLCandidate()
		}
	}
	if plan.PriorVolume == plan.CandidateVolume || priorKey == candidateKey {
		return zero, invalidDirectMySQLCandidate()
	}
	return mysqlrestorecandidate.StorageTarget{VolumeRoot: root, BackingServiceID: plan.BackingProject,
		EnvironmentID: plan.Environment, AuthorizedVolumeDir: volumeDir, CandidateVolumeID: plan.CandidateVolume,
		CandidateComposeKey: candidateKey, PriorVolumeID: plan.PriorVolume, PriorComposeKey: priorKey,
		MaxBytes: backupformat.MaxStoredBytes, MaxEntries: executionplan.MaximumMySQLTransferEntries}, nil
}
