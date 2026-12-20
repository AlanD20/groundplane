package backupruntime

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backupobject"
	"github.com/AlanD20/groundplane/internal/common/backupvolume"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/backupvolumefs"
	"github.com/AlanD20/groundplane/internal/infra/docker/mysqlinstancebackup"
	"github.com/AlanD20/groundplane/internal/infra/docker/mysqlrestorecandidate"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// mysqlInstanceLoaderCheckpoint is the local view of the loader observation
// and its exact original boot authorization. It carries no credentials.
type mysqlInstanceLoaderCheckpoint struct {
	Launch                        mysqlrestorecandidate.Launch
	Boot                          mysqlrestorecandidate.BootEvidence
	StageDevice, StageInode       uint64
	HelperID, HelperRequestSHA256 string
}

func prepareMySQLInstanceCandidate(
	ctx context.Context,
	plan mysqlCandidatePlan,
	deps MySQLInstanceCandidateDependencies,
) (_ MySQLInstanceCandidateResult, resultErr error) {
	download, release, err := deps.Download(ctx)
	defer func() {
		if release != nil {
			release()
		}
	}()
	if err != nil {
		return MySQLInstanceCandidateResult{}, err
	}
	if download.Authority != nil {
		return MySQLInstanceCandidateResult{}, invalidMySQLInstanceCandidate()
	}
	download.Authority = plan.archive
	source, err := downloadInstanceRestoreArchive(ctx, download)
	if err != nil {
		return MySQLInstanceCandidateResult{}, err
	}
	stage, err := deps.Stages.Prepare(
		ctx,
		plan.spec,
		plan.selection.Archive.GetTreeSizeBytes()+backupvolume.RestoreHeadroom,
	)
	if err != nil {
		return MySQLInstanceCandidateResult{}, err
	}
	defer func() {
		if err := stage.Close(); err != nil {
			resultErr = errs.WrapJoined(errs.KindStorageUnavailable, resultErr, err)
		}
	}()
	materialized, err := source.materialize(ctx, stage)
	if err != nil {
		return MySQLInstanceCandidateResult{}, err
	}
	if materialized.PointID != plan.request.PointID || materialized.Inode == 0 {
		return MySQLInstanceCandidateResult{}, invalidMySQLInstanceCandidate()
	}
	if release != nil {
		release()
		release = nil
	}
	return withMySQLCandidateBootstrap(ctx, deps, func(password []byte) (MySQLInstanceCandidateResult, error) {
		launch, boot, err := deps.Candidate.Prepare(
			ctx,
			plan.request,
			password,
			func(ctx context.Context, launch mysqlrestorecandidate.Launch) error {
				wire, err := encodeMySQLInstanceCandidateLaunch(launch)
				if err != nil {
					return err
				}
				return deps.Record(ctx, wire)
			},
		)
		if err != nil {
			return MySQLInstanceCandidateResult{}, err
		}
		checkpoint := mysqlInstanceLoaderCheckpoint{Launch: launch, Boot: boot,
			StageDevice: materialized.Device, StageInode: materialized.Inode}
		return restoreMySQLInstanceLoader(ctx, plan, checkpoint, false, password, deps)
	})
}

func resumeMySQLInstanceCandidate(ctx context.Context, plan mysqlCandidatePlan, launch mysqlrestorecandidate.Launch,
	retained *mysqlInstanceLoaderCheckpoint, deps MySQLInstanceCandidateDependencies,
) (_ MySQLInstanceCandidateResult, resultErr error) {
	if retained == nil && deps.RecordLoader == nil {
		return MySQLInstanceCandidateResult{}, invalidMySQLInstanceCandidate()
	}
	stage, err := deps.Stages.Open(ctx, plan.spec)
	if err != nil {
		return MySQLInstanceCandidateResult{}, err
	}
	defer func() {
		if err := stage.Close(); err != nil {
			resultErr = errs.WrapJoined(errs.KindStorageUnavailable, resultErr, err)
		}
	}()
	fd, device, inode, err := stage.DuplicateDirectory()
	if err != nil {
		return MySQLInstanceCandidateResult{}, err
	}
	defer func() {
		if err := fd.Close(); err != nil {
			resultErr = errs.WrapJoined(errs.KindStorageUnavailable, resultErr, err)
		}
	}()
	if retained != nil {
		if inode == 0 || device != retained.StageDevice || inode != retained.StageInode {
			return MySQLInstanceCandidateResult{}, invalidMySQLInstanceCandidate()
		}
		return withMySQLCandidateBootstrap(ctx, deps, func(password []byte) (MySQLInstanceCandidateResult, error) {
			return restoreMySQLInstanceLoader(ctx, plan, *retained, true, password, deps)
		})
	}
	bounds := backupvolumefs.InstanceArchiveBounds{MaxEntries: plan.selection.Staging.GetMaxEntries(),
		MaxTreeBytes: plan.selection.Staging.GetMaxTreeBytes(), MaxPlaintextBytes: plan.selection.Staging.GetMaxPlaintextBytes()}
	archiveStage, err := backupvolumefs.OpenInstanceStage(ctx, fd, device, inode, bounds)
	if err != nil {
		return MySQLInstanceCandidateResult{}, err
	}
	// The boot checkpoint does not contain a stage inode. Before admitting the
	// first loader on replay, reprove the full restored bytes and exact shape
	// against the sealed artifact rather than downloading the object again.
	evidence, readErr := archiveStage.Capture(ctx, io.Discard, backupobject.SourceFormatMySQLInstance)
	if err := errs.WrapJoined(errs.KindStorageUnavailable, readErr, archiveStage.Close()); err != nil {
		return MySQLInstanceCandidateResult{}, err
	}
	if !matchesMySQLMaterializedArchive(plan, evidence) {
		return MySQLInstanceCandidateResult{}, invalidMySQLInstanceCandidate()
	}
	return withMySQLCandidateBootstrap(ctx, deps, func(password []byte) (MySQLInstanceCandidateResult, error) {
		boot, err := deps.Candidate.ResumeBoot(ctx, plan.request, launch, password)
		if err != nil {
			return MySQLInstanceCandidateResult{}, err
		}
		checkpoint := mysqlInstanceLoaderCheckpoint{Launch: launch, Boot: boot,
			StageDevice: device, StageInode: inode}
		return restoreMySQLInstanceLoader(ctx, plan, checkpoint, false, password, deps)
	})
}

func matchesMySQLMaterializedArchive(plan mysqlCandidatePlan, proof backupvolumefs.InstanceTarEvidence) bool {
	selected, evidence := plan.selection.Archive, plan.selection.ExpectedEvidence
	return proof.TreeSizeBytes == selected.GetTreeSizeBytes() &&
		proof.Archive.Source.SizeBytes == evidence.GetSourceSizeBytes() &&
		bytes.Equal(proof.Archive.Source.SHA256[:], evidence.GetSourceSha256()) &&
		proof.Archive.Archive.EntryCount == selected.GetEntryCount() &&
		bytes.Equal(proof.Archive.Archive.ContentManifestSHA256[:], selected.GetContentManifestSha256()) &&
		bytes.Equal(proof.Archive.Archive.FullTreeSHA256[:], selected.GetFullTreeSha256())
}

func withMySQLCandidateBootstrap(ctx context.Context, deps MySQLInstanceCandidateDependencies,
	effect func([]byte) (MySQLInstanceCandidateResult, error),
) (MySQLInstanceCandidateResult, error) {
	if err := ctx.Err(); err != nil {
		return MySQLInstanceCandidateResult{}, err
	}
	var outcome MySQLInstanceCandidateResult
	var effectErr error
	calls := 0
	secretErr := deps.UseBootstrap(ctx, func(value []byte) error {
		calls++
		if calls != 1 {
			return invalidMySQLInstanceCandidate()
		}
		if err := ctx.Err(); err != nil {
			effectErr = err
			return err
		}
		outcome, effectErr = effect(value)
		return effectErr
	})
	if calls != 1 {
		if calls == 0 && secretErr != nil {
			return MySQLInstanceCandidateResult{}, secretErr
		}
		return MySQLInstanceCandidateResult{}, invalidMySQLInstanceCandidate()
	}
	if effectErr != nil {
		return MySQLInstanceCandidateResult{}, effectErr
	}
	if secretErr != nil {
		return MySQLInstanceCandidateResult{}, secretErr
	}
	if err := ctx.Err(); err != nil {
		return MySQLInstanceCandidateResult{}, err
	}
	return outcome, nil
}

func restoreMySQLInstanceLoader(ctx context.Context, plan mysqlCandidatePlan, checkpoint mysqlInstanceLoaderCheckpoint,
	retained bool, password []byte, deps MySQLInstanceCandidateDependencies,
) (MySQLInstanceCandidateResult, error) {
	request, err := deps.Candidate.RestoreRequest(ctx, plan.request, checkpoint.Launch, checkpoint.Boot,
		plan.tool.Image.RepositoryDigest, plan.tool.LocalImageID, nil)
	if err != nil {
		return MySQLInstanceCandidateResult{}, err
	}
	var launch mysqlinstancebackup.Launch
	if retained {
		launch, err = mysqlinstancebackup.RetainedRestoreLaunch(request, checkpoint.HelperID)
		if err != nil || launch.RequestSHA256 != checkpoint.HelperRequestSHA256 {
			return MySQLInstanceCandidateResult{}, invalidMySQLInstanceCandidate()
		}
	} else {
		recorder := mysqlCandidateLoaderRecorder{plan: plan, checkpoint: checkpoint, record: deps.RecordLoader}
		launch, err = deps.Loader.Run(ctx, request, mysqlinstancebackup.Credential{User: "root", Password: password}, recorder)
		if err != nil {
			return MySQLInstanceCandidateResult{}, err
		}
	}
	verified, err := deps.Candidate.VerifyRestored(ctx, plan.request, checkpoint.Launch, checkpoint.Boot, password,
		deps.Loader, request, launch)
	if err != nil {
		return MySQLInstanceCandidateResult{}, err
	}
	return MySQLInstanceCandidateResult{Request: plan.request, Launch: checkpoint.Launch, Restored: verified}, nil
}

type mysqlCandidateLoaderRecorder struct {
	plan       mysqlCandidatePlan
	checkpoint mysqlInstanceLoaderCheckpoint
	record     func(context.Context, executionplan.MySQLLoaderObservation) error
}

func (recorder mysqlCandidateLoaderRecorder) RecordMySQLInstanceBackupLaunch(
	ctx context.Context,
	launch mysqlinstancebackup.Launch,
) error {
	checkpoint, plan := recorder.checkpoint, recorder.plan
	observation := executionplan.MySQLLoaderObservation{
		ContainerID: checkpoint.Launch.ContainerID, StartedAtUnixNano: checkpoint.Boot.Runtime.StartedAt.UnixNano(),
		ServerUUID: checkpoint.Boot.Runtime.ServerUUID, ServerVersion: checkpoint.Boot.ServerVersion,
		StageVolumeName: launch.Request.StagingVolume, StageDevice: checkpoint.StageDevice, StageInode: checkpoint.StageInode,
		ArtifactSHA256:    plan.bound.Plan.RestoreArtifact.SHA256,
		ArchiveTreeSHA256: hex.EncodeToString(plan.bound.Artifact.GetArchive().GetFullTreeSha256()),
		HelperID:          launch.HelperID, HelperRequestSHA256: launch.RequestSHA256,
	}
	if err := plan.validateLoaderObservation(checkpoint.Launch, observation); err != nil {
		return err
	}
	return recorder.record(ctx, observation)
}

func (plan mysqlCandidatePlan) validateLoaderObservation(
	launch mysqlrestorecandidate.Launch,
	observed executionplan.MySQLLoaderObservation,
) error {
	wire, err := encodeMySQLInstanceCandidateLaunch(launch)
	if err != nil {
		return err
	}
	return executionplan.ValidateMySQLLoaderObservation(observed, wire, plan.started, plan.bound.Plan,
		plan.bound.Artifact, plan.bound.Runtime, time.Now())
}

func (plan mysqlCandidatePlan) openLoaderCheckpoint(launch mysqlrestorecandidate.Launch,
	observed executionplan.MySQLLoaderObservation,
) (mysqlInstanceLoaderCheckpoint, error) {
	if err := plan.validateLoaderObservation(launch, observed); err != nil {
		return mysqlInstanceLoaderCheckpoint{}, err
	}
	return mysqlInstanceLoaderCheckpoint{Launch: launch, Boot: mysqlrestorecandidate.BootEvidence{
		ServerVersion: observed.ServerVersion,
		Runtime: mysqlinstancebackup.Runtime{ContainerID: launch.ContainerID, ImageID: plan.request.ImageID,
			StartedAt: time.Unix(0, observed.StartedAtUnixNano).UTC(), ServiceID: plan.request.ServiceID,
			ServerUUID: observed.ServerUUID, DataVolume: launch.DataVolume, IsolationNetwork: launch.NetworkID},
	}, StageDevice: observed.StageDevice, StageInode: observed.StageInode, HelperID: observed.HelperID,
		HelperRequestSHA256: observed.HelperRequestSHA256}, nil
}

func encodeMySQLInstanceCandidateLaunch(
	launch mysqlrestorecandidate.Launch,
) (*agentpb.BackingChangeCandidateLaunch, error) {
	if !validMySQLCandidateDigest(launch.ContainerID) || !validMySQLCandidateDigest(launch.NetworkID) ||
		!validMySQLCandidateDigest(launch.RequestSHA256) {
		return nil, invalidMySQLInstanceCandidate()
	}
	request, err := hex.DecodeString(launch.RequestSHA256)
	if err != nil {
		return nil, invalidMySQLInstanceCandidate()
	}
	return &agentpb.BackingChangeCandidateLaunch{
		ContainerId: launch.ContainerID,
		Engine: &agentpb.BackingChangeCandidateLaunch_Mysql{Mysql: &agentpb.BackingChangeMySQLLaunch{
			NetworkId: launch.NetworkID, DataVolume: launch.DataVolume, RequestSha256: request,
		}},
	}, nil
}

func openMySQLInstanceCandidateLaunch(
	wire *agentpb.BackingChangeCandidateLaunch,
	request mysqlrestorecandidate.Request,
) (mysqlrestorecandidate.Launch, error) {
	engine := wire.GetMysql()
	if engine == nil || executionplan.RejectUnknown(wire) != nil || !validMySQLCandidateDigest(wire.GetContainerId()) ||
		!validMySQLCandidateDigest(
			engine.GetNetworkId(),
		) || engine.GetDataVolume() != "gp-mysql-green-"+strings.ToLower(request.AttemptID)+"-data" ||
		len(
			engine.GetRequestSha256(),
		) != sha256.Size || [sha256.Size]byte(engine.GetRequestSha256()) == [sha256.Size]byte{} {
		return mysqlrestorecandidate.Launch{}, invalidMySQLInstanceCandidate()
	}
	return mysqlrestorecandidate.Launch{ContainerID: wire.GetContainerId(), NetworkID: engine.GetNetworkId(),
		DataVolume: engine.GetDataVolume(), RequestSHA256: hex.EncodeToString(engine.GetRequestSha256())}, nil
}

func validMySQLCandidateDigest(value string) bool {
	if len(value) != 2*sha256.Size || value != strings.ToLower(value) {
		return false
	}
	var digest [sha256.Size]byte
	_, err := hex.Decode(digest[:], []byte(value))
	return err == nil && digest != [sha256.Size]byte{}
}
