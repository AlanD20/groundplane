package backingfence

import (
	"context"
	"encoding/hex"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/mysqlrestorecandidate"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"github.com/containerd/errdefs"
	"github.com/moby/moby/client"
)

type MySQLDirectFenceInput struct {
	Attempt           workexecution.Attempt
	Plan              backingchange.Plan
	Grant             backingchange.Effect
	GrantRevision     int64
	RuntimeInput      []byte
	PriorInput        []byte
	ArtifactInput     []byte
	Verified          backingchange.Receipt
	Dormant           executionplan.DormantBackingCandidate
	Origin            mysqlrestorecandidate.Request
	Adopted           mysqlrestorecandidate.StorageTransferEvidence
	ReviewedConsumers []executionplan.MySQLFenceConsumer
}

type mySQLCensusStorage interface {
	VerifyCensusDormantStorage(
		context.Context,
		mysqlrestorecandidate.Request,
		mysqlrestorecandidate.StorageTransferEvidence,
		mysqlrestorecandidate.DormantManagedStorage,
	) error
}

// ProveMySQLDirectAbsence accepts only a reviewed missing-primary restore
// and its exact verified, never-started service candidate. It performs no
// Docker or filesystem mutation. The caller must own the authenticated native
// grant and exclusive Backing Service lifecycle on the selected Agent.
func (executor *Executor) ProveMySQLDirectAbsence(ctx context.Context, input MySQLDirectFenceInput) (
	_ backingchange.MySQLFenceAbsence, resultErr error,
) {
	if executor == nil || executor.docker == nil || ctx == nil {
		return backingchange.MySQLFenceAbsence{}, invalidMySQLAbsenceCensus()
	}
	storage, err := mysqlrestorecandidate.New()
	if err != nil {
		return backingchange.MySQLFenceAbsence{}, err
	}
	defer func() {
		if err := storage.Close(); err != nil {
			resultErr = errs.WrapJoined(errs.KindStorageUnavailable, resultErr, err)
		}
	}()
	return executor.proveMySQLDirectAbsence(ctx, input, storage, time.Now())
}

type mySQLFenceCensus struct {
	target  AbsenceTarget
	direct  directCensusCandidate
	binding mysqlrestorecandidate.DormantManagedStorage
}

func (executor *Executor) proveMySQLDirectAbsence(ctx context.Context, input MySQLDirectFenceInput,
	storage mySQLCensusStorage, now time.Time,
) (backingchange.MySQLFenceAbsence, error) {
	census, err := openMySQLAbsenceCensus(executor.volumeRoot, input, now)
	if err != nil {
		return backingchange.MySQLFenceAbsence{}, err
	}
	ctx, cancel := context.WithDeadline(ctx, input.Attempt.Deadline)
	defer cancel()
	return executor.proveBoundMySQLAbsence(ctx, census, func(ctx context.Context) error {
		return storage.VerifyCensusDormantStorage(ctx, input.Origin, input.Adopted, census.binding)
	})
}

func (executor *Executor) proveBoundMySQLAbsence(ctx context.Context, census mySQLFenceCensus,
	verifyStorage func(context.Context) error,
) (backingchange.MySQLFenceAbsence, error) {
	var zero backingchange.MySQLFenceAbsence
	ctx, boundCensus := context.WithTimeout(ctx, absenceLimit)
	defer boundCensus()
	if err := verifyStorage(ctx); err != nil {
		return zero, err
	}
	observed, err := executor.proveAbsence(ctx, census.target, nil, &census.direct)
	if err != nil {
		return zero, err
	}
	if err := verifyStorage(ctx); err != nil {
		return zero, err
	}
	network, err := executor.censusNetwork(ctx, census.target, census.target.ConsumerNetwork, false)
	if err != nil {
		return zero, err
	}
	if network.ID != observed.ConsumerDockerID || network.ID != census.target.ConsumerNetwork.DockerID ||
		observed.DormantCandidateID != census.direct.ContainerID ||
		!mysqlCheckedConsumerMembers(network, "", observed.CheckedConsumerIDs) {
		return zero, invalidMySQLAbsenceCensus()
	}
	if id := census.target.PriorContainerID; id != "" {
		if err := executor.requireMySQLOriginalAbsent(ctx, id); err != nil {
			return zero, err
		}
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	reviewed := census.direct.mysqlConsumers
	attachIDs := make([]string, 0, len(reviewed))
	for _, consumer := range reviewed {
		attachIDs = append(attachIDs, consumer.AttachID)
	}
	return backingchange.MySQLFenceAbsence{ProjectID: observed.ProjectID, EnvironmentID: observed.EnvironmentID,
		ServiceID: observed.ServiceID, PriorContainerID: observed.PriorContainerID, ConsumerNetworkID: observed.ConsumerNetworkID,
		ConsumerDockerID: observed.ConsumerDockerID, DormantCandidateID: observed.DormantCandidateID,
		CheckedConsumerIDs: observed.CheckedConsumerIDs, CheckedAttachIDs: attachIDs, ObservedVolumeIDs: observed.ObservedVolumeIDs}, nil
}

func (executor *Executor) requireMySQLOriginalAbsent(ctx context.Context, id string) error {
	if _, err := executor.docker.ContainerInspect(ctx, id, client.ContainerInspectOptions{}); !errdefs.IsNotFound(err) {
		return censusConflict("reviewed missing MySQL original reappeared during the census", err)
	}
	return nil
}

func openMySQLAbsenceCensus(root string, input MySQLDirectFenceInput, at time.Time) (mySQLFenceCensus, error) {
	prior, err := executionplan.OpenBackingInstanceAbsence(
		input.PriorInput,
		input.Plan,
		input.Attempt.Executor.HostID,
		root,
	)
	if err != nil {
		return mySQLFenceCensus{}, err
	}
	target := AbsenceTarget{ProjectID: prior.ProjectID, EnvironmentID: prior.EnvironmentID, ServiceID: prior.ServiceID,
		ConsumerNetwork: AbsenceNetwork{ID: prior.ConsumerNetworkID, DockerID: prior.ConsumerDockerID}}
	if prior.PriorRuntime != nil {
		target.PriorContainerID = prior.PriorRuntime.ContainerID
	}
	if prior.RetainedVolume != nil {
		target.RetainedVolumes = []AbsenceVolume{{ID: prior.RetainedVolume.ID, Key: prior.RetainedVolume.Key}}
	}
	return openMySQLFenceCensus(root, input, target, prior.AuthorizedVolumeDirectory, at)
}

func openMySQLFenceCensus(root string, input MySQLDirectFenceInput, target AbsenceTarget, volumeDir string,
	at time.Time,
) (mySQLFenceCensus, error) {
	var zero mySQLFenceCensus
	attempt, plan := input.Attempt, input.Plan
	if attempt.Validate() != nil || attempt.Direction != workexecution.Forward ||
		attempt.Executor.Executor != workexecution.Agent ||
		attempt.StartedAt == nil ||
		attempt.FinishedAt != nil ||
		at.Before(*attempt.StartedAt) ||
		!at.Before(attempt.Deadline) ||
		input.GrantRevision <= 0 {
		return zero, invalidMySQLFenceCandidate()
	}
	if err := validateMySQLFenceGrant(input); err != nil {
		return zero, err
	}
	runtime, err := executionplan.OpenBackingInstanceRuntime(input.RuntimeInput, plan)
	if err != nil {
		return zero, err
	}
	if err := executionplan.ValidateBackingInstanceRuntimeHost(runtime, attempt.Executor.HostID); err != nil {
		return zero, err
	}
	if err := executionplan.ValidateVerifiedMySQLCandidate(input.Dormant, plan, runtime, input.Verified); err != nil {
		return zero, err
	}
	restore, err := executionplan.OpenBackingInstanceRestoreCandidateArtifact(
		attempt,
		plan,
		input.Verified.Effect,
		input.ArtifactInput,
	)
	if err != nil {
		return zero, err
	}
	if restore.GetArchive().
		GetFormat() !=
		agentpb.BackupInstanceArchiveFormat_BACKUP_INSTANCE_ARCHIVE_FORMAT_MYSQL_SHELL_DUMP_V1 ||
		input.Origin.ExpectedCatalogInventorySHA256 != hex.EncodeToString(
			restore.GetArchive().GetCatalogInventorySha256(),
		) {
		return zero, invalidMySQLFenceCandidate()
	}
	artifact, adopted, candidate := runtime.GetCompose(), input.Adopted, input.Dormant
	if !mySQLCensusAdoptionMatches(input, target, root, volumeDir) || len(artifact.GetVolumes()) != 1 ||
		artifact.GetVolumes()[0].GetVolumeId() != candidate.DataVolumeID || artifact.GetVolumes()[0].GetDockerName() != candidate.DataDockerName ||
		artifact.GetVolumes()[0].GetComposeName() != adopted.Intent.Target.CandidateComposeKey ||
		artifact.GetAuthorizedVolumeDir() != volumeDir || input.Origin.ImageReference != runtime.GetImageReference() {
		return zero, invalidMySQLFenceCandidate()
	}
	network, err := networkname.New(target.ConsumerNetwork.ID)
	if err != nil {
		return zero, err
	}
	service := artifact.GetServices()[0]
	direct := DormantCandidate{
		ContainerID:      candidate.ContainerID,
		ImageID:          candidate.LocalImageID,
		ComposeName:      service.GetComposeName(),
		AppliedPlanID:    plan.ID,
		RenderGeneration: runtime.GetRenderGeneration(),
		ConfigSHA256:     candidate.ConfigSHA256,
		Volume:           AbsenceVolume{ID: candidate.DataVolumeID, Key: adopted.Intent.Target.CandidateComposeKey},
	}
	if !validDirectCensusCandidate(target, direct) {
		return zero, invalidMySQLFenceCandidate()
	}
	source, err := openMySQLAbsenceSource(input)
	if err != nil {
		return zero, err
	}
	if source.privateID == target.ConsumerNetwork.DockerID {
		return zero, invalidMySQLFenceCandidate()
	}
	binding := mysqlrestorecandidate.DormantManagedStorage{ContainerID: direct.ContainerID, PlanID: plan.ID,
		ComposeProject: artifact.GetProjectName(), ComposeService: direct.ComposeName, ConsumerNetwork: network, ConsumerNetworkID: target.ConsumerNetwork.DockerID,
		ComposeConfigHash: hex.EncodeToString(candidate.ConfigSHA256[:]), ConfigImage: service.GetImageReference(),
		RenderGeneration: direct.RenderGeneration}
	return mySQLFenceCensus{target: target, direct: directCensusCandidate{
		DormantCandidate: direct, mysql: &source, mysqlConsumers: input.ReviewedConsumers,
	}, binding: binding}, nil
}

func validateMySQLFenceGrant(input MySQLDirectFenceInput) error {
	progress, err := input.Plan.NewCutover(input.Attempt.Input)
	if err != nil {
		return err
	}
	progress, err = progress.Begin(input.Plan)
	if err != nil {
		return err
	}
	progress, err = progress.Acknowledge(input.Plan, input.Verified)
	if err != nil {
		return err
	}
	progress, err = progress.Begin(input.Plan)
	if err != nil || progress.Pending == nil || *progress.Pending != input.Grant ||
		input.Grant.Step != backingchange.FenceOriginal {
		return invalidMySQLFenceCandidate()
	}
	return nil
}

func mySQLCensusAdoptionMatches(input MySQLDirectFenceInput, owner AbsenceTarget, root, volumeDir string) bool {
	adopted, candidate := input.Adopted, input.Dormant
	target := adopted.Intent.Target
	var priorKey string
	if len(owner.RetainedVolumes) == 1 {
		priorKey = owner.RetainedVolumes[0].Key
	}
	return lowerHexID(owner.ConsumerNetwork.DockerID) && target.VolumeRoot == root &&
		target.AuthorizedVolumeDir == volumeDir &&
		target.BackingServiceID == input.Plan.BackingProject &&
		target.EnvironmentID == input.Plan.Environment &&
		target.CandidateVolumeID == candidate.DataVolumeID &&
		target.PriorVolumeID == input.Plan.PriorVolume &&
		target.PriorComposeKey == priorKey &&
		adopted.Intent.Device == candidate.DataDevice &&
		adopted.Intent.Inode == candidate.DataInode &&
		adopted.DockerVolume == candidate.DataDockerName &&
		input.Origin.ServiceID == owner.ServiceID &&
		input.Origin.TaskID == input.Attempt.TaskID &&
		input.Origin.AttemptID == input.Attempt.ID &&
		input.Origin.PointID == input.Plan.RecoveryPoint &&
		input.Origin.ImageID == candidate.LocalImageID
}

func invalidMySQLAbsenceCensus() error {
	return errs.New(
		errs.KindStateConflict,
		"MySQL missing-primary census requires the exact dormant candidate and reviewed consumer network",
	)
}

func invalidMySQLFenceCandidate() error {
	return errs.New(
		errs.KindStateConflict,
		"MySQL fencing requires the exact staged replacement and authenticated fence grant",
	)
}
