package composehelper

import (
	"context"
	"net/netip"
	"strconv"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/pkg/errs"
	"gopkg.in/yaml.v3"
)

type PostgresRollbackFencedPair struct {
	Original      backingfence.Observation
	OriginalData  backingchange.PostgresStorageIdentity
	Candidate     backingfence.Observation
	CandidateData backingchange.PostgresStorageIdentity
}

// FenceDirectPostgresRollbackCandidate acts on only the previously accepted
// serving replacement. A replay may admit a previously unadmitted action on
// the same still-running candidate. A nil recorder on replay permits only
// inspection of the finished fence. The caller must own the rollback lifecycle
// claim and authenticate the exact pending FenceCurrent grant.
func FenceDirectPostgresRollbackCandidate(ctx context.Context, input PostgresRollbackInspectionInput,
	grantReplay bool, admit backingfence.AdmitRollbackMutation,
) (_ PostgresRollbackFencedPair, resultErr error) {
	var zero PostgresRollbackFencedPair
	if ctx == nil || !grantReplay && admit == nil {
		return zero, invalidPostgresRollbackInspection()
	}
	if _, bounded := ctx.Deadline(); !bounded {
		return zero, invalidPostgresRollbackInspection()
	}
	prior, err := validateDirectPostgresRollbackInspection(input)
	if err != nil {
		return zero, err
	}
	started := input.Serving.Observation.Candidate
	spec, err := openPostgresRollbackCandidateSpec(input)
	if err != nil {
		return zero, err
	}
	if started.Network != spec.network || !matchesPostgresLifecycleZone(spec, prior.ConsumerNetworkID) ||
		started.Prepared.ArtifactID != spec.artifact.ArtifactId || started.Prepared.LocalImageID != spec.image ||
		started.Prepared.DataVolumeID != input.Restore.Adopted.VolumeID || started.Prepared.DataDockerName != input.Restore.Adopted.DockerVolume ||
		started.Prepared.DataDevice != input.Restore.Adopted.DataDevice || started.Prepared.DataInode != input.Restore.Adopted.DataInode {
		return zero, invalidPostgresRollbackInspection()
	}
	target, err := servingPostgresRollbackTarget(input, spec, started)
	if err != nil {
		return zero, err
	}
	address, err := netip.ParseAddr(started.Address)
	if err != nil {
		return zero, invalidPostgresRollbackInspection()
	}
	accepted := backingfence.DirectStartedCandidate{StartedAt: started.StartedAt,
		NetworkID: started.NetworkID, EndpointID: started.EndpointID, Address: address,
		DormantCandidate: backingfence.DormantCandidate{ContainerID: target.ContainerID, ImageID: target.ImageID,
			ComposeName: target.ComposeName, AppliedPlanID: target.AppliedPlanID, RenderGeneration: target.RenderGeneration,
			ConfigSHA256: started.Prepared.ConfigSHA256, Volume: backingfence.AbsenceVolume{ID: target.DataVolumeID, Key: target.DataVolumeKey}},
	}
	engine, err := backingfence.New(input.Restore.VolumeRoot)
	if err != nil {
		return zero, err
	}
	defer func() {
		if err := engine.Close(); err != nil {
			resultErr = errs.WrapJoined(errs.KindRequestFailed, resultErr, err)
		}
	}()
	verifyOriginal := func(ctx context.Context) (backingfence.Observation, error) {
		before, err := InspectPostgresRetainedData(ctx, input.Restore.VolumeRoot, prior.Target)
		if err != nil {
			return backingfence.Observation{}, err
		}
		observed, err := engine.Inspect(ctx, prior.Target)
		if err != nil {
			return backingfence.Observation{}, err
		}
		after, err := InspectPostgresRetainedData(ctx, input.Restore.VolumeRoot, prior.Target)
		if err != nil {
			return backingfence.Observation{}, err
		}
		if before != input.Original.Data || after != before ||
			!isRecordedPostgresRollbackOriginal(observed, prior.Target, input.Original) {
			return backingfence.Observation{}, invalidPostgresRollbackInspection()
		}
		return observed, nil
	}
	checkPairScope := func(ctx context.Context) error {
		return engine.RequirePostgresRollbackMembers(ctx, prior.Target, target)
	}
	checkCandidateData := func(ctx context.Context) error {
		data, err := InspectPostgresRetainedData(ctx, input.Restore.VolumeRoot, target)
		if err != nil {
			return err
		}
		if data.Device != started.Prepared.DataDevice || data.Inode != started.Prepared.DataInode {
			return invalidPostgresRollbackInspection()
		}
		return nil
	}
	inspectCandidate := func(ctx context.Context, stopped bool) (backingfence.Observation, error) {
		if err := checkCandidateData(ctx); err != nil {
			return backingfence.Observation{}, err
		}
		seen, err := engine.InspectPostgresRollbackCandidate(ctx, target, accepted, prior.ConsumerNetworkID, stopped)
		if err != nil {
			return backingfence.Observation{}, err
		}
		if err := checkCandidateData(ctx); err != nil {
			return backingfence.Observation{}, err
		}
		return seen, nil
	}
	if _, err := verifyOriginal(ctx); err != nil {
		return zero, err
	}
	if err := checkPairScope(ctx); err != nil {
		return zero, err
	}
	if admit != nil {
		current, err := engine.Inspect(ctx, target)
		if err != nil {
			return zero, err
		}
		if current.Status == backingfence.Running {
			verifyBeforeWrite := func(ctx context.Context) error {
				if _, err := verifyOriginal(ctx); err != nil {
					return err
				}
				if _, err := inspectCandidate(ctx, false); err != nil {
					return err
				}
				return checkPairScope(ctx)
			}
			if _, err := engine.FencePostgresRollback(ctx, target, admit, verifyBeforeWrite); err != nil {
				return zero, err
			}
		} else if !grantReplay || current.Status != backingfence.Exited || !current.Fenced() || current.ExitCode != 0 {
			return zero, invalidPostgresRollbackInspection()
		}
	}
	candidate, err := inspectCandidate(ctx, true)
	if err != nil {
		return zero, err
	}
	original, err := verifyOriginal(ctx)
	if err != nil {
		return zero, err
	}
	if err := checkPairScope(ctx); err != nil {
		return zero, err
	}
	return PostgresRollbackFencedPair{Original: original, Candidate: candidate,
		OriginalData: backingchange.PostgresStorageIdentity{
			Device: input.Original.Data.Device,
			Inode:  input.Original.Data.Inode,
		},
		CandidateData: backingchange.PostgresStorageIdentity{
			Device: started.Prepared.DataDevice,
			Inode:  started.Prepared.DataInode,
		}}, nil
}

func servingPostgresRollbackTarget(input PostgresRollbackInspectionInput, spec dormantPostgresSpec,
	started StartedPostgresRestore,
) (backingchange.FenceTarget, error) {
	target, err := postgresRollbackCandidateFenceTarget(spec, started)
	if err != nil || input.Restore.Plan.Operation != backingchange.ChangeRuntime {
		return target, err
	}
	// Replication cutover enables restart after promotion. Compose describes
	// the dormant container, before the verified replacement restart grant.
	target.RestartPolicy = backingchange.RestartPolicy{Name: "unless-stopped"}
	return target, target.Validate()
}

func postgresRollbackCandidateFenceTarget(
	spec dormantPostgresSpec,
	started StartedPostgresRestore,
) (backingchange.FenceTarget, error) {
	var document struct {
		Services map[string]struct {
			Restart string `yaml:"restart"`
		} `yaml:"services"`
	}
	if yaml.Unmarshal(spec.artifact.GetCanonicalYaml(), &document) != nil {
		return backingchange.FenceTarget{}, invalidPostgresRollbackInspection()
	}
	service, found := document.Services[spec.service.GetComposeName()]
	if !found {
		return backingchange.FenceTarget{}, invalidPostgresRollbackInspection()
	}
	policy, count, qualified := strings.Cut(service.Restart, ":")
	var retries int
	if qualified {
		var err error
		retries, err = strconv.Atoi(count)
		if err != nil || policy != "on-failure" {
			return backingchange.FenceTarget{}, invalidPostgresRollbackInspection()
		}
	}
	target := backingchange.FenceTarget{Engine: backingchange.Postgres, ContainerID: started.Prepared.ContainerID,
		ImageID: started.Prepared.LocalImageID, StartedAt: started.StartedAt, ProjectID: spec.project,
		EnvironmentID: spec.artifact.OwnerId, ServiceID: spec.service.ServiceId, ComposeName: spec.service.ComposeName,
		AppliedPlanID: spec.planID, RenderGeneration: spec.render, DataVolumeID: spec.data.VolumeId, DataVolumeKey: spec.data.ComposeName,
		RestartPolicy: backingchange.RestartPolicy{Name: policy, MaximumRetryCount: retries}}
	return target, target.Validate()
}
