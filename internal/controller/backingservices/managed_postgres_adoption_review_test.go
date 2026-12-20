package backingservices

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/netip"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/backingprovision"
	"github.com/AlanD20/groundplane/internal/common/backingruntimefact"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingpostgresruntime"
	backingrecords "github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupplanning"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/services"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestManagedPostgresAdoptionSourcePreservesExactDirectAndConsumerAuthority(t *testing.T) {
	fixture := newInstanceRestoreReviewFixture(t, "postgres")
	owner, profile := fixture.selection.Owner, fixture.profile
	owner.Environment.NetworkPool = "172.30.0.0/23"
	profile.Service.Command = []string{"postgres", "-c", "max_connections=77"}
	volume := profile.Service.Mounts[0].Volume
	owner.Volumes = []environmentprojection.EnvironmentVolumeIdentity{
		{ID: volume, Key: managedBackingVolumeKey(volume)},
	}
	owner.RenderGeneration = profile.RenderGeneration
	record, live := managedPostgresAdoptionRuntimeFixture(t, owner, profile)
	serving := keyvalue.Versioned[backingpostgresruntime.Record]{
		Record:       record,
		ReadRevision: owner.ReadRevision,
		Revision:     live.ServingRevision,
	}
	desired := keyvalue.Versioned[environmentprojection.EnvironmentComposeProjection]{
		ReadRevision: owner.ReadRevision,
		Revision:     5,
		Record: environmentprojection.EnvironmentComposeProjection{
			EnvironmentID:    owner.EnvironmentID,
			RenderGeneration: owner.RenderGeneration,
			DesiredServices: []services.EnvironmentServiceProjection{
				{EnvironmentID: owner.EnvironmentID, BackingNetworkID: owner.BackingNetworkID,
					Desired: profile.Service},
			},
			DesiredZones: []environmentprojection.EnvironmentZoneProjection{{EnvironmentID: owner.EnvironmentID,
				Desired: profile.Zone}},
			Volumes: owner.Volumes,
		},
	}
	consumers := backupplanning.InstanceRestoreConsumerSelection{
		ReadRevision: owner.ReadRevision,
		Consumers:    fixture.selection.Consumers,
		Conditions:   []keyvalue.Condition{{Key: "/test/adoption-consumer-binding", ModRevision: 7}},
	}
	consumers.Consumers[0].TenantID = ids.New(ids.KindTenant)
	consumers.Consumers[0].ProjectID = ids.New(ids.KindProject)
	consumers.Consumers[0].EnvironmentID = ids.New(ids.KindEnvironment)
	reviewID := ids.New(ids.KindPlan)
	read := func() (ManagedPostgresAdoptionSource, error) {
		return captureManagedPostgresAdoptionSource(
			t.Context(),
			owner,
			desired,
			serving,
			consumers,
			reviewID,
			environmentpath.DefaultVolumeRoot,
			func(_ context.Context, requested DirectBackingRestoreObserveRequest) (DirectBackingRestoreObservation, error) {
				if requested.ReadRevision != owner.ReadRevision || requested.ServingRevision != live.ServingRevision ||
					requested.ConsumerNetworkID != owner.BackingNetworkID || requested.ContainerID != record.Provisioning.Observation.ContainerID ||
					requested.RetainedVolume.ID != volume {
					t.Fatal("review queried a different runtime generation")
				}
				return live, nil
			},
		)
	}
	source, err := read()
	if err != nil {
		t.Fatal(err)
	}
	var prior backingchange.DirectPredecessor
	if err := json.Unmarshal(source.PriorRuntimeBytes, &prior); err != nil {
		t.Fatal(err)
	}
	if source.Reference.Validate() != nil || source.Reference.ID != reviewID ||
		prior.Target.ContainerID != live.ContainerID ||
		prior.Target.StartedAt != live.StartedAt ||
		prior.Target.DataVolumeID != volume ||
		prior.Target.DataVolumeKey != owner.Volumes[0].Key ||
		source.Applied.GetArtifactId() != live.ArtifactID ||
		source.StableAlias != backingendpoint.New(owner.ServiceID) ||
		source.ConsumerZone.ID != owner.BackingNetworkID {
		t.Fatal("review lost the exact Direct predecessor or stable connection material")
	}
	for _, guard := range []keyvalue.Condition{
		{Key: backingrecords.ManagedPostgresInstallationKey(owner.ProjectID)},
		{Key: blueprints.EnvironmentBlueprintHeadKey(owner.EnvironmentID), ModRevision: desired.Revision},
		{Key: backingpostgresruntime.Key(owner.EnvironmentID, owner.ServiceID), ModRevision: serving.Revision},
		live.Conditions[0], consumers.Conditions[0],
	} {
		if !slices.Contains(source.Conditions, guard) {
			t.Errorf("missing exact source condition %+v", guard)
		}
	}
	t.Run("physical preflight is sealed with its guards", func(t *testing.T) {
		at := live.StartedAt.Add(time.Second)
		guard := keyvalue.Condition{Key: "/test/adoption-native-runtime", ModRevision: 8}
		proof := executionplan.ManagedPostgresAdoptionPreflight{PriorReference: source.PriorRuntime,
			Actor: workexecution.Identity{
				Executor:   workexecution.Agent,
				HostID:     prior.HostID,
				AgentID:    ids.New(ids.KindAgent),
				Generation: 1,
			},
			ContainerID: prior.Target.ContainerID, ImageID: prior.Target.ImageID, StartedAt: prior.Target.StartedAt,
			Storage: backingchange.PostgresStorageIdentity{
				Device: 1,
				Inode:  2,
			}, VolumeID: volume, VolumeKey: prior.Target.DataVolumeKey,
			StableAlias: source.StableAlias, ConsumerNetworkID: source.ConsumerZone.ID,
			ConsumerDockerID: strings.Repeat("b", 64), ConsumerEndpointID: strings.Repeat("c", 64),
			ConsumerSubnet: netip.MustParsePrefix(
				source.ConsumerZone.Subnet,
			), ConsumerIP: netip.MustParseAddr("172.30.0.9"),
			Primary: postgres16protocol.RecoveryCatalogPrimary{
				ServerVersion:       "16.13",
				SystemID:            "7516445958384335921",
				PostmasterStartedAt: live.StartedAt,
			},
			ObservedAt: at}
		bind := func(proof executionplan.ManagedPostgresAdoptionPreflight) (ManagedPostgresAdoptionSource, error) {
			return sealManagedPostgresAdoptionObservation(
				source,
				ManagedPostgresAdoptionObservation{Proof: proof, Conditions: []keyvalue.Condition{guard}},
				environmentpath.DefaultVolumeRoot,
				at,
				at.Add(time.Second),
			)
		}
		verified, err := bind(proof)
		if err != nil || verified.Preflight != proof || !slices.Contains(verified.Conditions, guard) ||
			verified.Reference == source.Reference {
			t.Fatalf("exact live preflight was not bound to the review: %v", err)
		}
		t.Run("successor topology keeps retained data and consumer address", func(t *testing.T) {
			verifyManagedPostgresAdoptionPreparation(t, verified)
		})
		conditions := slices.Clone(source.Conditions)
		for range 17 {
			conditions = append(
				conditions,
				keyvalue.Condition{Key: "/test/adoption/" + ids.New(ids.KindPlan), ModRevision: 8},
			)
		}
		full, err := sealManagedPostgresAdoptionObservation(
			source,
			ManagedPostgresAdoptionObservation{
				Proof:      proof,
				Conditions: conditions,
			},
			environmentpath.DefaultVolumeRoot,
			at,
			at.Add(time.Second),
		)
		if err != nil || len(full.Conditions) != len(conditions) {
			t.Fatalf("preflight could not merge the full exact observation: %v", err)
		}
		conditions[0].ModRevision++
		if _, err := sealManagedPostgresAdoptionObservation(source,
			ManagedPostgresAdoptionObservation{Proof: proof, Conditions: conditions}, environmentpath.DefaultVolumeRoot, at, at.Add(time.Second)); err == nil {
			t.Fatal("preflight accepted conflicting revisions for the same resource")
		}
		for _, change := range []func(*executionplan.ManagedPostgresAdoptionPreflight){
			func(other *executionplan.ManagedPostgresAdoptionPreflight) { other.ObservedAt = at.Add(-time.Hour) },
			func(other *executionplan.ManagedPostgresAdoptionPreflight) { other.VolumeKey += "-foreign" },
			func(other *executionplan.ManagedPostgresAdoptionPreflight) {
				other.ImageID = "sha256:" + strings.Repeat("a", 64)
			},
			func(other *executionplan.ManagedPostgresAdoptionPreflight) {
				other.StartedAt = other.StartedAt.Add(time.Second)
			},
			func(other *executionplan.ManagedPostgresAdoptionPreflight) {
				other.ConsumerNetworkID = ids.New(ids.KindNetwork)
			},
			func(other *executionplan.ManagedPostgresAdoptionPreflight) { other.StableAlias = "other" },
		} {
			changed := proof
			change(&changed)
			if _, err := bind(changed); err == nil {
				t.Fatal("foreign or stale preflight was sealed")
			}
		}
	})
	consumers.Consumers[0].CredentialRevision++
	changed, err := read()
	if err != nil || changed.Reference == source.Reference || changed.ConsumerReference == source.ConsumerReference {
		t.Fatalf("changed credential generation did not change source approval: %v", err)
	}
	consumers.ReadRevision--
	if _, err := read(); err == nil {
		t.Fatal("review accepted consumers from a different snapshot")
	}
	consumers.ReadRevision++
	live.ContainerID, live.LocalImageID, live.StartedAt, live.RestartPolicy = "", "", time.Time{}, backingchange.RestartPolicy{}
	live.Absence = &DirectBackingRestoreAbsenceObservation{ConsumerNetworkID: owner.BackingNetworkID,
		ConsumerDockerID: strings.Repeat("f", 64), PriorContainerID: record.Provisioning.Observation.ContainerID,
		RetainedVolume: backingchange.RetainedPredecessorVolume{ID: volume, Key: owner.Volumes[0].Key}}
	if _, err := read(); err == nil {
		t.Fatal("review allowed adoption of a missing primary")
	}
}

func managedPostgresAdoptionRuntimeFixture(
	t *testing.T,
	owner backingrecords.BackupOwner,
	profile InstanceRestoreDirectProfile,
) (backingpostgresruntime.Record, DirectBackingRestoreObservation) {
	t.Helper()
	request := InstanceRestoreRuntimeRequest{Owner: owner, ReviewID: ids.New(ids.KindPlan),
		CandidateVolumeID: owner.Volumes[0].ID, CandidateArtifactID: ids.New(ids.KindConfig)}
	profile.Service.Mounts = slices.Clone(profile.Service.Mounts)
	profile.Service.Mounts[0].Volume = ids.New(ids.KindVolume)
	profile.Files = testInstanceRestoreReviewFiles(request)
	runtime, err := RenderDirectInstanceRestoreCompose(request, profile)
	if err != nil {
		t.Fatal(err)
	}
	applied := runtime.GetCompose()
	encoded, err := (proto.MarshalOptions{Deterministic: true}).Marshal(applied)
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(encoded)
	at := time.Now().UTC().Truncate(time.Second)
	started := at.Add(-time.Second)
	host := ids.New(ids.KindHost)
	attempt := workexecution.Attempt{
		ID:         ids.New(ids.KindAttempt),
		TaskID:     ids.New(ids.KindTask),
		WorkItemID: ids.New(ids.KindWorkItem),
		Executor: workexecution.Identity{
			Executor:   workexecution.Agent,
			HostID:     host,
			AgentID:    ids.New(ids.KindAgent),
			Generation: 1,
		},
		Direction:  workexecution.Forward,
		Number:     1,
		Input:      workexecution.Input{ID: request.ReviewID, SHA256: strings.Repeat("a", 64)},
		AssignedAt: started,
		StartedAt:  &started,
		Deadline:   at.Add(time.Minute),
	}
	stage, err := backingprovision.StageID(attempt.WorkItemID, backingprovision.VerifyRuntime)
	if err != nil {
		t.Fatal(err)
	}
	checkpoint := workexecution.Checkpoint{
		AttemptID:  attempt.ID,
		Sequence:   2,
		StageID:    stage,
		Evidence:   attempt.Input,
		RecordedAt: at,
	}
	workload := applied.GetServices()[0]
	seen := backingruntimefact.Observation{
		ProjectName:    applied.GetProjectName(),
		ObservedAt:     at,
		ContainerID:    strings.Repeat("b", 64),
		ServiceID:      owner.ServiceID,
		ImageReference: workload.GetImageReference(),
		LocalImageID:   profile.LocalImageID,
		State:          agentpb.ObservedContainerState_OBSERVED_CONTAINER_STATE_RUNNING,
		Health:         agentpb.ObservedContainerHealth_OBSERVED_CONTAINER_HEALTH_HEALTHY,
		Labels:         workload.GetExpectedLabels(),
	}
	evidence, err := backingprovision.CompletionEvidence(attempt, checkpoint, seen)
	if err != nil {
		t.Fatal(err)
	}
	attempt.FinishedAt, attempt.Outcome, attempt.Result = &at, workexecution.Succeeded, &evidence
	catalog := strings.Repeat("c", 64)
	record := backingpostgresruntime.Record{
		EnvironmentID: owner.EnvironmentID,
		ServiceID:     owner.ServiceID,
		Artifact:      encoded,
		LocalImageID:  profile.LocalImageID,
		ToolsImage:    profile.PostgresToolsImage,
		CatalogSHA256: catalog,
		Provisioning: &environmentprojection.BackingRuntimeReceipt{
			ServiceID:            owner.ServiceID,
			ArtifactSHA256:       hex.EncodeToString(digest[:]),
			LocalImageID:         profile.LocalImageID,
			ManagedReleaseSHA256: catalog,
			Adapter:              "postgres",
			Attempt:              attempt,
			Checkpoint:           checkpoint,
			Observation:          seen,
			RenderGeneration:     profile.RenderGeneration,
			AcknowledgedAt:       at,
		},
	}
	live := DirectBackingRestoreObservation{
		HostID:          host,
		ArtifactID:      applied.GetArtifactId(),
		ServingRevision: 4,
		ContainerID:     seen.ContainerID,
		StartedAt: at.Add(
			time.Minute,
		),
		LocalImageID:  profile.LocalImageID,
		RestartPolicy: backingchange.RestartPolicy{Name: "unless-stopped"},
		Conditions:    []keyvalue.Condition{{Key: "/test/adoption-agent", ModRevision: 8}},
	}
	return record, live
}
