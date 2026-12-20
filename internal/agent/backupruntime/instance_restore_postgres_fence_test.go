package backupruntime

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/internal/infra/docker/pginstancebackup"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func TestPostgresInstanceFenceRequiresExactGrantAndFreshAbsenceCensus(t *testing.T) {
	fixture, at := postgresCandidateGrantFixture(t)
	plan := fixture.Plan
	root := environmentpath.DefaultVolumeRoot
	network := ids.New(ids.KindNetwork)
	volumeDir, err := environmentpath.Derive(
		root,
		environmentpath.Scope{ProjectKind: environmentpath.ProjectKindBacking,
			ProjectID: plan.BackingProject, EnvironmentID: plan.Environment},
	)
	if err != nil {
		t.Fatal(err)
	}
	absence := backingchange.DirectPredecessorAbsence{
		HostID:                    fixture.Attempt.Executor.HostID,
		ProjectID:                 plan.BackingProject,
		EnvironmentID:             plan.Environment,
		ServiceID:                 plan.Service,
		ConsumerNetworkID:         network,
		AuthorizedVolumeDirectory: volumeDir,
	}
	encoded, reference, err := executionplan.CaptureBackingInstanceAbsence(plan.PriorAbsence.ID, root, absence)
	if err != nil {
		t.Fatal(err)
	}
	plan.PriorAbsence = &reference
	dockerName, err := networkname.New(network)
	if err != nil {
		t.Fatal(err)
	}
	candidateVolumeName := "gp_vol_" + strings.ToLower(plan.CandidateVolume)
	composition := &agentpb.ComposeArtifact{ArtifactId: ids.New(ids.KindConfig), AuthorizedVolumeDir: volumeDir,
		Services: []*agentpb.ComposeService{{ComposeName: "database"}},
		Volumes: []*agentpb.ComposeVolume{
			{VolumeId: plan.CandidateVolume, ComposeName: "approved-candidate-data", DockerName: candidateVolumeName},
		},
		CanonicalYaml: []byte(
			fmt.Sprintf(
				"services: {database: {networks: {private: {aliases: [%s]}}}}\nnetworks: {private: {external: true, name: %s}}",
				backingendpoint.New(plan.Service),
				dockerName,
			),
		)}
	image := sha256.Sum256([]byte("approved postgres runtime image"))
	bound := executionplan.BoundBackingChange{Plan: plan, Runtime: &agentpb.BackingInstanceRuntime{Compose: composition,
		RenderGeneration: 7, LocalImageIdSha256: image[:]}}
	dormant := executionplan.DormantBackingCandidate{Input: plan.CandidateInput, ArtifactID: composition.ArtifactId,
		ContainerID: strings.Repeat("d", 64), LocalImageID: "sha256:" + hex.EncodeToString(image[:]),
		ConfigSHA256: sha256.Sum256([]byte("approved compose configuration")), DataVolumeID: plan.CandidateVolume,
		DataDockerName: candidateVolumeName, DataDevice: 5, DataInode: 9}
	generation, err := dormant.Generation()
	if err != nil {
		t.Fatal(err)
	}
	binding := postgresFenceBindingFixture(t, plan, fixture.Attempt)
	binding.Candidate.Observed, binding.Candidate.Proof, binding.Effect.After = generation, generation.Runtime, generation.Runtime
	ctx := context.Background()
	if _, err := preparePostgresInstanceFence(ctx, binding, bound, nil, root, PostgresInstanceFenceDependencies{}, at); err == nil {
		t.Fatal("missing prior proceeded without absence authority")
	}
	wrong := binding
	wrong.Effect.After = postgresCandidateInput("different candidate receipt")
	dependencies := PostgresInstanceFenceDependencies{AbsenceInput: encoded, DormantCandidate: &dormant,
		DormantRuntime: func(context.Context, *agentpb.BackingChangeAssignment, pginstancebackup.RestoreCandidateTransfer, string) (executionplan.DormantBackingCandidate, error) {
			return dormant, nil
		}}
	if _, err := preparePostgresInstanceFence(ctx, wrong, bound, nil, root, dependencies, at); err == nil {
		t.Fatal("fence used a different candidate receipt")
	}
	modified := absence
	modified.ConsumerNetworkID = ids.New(ids.KindNetwork)
	modifiedInput, _, err := executionplan.CaptureBackingInstanceAbsence(plan.PriorAbsence.ID, root, modified)
	if err != nil {
		t.Fatal(err)
	}
	wrongDependencies := dependencies
	wrongDependencies.AbsenceInput = modifiedInput
	if _, err := preparePostgresInstanceFence(ctx, binding, bound, nil, root, wrongDependencies, at); err == nil {
		t.Fatal("fence accepted altered reviewed absence scope")
	}
	wrongDormant := dormant
	wrongDormant.DataInode++
	wrongDependencies = dependencies
	wrongDependencies.DormantCandidate = &wrongDormant
	if _, err := preparePostgresInstanceFence(ctx, binding, bound, nil, root, wrongDependencies, at); err == nil {
		t.Fatal("fence exempted a dormant candidate that differs from the accepted receipt")
	}
	prepared, err := preparePostgresInstanceFence(ctx, binding, bound, nil, root, dependencies, at)
	if err != nil {
		t.Fatal(err)
	}
	calls := 0
	engine := postgresFenceTestEngine{
		census: func(_ context.Context, selected backingfence.AbsenceTarget, candidate backingfence.DormantCandidate) (backingfence.AbsenceReceipt, error) {
			calls++
			if selected.ServiceID != plan.Service || selected.ConsumerNetwork.ID != network ||
				candidate.ContainerID != dormant.ContainerID ||
				candidate.Volume.ID != plan.CandidateVolume ||
				candidate.Volume.Key != "approved-candidate-data" {
				t.Fatal("census selected a different Backing Service or dormant candidate")
			}
			return backingfence.AbsenceReceipt{ProjectID: plan.BackingProject, EnvironmentID: plan.Environment,
				ServiceID: plan.Service, ConsumerNetworkID: network, DormantCandidateID: candidate.ContainerID,
				ObservedVolumeIDs: []string{candidate.Volume.ID}}, nil
		},
	}
	for range 2 {
		observed, err := prepared.fence(ctx, engine, nil, nil)
		if err != nil || observed.Absence == nil || observed.Original != nil ||
			observed.Binding.Effect != binding.Effect {
			t.Fatalf("fresh absence was not bound to fence grant: %+v, %v", observed, err)
		}
	}
	if calls != 2 {
		t.Fatalf("expected a fresh census on replay, got %d calls", calls)
	}
}

func TestPostgresInstanceFenceRequiresDurableAdmissionAndExactCleanExit(t *testing.T) {
	fixture, at := postgresCandidateGrantFixture(t)
	binding := postgresFenceBindingFixture(t, fixture.Plan, fixture.Attempt)
	digest := sha256.Sum256([]byte("original container"))
	target := backingfence.Target{ContainerID: hex.EncodeToString(digest[:]), StartedAt: at.Add(-time.Hour)}
	cut := preparedPostgresInstanceFence{binding: binding, target: &target}
	exited := backingfence.Observation{ContainerID: target.ContainerID, StartedAt: target.StartedAt,
		FinishedAt: at, Status: backingfence.Exited, RestartDisabled: true}
	admission := errors.New("controller missed durable admission")
	ctx := context.Background()
	for _, test := range []struct {
		name        string
		observation backingfence.Observation
		admission   error
		replaced    bool
		expected    backingchange.PostgresStorageIdentity
		trusted     bool
		accepted    bool
	}{
		{name: "admission denied", observation: exited, admission: admission, trusted: true},
		{name: "clean retained exit", observation: exited, trusted: true, accepted: true},
		{name: "reviewed original inode replaced before admission", observation: exited,
			expected: backingchange.PostgresStorageIdentity{Device: 1, Inode: 499}},
		{name: "reviewed original inode retained", observation: exited, trusted: true, accepted: true,
			expected: backingchange.PostgresStorageIdentity{Device: 1, Inode: 500}},
		{name: "data directory replaced after admission", observation: exited, replaced: true, trusted: true},
		{name: "exact id absent", trusted: true, observation: backingfence.Observation{ContainerID: target.ContainerID, Status: backingfence.Absent}},
		{name: "unclean exit", trusted: true, observation: backingfence.Observation{ContainerID: target.ContainerID, StartedAt: target.StartedAt,
			FinishedAt: at, Status: backingfence.Exited, RestartDisabled: true, ExitCode: 137}},
	} {
		t.Run(test.name, func(t *testing.T) {
			calls := 0
			cut.expectedStorage = test.expected
			engine := postgresFenceTestEngine{fence: func(ctx context.Context, selected backingfence.Target,
				record backingfence.RecordMutation,
			) (backingfence.Observation, error) {
				if err := record(ctx, backingfence.RequestShutdown, selected); err != nil {
					return backingfence.Observation{}, err
				}
				return test.observation, nil
			}}
			observed, err := cut.fence(
				ctx,
				engine,
				func(_ context.Context, mutation PostgresInstanceFenceMutation) error {
					calls++
					if mutation.Binding.Attempt.ID != binding.Attempt.ID ||
						mutation.Binding.GrantRevision != binding.GrantRevision ||
						mutation.Binding.Effect != binding.Effect ||
						mutation.Binding.Candidate != binding.Candidate ||
						mutation.Action != backingfence.RequestShutdown ||
						mutation.Target != target {
						t.Fatal("recorder did not receive the admitted exact effect and original runtime")
					}
					if mutation.Storage != (backingchange.PostgresStorageIdentity{Device: 1, Inode: 500}) {
						t.Fatal("recorder did not receive the exact predecessor storage")
					}
					return test.admission
				},
				func(context.Context, backingchange.FenceTarget) (backingchange.PostgresStorageIdentity, error) {
					storage := backingchange.PostgresStorageIdentity{Device: 1, Inode: 500}
					if test.replaced && calls != 0 {
						storage.Inode++
					}
					return storage, nil
				},
			)
			if (calls == 1) != test.trusted || calls > 1 || (err == nil) != test.accepted ||
				(observed.Original != nil) != test.accepted ||
				test.admission != nil && !errors.Is(err, test.admission) {
				t.Fatalf("unexpected result %+v, err %v, recorder calls %d", observed, err, calls)
			}
		})
	}
}

func postgresFenceBindingFixture(
	t *testing.T,
	plan backingchange.Plan,
	attempt workexecution.Attempt,
) PostgresInstanceFenceBinding {
	t.Helper()
	reference, err := plan.Reference()
	if err != nil {
		t.Fatal(err)
	}
	attempt.Input = reference
	cut, err := plan.NewCutover(reference)
	if err != nil {
		t.Fatal(err)
	}
	cut, err = cut.Begin(plan)
	if err != nil {
		t.Fatal(err)
	}
	candidate := backingchange.Receipt{Effect: *cut.Pending, Proof: postgresCandidateInput("candidate receipt"),
		Observed: backingchange.RuntimeGeneration{
			Runtime:  postgresCandidateInput("observed candidate"),
			VolumeID: plan.CandidateVolume,
		}}
	cut, err = cut.Acknowledge(plan, candidate)
	if err != nil {
		t.Fatal(err)
	}
	cut, err = cut.Begin(plan)
	if err != nil {
		t.Fatal(err)
	}
	return PostgresInstanceFenceBinding{Attempt: attempt, Effect: *cut.Pending, GrantRevision: 18, Candidate: candidate}
}

type postgresFenceTestEngine struct {
	census func(context.Context, backingfence.AbsenceTarget, backingfence.DormantCandidate) (backingfence.AbsenceReceipt, error)
	fence  func(context.Context, backingfence.Target, backingfence.RecordMutation) (backingfence.Observation, error)
}

func (engine postgresFenceTestEngine) Fence(
	ctx context.Context,
	selected backingfence.Target,
	record backingfence.RecordMutation,
) (
	backingfence.Observation, error,
) {
	return engine.fence(ctx, selected, record)
}

func (engine postgresFenceTestEngine) ProveDirectAbsence(ctx context.Context, selected backingfence.AbsenceTarget,
	candidate backingfence.DormantCandidate,
) (backingfence.AbsenceReceipt, error) {
	return engine.census(ctx, selected, candidate)
}
