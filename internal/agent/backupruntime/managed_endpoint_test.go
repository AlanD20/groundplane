package backupruntime

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingproxy"
)

func TestManagedEndpointSwitchRequiresExactFreshAdmissionAndOnlyInspectsReplay(t *testing.T) {
	for _, trial := range []struct {
		name                string
		replay              bool
		deny                bool
		changeReviewed      bool
		changeCandidate     bool
		changeAdmission     bool
		unconvergedReadback bool
		changeDigest        bool
		unhealthyActivation bool
		dispatches          int
		inspections         int
		rechecks            int
	}{
		{name: "fresh admission and activation recheck", dispatches: 1, rechecks: 1},
		{name: "committed admission replay", replay: true, inspections: 1},
		{name: "denied admission", deny: true},
		{name: "mutated reviewed proxy image", changeReviewed: true},
		{name: "candidate storage substitution", changeCandidate: true},
		{name: "mutated admission", changeAdmission: true},
		{name: "replay observes mixed restart generation", replay: true, unconvergedReadback: true, inspections: 1},
		{name: "foreign manifest digest", changeDigest: true, dispatches: 1, rechecks: 1},
		{name: "primary or predecessor fence changes after admission", unhealthyActivation: true, rechecks: 1},
	} {
		t.Run(trial.name, func(t *testing.T) {
			input, admission, observed := managedEndpointSwitchFixture(t)
			admission.Replay = trial.replay
			if trial.changeReviewed {
				input.Reviewed.Proxy.ImageID = "sha256:" + strings.Repeat("3", 64)
			}
			if trial.changeCandidate {
				input.Candidate.Prepared.DataInode++
			}
			if trial.changeAdmission {
				admission.Effect.After = admission.Effect.Plan
			}
			if trial.unconvergedReadback {
				observed.Observation.RestartGeneration--
			}
			if trial.changeDigest {
				observed.ConfigSHA256 = strings.Repeat("a", 64)
			}
			committed := false
			rechecks := 0
			engine := &managedEndpointTestEngine{
				observation: observed,
				attested: func(actual backingproxy.Selection, transition backingendpoint.ManagedTransition) {
					if !committed || actual.Proxy.ContainerID != input.Reviewed.Proxy.ContainerID ||
						actual.Destination.ContainerID != input.Candidate.Prepared.ContainerID ||
						actual.DestinationEndpointID != input.Candidate.EndpointID || transition != input.Reviewed.Transition {
						t.Fatalf("Docker did not use the exact committed selection: %+v", actual)
					}
				},
			}
			admissions := 0
			report, err := switchManagedBackingEndpoint(
				t.Context(),
				engine,
				input,
				func(ctx context.Context, attempt workexecution.Attempt,
					revision int64,
				) (backingchange.ManagedEndpointAdmission, error) {
					admissions++
					if !workexecution.SameAssignment(input.Attempt, attempt) || revision != input.GrantRevision ||
						ctx.Err() != nil {
						t.Fatalf("unexpected native dispatch request %v at %d", attempt, revision)
					}
					if trial.deny {
						return backingchange.ManagedEndpointAdmission{}, errors.New("transaction denied")
					}
					committed = true
					return admission, nil
				},
				func(ctx context.Context) error {
					rechecks++
					deadline, bounded := ctx.Deadline()
					if !committed || engine.writes != 0 || !bounded || !deadline.Equal(input.Attempt.Deadline) {
						t.Fatal(
							"activation recheck must execute after admission and before mutation under the forward deadline",
						)
					}
					if trial.unhealthyActivation {
						return errors.New("the captured database pair changed")
					}
					return nil
				},
			)
			if engine.writes != trial.dispatches || engine.reads != trial.inspections || rechecks != trial.rechecks {
				t.Fatalf(
					"unexpected Docker operations: writes=%d reads=%d activation rechecks=%d",
					engine.writes,
					engine.reads,
					rechecks,
				)
			}
			if (trial.changeReviewed || trial.changeCandidate) && admissions != 0 {
				t.Fatal("foreign input reached native dispatch")
			}
			wantError := trial.deny || trial.changeReviewed || trial.changeCandidate || trial.changeAdmission ||
				trial.unconvergedReadback || trial.changeDigest || trial.unhealthyActivation
			if (err != nil) != wantError {
				t.Fatalf("unexpected exact switch result %+v, %v", report, err)
			}
			if !wantError &&
				(report.DispatchRevision != admission.Revision || report.ConfigSHA256 != observed.ConfigSHA256 ||
					report.Proxy != admission.Authority.Proxy || report.Authority != input.AuthorityInput ||
					report.Candidate != input.Progress.Pending.Target || report.ObservedAt.Before(admission.AdmittedAt)) {
				t.Fatalf("outgoing report dropped native authority %+v", report)
			}
		})
	}
}

func TestManagedEndpointReplicationSwitchRechecksServingRuntimeAfterConvergence(t *testing.T) {
	for _, trial := range []struct {
		name             string
		replay, mismatch bool
		checks           int
	}{
		{name: "first switch", checks: 2},
		{name: "lost acknowledgment", replay: true, checks: 1},
		{name: "runtime changed before replay", replay: true, mismatch: true, checks: 1},
	} {
		t.Run(trial.name, func(t *testing.T) {
			input, admission, observed := managedEndpointSwitchFixtureFor(t, backingchange.ChangeRuntime)
			admission.Replay = trial.replay
			engine := &managedEndpointTestEngine{
				observation: observed,
				attested:    func(backingproxy.Selection, backingendpoint.ManagedTransition) {},
			}
			checks := 0
			result, err := switchManagedBackingEndpoint(t.Context(), engine, input,
				func(context.Context, workexecution.Attempt, int64) (backingchange.ManagedEndpointAdmission, error) {
					return admission, nil
				}, func(context.Context) error {
					checks++
					if trial.mismatch {
						return errors.New("the serving runtime no longer matches the activated target")
					}
					return nil
				})
			if (err != nil) != trial.mismatch || checks != trial.checks ||
				trial.replay && (engine.reads != 1 || engine.writes != 0) ||
				!trial.replay && (engine.reads != 0 || engine.writes != 1) ||
				!trial.mismatch && result.Candidate != input.Progress.Pending.Target {
				t.Fatalf(
					"verification=%d writes=%d reads=%d report=%+v error=%v",
					checks,
					engine.writes,
					engine.reads,
					result,
					err,
				)
			}
		})
	}
}

type managedEndpointTestEngine struct {
	observation   backingproxy.Receipt
	attested      func(backingproxy.Selection, backingendpoint.ManagedTransition)
	writes, reads int
}

func (engine *managedEndpointTestEngine) Switch(
	ctx context.Context,
	selected backingproxy.Selection,
	transition backingendpoint.ManagedTransition,
	admit backingproxy.RecordMutation,
) (backingproxy.Receipt, error) {
	if err := admit(ctx, selected, transition); err != nil {
		return backingproxy.Receipt{}, err
	}
	engine.attested(selected, transition)
	engine.writes++
	return engine.observation, nil
}

func (engine *managedEndpointTestEngine) ReconcileSwitch(
	_ context.Context,
	selected backingproxy.Selection,
	transition backingendpoint.ManagedTransition,
) (backingproxy.Receipt, error) {
	engine.attested(selected, transition)
	engine.reads++
	return engine.observation, nil
}

func managedEndpointSwitchFixture(
	t *testing.T,
) (ManagedEndpointSwitchInput, backingchange.ManagedEndpointAdmission, backingproxy.Receipt) {
	t.Helper()
	return managedEndpointSwitchFixtureFor(t, backingchange.RestoreInstance)
}

func managedEndpointSwitchFixtureFor(
	t *testing.T,
	operation backingchange.Operation,
) (ManagedEndpointSwitchInput, backingchange.ManagedEndpointAdmission, backingproxy.Receipt) {
	t.Helper()
	now := time.Now().UTC()
	inputReference := func(seed string) workexecution.Input {
		return workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat(seed, 64)}
	}
	prior, archive := inputReference("1"), inputReference("2")
	plan := backingchange.Plan{
		ID: ids.New(
			ids.KindPlan,
		), BackingProject: ids.New(ids.KindProject), Environment: ids.New(ids.KindEnvironment), Service: ids.New(ids.KindService),
		Operation: backingchange.RestoreInstance, Mode: backingchange.Managed, RecoveryPoint: ids.New(ids.KindRecoveryPoint),
		RestoreArtifact: &archive, PriorRuntime: &prior, PriorVolume: ids.New(ids.KindVolume), CandidateInput: inputReference("3"),
		CandidateVolume: ids.New(ids.KindVolume), Consumers: inputReference("4"), EndpointEpoch: 5,
	}
	if operation == backingchange.ChangeRuntime {
		plan.Operation, plan.RecoveryPoint, plan.RestoreArtifact = operation, "", nil
	}
	planRef, err := plan.Reference()
	if err != nil {
		t.Fatal(err)
	}
	startedAt := now.Add(-time.Minute)
	attempt := workexecution.Attempt{
		ID:         ids.New(ids.KindAttempt),
		WorkItemID: ids.New(ids.KindWorkItem),
		TaskID:     ids.New(ids.KindTask),
		Number:     1,
		Executor: workexecution.Identity{
			Executor:   workexecution.Agent,
			HostID:     ids.New(ids.KindHost),
			AgentID:    ids.New(ids.KindAgent),
			Generation: 1,
		},
		Input:      planRef,
		Direction:  workexecution.Forward,
		StartedAt:  &startedAt,
		AssignedAt: startedAt,
		Deadline:   now.Add(time.Minute),
	}
	reviewed := backingchange.ManagedEndpointAuthority{Plan: planRef, HostID: attempt.Executor.HostID,
		OriginalVolumeKey: "retained-data",
		Original: backingchange.RuntimeGeneration{
			Runtime:  prior,
			VolumeID: plan.PriorVolume,
		}, CandidateInput: plan.CandidateInput,
		CandidateVolumeID: plan.CandidateVolume, CandidateServiceID: ids.New(ids.KindService), CandidateComposeName: "candidate", CandidateRenderGeneration: 3,
		Proxy: backingchange.ManagedEndpointProxy{
			ContainerID: strings.Repeat("a", 64),
			ImageID:     "sha256:" + strings.Repeat("b", 64),
			StartedAt: now.Add(
				-time.Hour,
			),
			ServiceID:        ids.New(ids.KindService),
			ComposeName:      "proxy",
			AppliedPlanID:    ids.New(ids.KindPlan),
			RenderGeneration: 2,
		},
		ConsumerNetwork: backingchange.ManagedEndpointNetwork{
			ID:       ids.New(ids.KindNetwork),
			DockerID: strings.Repeat("c", 64),
		},
		UpstreamNetwork: backingchange.ManagedEndpointNetwork{
			ID:       ids.New(ids.KindNetwork),
			DockerID: strings.Repeat("d", 64),
		},
		ConsumerEndpointID: strings.Repeat("e", 64), ConsumerIP: netip.MustParseAddr("10.92.1.2"),
		Transition: backingendpoint.ManagedTransition{ServiceID: plan.Service, Port: 5432,
			Before: backingendpoint.ManagedRoute{
				ReleaseID:  ids.New(ids.KindDeployment),
				Generation: 5,
				Upstream:   netip.MustParseAddr("10.92.2.3"),
			},
			After: backingendpoint.ManagedRoute{
				ReleaseID:  ids.New(ids.KindDeployment),
				Generation: 6,
				Upstream:   netip.MustParseAddr("10.92.2.4"),
			}},
	}
	authority, err := reviewed.Reference(plan)
	if err != nil {
		t.Fatal(err)
	}
	network, err := networkname.New(reviewed.UpstreamNetwork.ID)
	if err != nil {
		t.Fatal(err)
	}
	candidate := executionplan.StartedBackingPostgresCandidate{
		StartedAt:  now.Add(-time.Second),
		Address:    reviewed.Transition.After.Upstream.String(),
		Network:    network,
		NetworkID:  reviewed.UpstreamNetwork.DockerID,
		EndpointID: strings.Repeat("f", 64),
		Prepared: executionplan.DormantBackingCandidate{Input: plan.CandidateInput, ArtifactID: ids.New(ids.KindConfig),
			ContainerID: strings.Repeat(
				"9",
				64,
			), LocalImageID: "sha256:" + strings.Repeat("8", 64), ConfigSHA256: sha256.Sum256([]byte("candidate")),
			DataVolumeID: plan.CandidateVolume, DataDockerName: "gp_vol_" + strings.ToLower(plan.CandidateVolume), DataDevice: 1, DataInode: 2},
	}
	generation, err := candidate.Prepared.Generation()
	if err != nil {
		t.Fatal(err)
	}
	progress, err := plan.NewCutover(planRef)
	if err != nil {
		t.Fatal(err)
	}
	for range 4 {
		progress, err = progress.Begin(plan)
		if err != nil {
			t.Fatal(err)
		}
		receipt := backingchange.Receipt{
			Effect:   *progress.Pending,
			Observed: progress.Pending.Target,
			Proof:    inputReference("6"),
		}
		if receipt.Effect.Step == backingchange.VerifyCandidate {
			receipt.Observed, receipt.Proof = generation, generation.Runtime
			if operation == backingchange.ChangeRuntime {
				receipt.Observed.Runtime, receipt.Proof = inputReference("a"), inputReference("b")
			}
		}
		if operation == backingchange.ChangeRuntime {
			switch receipt.Effect.Step {
			case backingchange.FenceOriginal:
				receipt.FinalCommit = inputReference("c")
			case backingchange.EnableCandidate:
				receipt.Observed = generation
			}
		}
		progress, err = progress.Acknowledge(plan, receipt)
		if err != nil {
			t.Fatal(err)
		}
	}
	progress, err = progress.Begin(plan)
	if err != nil {
		t.Fatal(err)
	}
	sealed, err := reviewed.Transition.Seal()
	if err != nil {
		t.Fatal(err)
	}
	digest := sealed.AfterDigest()
	return ManagedEndpointSwitchInput{Attempt: attempt, Plan: plan, Progress: progress, GrantRevision: 20,
			Reviewed: reviewed, AuthorityInput: authority, Candidate: candidate},
		backingchange.ManagedEndpointAdmission{
			Authority:      reviewed,
			AuthorityInput: authority,
			Effect:         *progress.Pending,
			GrantRevision:  20,
			Revision:       21,
			AdmittedAt:     now,
		},
		backingproxy.Receipt{ContainerID: reviewed.Proxy.ContainerID, StartedAt: reviewed.Proxy.StartedAt,
			Observation: backingendpoint.ManagedObservation{
				ActiveGeneration:  6,
				RestartGeneration: 6,
				SavedGeneration:   6,
			},
			ConfigSHA256: hex.EncodeToString(digest[:])}
}
