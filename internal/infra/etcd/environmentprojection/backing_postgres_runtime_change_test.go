package environmentprojection

import (
	"net/netip"
	"strings"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
)

func TestPostgresRuntimeChangeLineageBindsNativeServingCheckpointAndRestart(t *testing.T) {
	proof, terminal, checkpoint := verifiedPostgresRuntimeChangeLineage(t, change.Direct)
	if err := validatePostgresRuntimeChangeLineage(proof, terminal, checkpoint); err != nil {
		t.Fatal(err)
	}
	for _, trial := range []struct {
		name   string
		mutate func(*BackingPostgresRuntimeChangeReceipt, *workexecution.Attempt, *workexecution.Checkpoint)
	}{
		{"substitute credential proof", func(value *BackingPostgresRuntimeChangeReceipt, _ *workexecution.Attempt, _ *workexecution.Checkpoint) {
			value.AccessProofRevision++
		}},
		{"substitute native serving grant", func(value *BackingPostgresRuntimeChangeReceipt, _ *workexecution.Attempt, _ *workexecution.Checkpoint) {
			value.VerifyServingGrantRevision--
		}},
		{"unrelated checkpoint result", func(_ *BackingPostgresRuntimeChangeReceipt, _ *workexecution.Attempt, checkpoint *workexecution.Checkpoint) {
			checkpoint.Evidence.SHA256 = strings.Repeat("3", 64)
		}},
		{"unrelated attempt", func(_ *BackingPostgresRuntimeChangeReceipt, attempt *workexecution.Attempt, _ *workexecution.Checkpoint) {
			attempt.ID = ids.New(ids.KindAttempt)
		}},
		{"changed source fence", func(value *BackingPostgresRuntimeChangeReceipt, _ *workexecution.Attempt, _ *workexecution.Checkpoint) {
			value.RestartGrant.OriginalGrant.Basis.Fence.Intent.Original.ConfigHash = strings.Repeat("9", 64)
		}},
		{"different started process", func(value *BackingPostgresRuntimeChangeReceipt, _ *workexecution.Attempt, _ *workexecution.Checkpoint) {
			value.Restarted.Serving.Candidate.StartedAt = value.Restarted.Serving.Candidate.StartedAt.Add(time.Millisecond)
		}},
		{"different restart policy", func(value *BackingPostgresRuntimeChangeReceipt, _ *workexecution.Attempt, _ *workexecution.Checkpoint) {
			value.Restarted.Policy.Name = "always"
		}},
	} {
		t.Run(trial.name, func(t *testing.T) {
			changed, changedAttempt, changedCheckpoint := cloneBackingPostgresRuntimeChange(proof), terminal, checkpoint
			trial.mutate(&changed, &changedAttempt, &changedCheckpoint)
			if err := validatePostgresRuntimeChangeLineage(changed, changedAttempt, changedCheckpoint); err == nil {
				t.Fatal("foreign runtime or checkpoint evidence was accepted")
			}
		})
	}
}

func TestManagedPostgresRuntimeChangeLineageRetainsPhysicalPredecessor(t *testing.T) {
	proof, terminal, checkpoint := verifiedPostgresRuntimeChangeLineage(t, change.Managed)
	if proof.RestartGrant.OriginalGrant.Basis.Fence.Intent.Original.Target.ServiceID == proof.Plan.Service {
		t.Fatal("fixture must use the previous physical Managed primary rather than the stable facade")
	}
	if err := validatePostgresRuntimeChangeLineage(proof, terminal, checkpoint); err != nil {
		t.Fatal(err)
	}
}

func TestPostgresRuntimeChangeLineageBindsLateGrantToRecoveredAuthority(t *testing.T) {
	for _, mode := range []change.ConnectionMode{change.Direct, change.Managed} {
		t.Run(string(mode), func(t *testing.T) {
			for _, recoveredRetirement := range []bool{false, true} {
				proof, terminal, checkpoint := verifiedPostgresRuntimeChangeLineage(t, mode)
				actor := terminal.Executor
				actor.AgentID = ids.New(ids.KindAgent)
				actor.Generation++
				restart := &proof.RestartGrant
				late := terminal.Deadline.Add(time.Second)
				if recoveredRetirement {
					original := &restart.OriginalGrant
					original.AdmittedAt = late
					original.ExpiresAt = late.Add(executionplan.PostgresReplicationOriginalRetirementWindow)
					proof.OriginalRetirementRecovery = &BackingPostgresRuntimeChangeRecoveryGrant{
						Actor: actor, ExecutorRevision: original.Revision - 1, ScopeSHA256: strings.Repeat("3", 64),
					}
					retired := &restart.OriginalRetired
					retired.FinishedAt = late.Add(time.Second)
					retired.ObservedAt = original.ExpiresAt
					var err error
					restart.OriginalRetiredProof, err = retired.Reference(*original)
					if err != nil {
						t.Fatal(err)
					}
					late = original.ExpiresAt.Add(time.Second)
				}
				restart.AdmittedAt = late
				restart.ExpiresAt = late.Add(executionplan.PostgresReplicationReplacementRestartWindow)
				proof.ReplacementRestartRecovery = &BackingPostgresRuntimeChangeRecoveryGrant{
					Actor: actor, ExecutorRevision: restart.Revision - 2, ScopeSHA256: strings.Repeat("4", 64),
				}
				proof.Restarted.Serving.ObservedAt = restart.ExpiresAt.Add(time.Second)
				result, err := proof.Restarted.Reference(*restart)
				if err != nil {
					t.Fatal(err)
				}
				done := proof.Restarted.Serving.ObservedAt.Add(time.Second)
				terminal.FinishedAt, terminal.Result = &done, &result
				if err := terminal.Validate(); err != nil {
					t.Fatal(err)
				}
				if err := validatePostgresRuntimeChangeLineage(proof, terminal, checkpoint); err != nil {
					t.Fatalf("exact late grant lineage omitted from published projection: %v", err)
				}
				for _, mutate := range []func(*BackingPostgresRuntimeChangeReceipt){
					func(changed *BackingPostgresRuntimeChangeReceipt) { changed.ReplacementRestartRecovery = nil },
					func(changed *BackingPostgresRuntimeChangeReceipt) {
						changed.ReplacementRestartRecovery.Actor.HostID = ids.New(ids.KindHost)
					},
					func(changed *BackingPostgresRuntimeChangeReceipt) {
						changed.ReplacementRestartRecovery.ExecutorRevision = changed.RestartGrant.Revision
					},
					func(changed *BackingPostgresRuntimeChangeReceipt) {
						changed.ReplacementRestartRecovery.ScopeSHA256 = "absent"
					},
					func(changed *BackingPostgresRuntimeChangeReceipt) {
						changed.RestartGrant.ExpiresAt = changed.RestartGrant.ExpiresAt.Add(-time.Millisecond)
					},
				} {
					changed := cloneBackingPostgresRuntimeChange(proof)
					mutate(&changed)
					if err := validatePostgresRuntimeChangeLineage(changed, terminal, checkpoint); err == nil {
						t.Fatal("late grant reopened with missing or different recovery authority")
					}
				}
				if recoveredRetirement {
					changed := cloneBackingPostgresRuntimeChange(proof)
					changed.OriginalRetirementRecovery = nil
					if err := validatePostgresRuntimeChangeLineage(changed, terminal, checkpoint); err == nil {
						t.Fatal("late original retirement reopened without recovery authority")
					}
				}
			}
		})
	}
}

func verifiedPostgresRuntimeChangeLineage(
	t *testing.T,
	mode change.ConnectionMode,
) (BackingPostgresRuntimeChangeReceipt, workexecution.Attempt, workexecution.Checkpoint) {
	t.Helper()
	at := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	ref := func(id, digest string) workexecution.Input {
		return workexecution.Input{ID: id, SHA256: strings.Repeat(digest, 64)}
	}
	plan := change.Plan{
		ID:             ids.New(ids.KindPlan),
		BackingProject: ids.New(ids.KindProject),
		Environment:    ids.New(ids.KindEnvironment),
		Service: ids.New(
			ids.KindService,
		),
		Operation:       change.ChangeRuntime,
		Mode:            mode,
		Maintenance:     mode == change.Direct,
		PriorVolume:     ids.New(ids.KindVolume),
		CandidateVolume: ids.New(ids.KindVolume),
		CandidateInput:  ref(ids.New(ids.KindPlan), "1"),
		Consumers:       ref(ids.New(ids.KindPlan), "2"),
	}
	priorService := plan.Service
	if mode == change.Managed {
		plan.EndpointEpoch = 8
		priorService = ids.New(ids.KindService)
	}
	origin := change.PostgresReplicationRuntimePin{
		Target: change.FenceTarget{
			Engine:      change.Postgres,
			ContainerID: strings.Repeat("1", 64),
			ImageID:     "sha256:" + strings.Repeat("2", 64),
			StartedAt: at.Add(
				-time.Hour,
			),
			ProjectID:        plan.BackingProject,
			EnvironmentID:    plan.Environment,
			ServiceID:        priorService,
			ComposeName:      "postgres",
			AppliedPlanID:    ids.New(ids.KindPlan),
			RenderGeneration: 1,
			DataVolumeID:     plan.PriorVolume,
			DataVolumeKey:    "pgdata",
		},
		Storage:    change.PostgresStorageIdentity{Device: 1, Inode: 2},
		ConfigHash: strings.Repeat("3", 64),
	}
	predecessor, err := origin.Reference(ids.New(ids.KindPlan))
	if err != nil {
		t.Fatal(err)
	}
	plan.PriorRuntime = &predecessor.Runtime
	input, err := plan.Reference()
	if err != nil {
		t.Fatal(err)
	}
	terminal := workexecution.Attempt{
		ID:         ids.New(ids.KindAttempt),
		TaskID:     ids.New(ids.KindTask),
		WorkItemID: ids.New(ids.KindWorkItem),
		Executor: workexecution.Identity{
			Executor:   workexecution.Agent,
			HostID:     ids.New(ids.KindHost),
			AgentID:    ids.New(ids.KindAgent),
			Generation: 1,
		},
		Number:     1,
		Input:      input,
		Direction:  workexecution.Forward,
		AssignedAt: at,
		StartedAt:  &at,
		Deadline:   at.Add(time.Minute),
	}
	consumerNetwork, privateNetwork := ids.New(ids.KindNetwork), ids.New(ids.KindNetwork)
	networkName, err := networkname.New(consumerNetwork)
	if err != nil {
		t.Fatal(err)
	}
	candidate := executionplan.DormantBackingCandidate{
		Input:      plan.CandidateInput,
		ArtifactID: ids.New(ids.KindConfig),
		ContainerID: strings.Repeat(
			"4",
			64,
		),
		LocalImageID:   "sha256:" + strings.Repeat("5", 64),
		ConfigSHA256:   [32]byte{6},
		DataVolumeID:   plan.CandidateVolume,
		DataDockerName: "gp_vol_" + strings.ToLower(plan.CandidateVolume),
		DataDevice:     1,
		DataInode:      3,
	}
	generation, err := candidate.Generation()
	if err != nil {
		t.Fatal(err)
	}
	private := change.RuntimeGeneration{Runtime: ref(ids.New(ids.KindPlan), "7"), VolumeID: plan.CandidateVolume}
	serving := executionplan.PostgresServingObservation{
		Candidate: executionplan.StartedBackingPostgresCandidate{
			Prepared: candidate,
			StartedAt: at.Add(
				3 * time.Second,
			),
			Network:    networkName,
			NetworkID:  strings.Repeat("8", 64),
			EndpointID: strings.Repeat("9", 64),
			Address:    "10.0.1.3",
		},
		ServerVersion:       "16.13",
		PostmasterStartedAt: at.Add(4 * time.Second),
		ObservedAt:          at.Add(6 * time.Second),
	}
	servingBytes, err := EncodeBackingPostgresRuntimeChangeServingWitness(terminal, 31, 32, serving)
	if err != nil {
		t.Fatal(err)
	}
	servingProof := runtimeChangeEvidence(plan.ID, servingBytes)
	cutover, err := plan.NewCutover(input)
	if err != nil {
		t.Fatal(err)
	}
	var fence change.PostgresReplicationWriterFenceObservation
	for phase := 1; phase <= 6; phase++ {
		cutover, err = cutover.Begin(plan)
		if err != nil {
			t.Fatal(err)
		}
		effect := *cutover.Pending
		receipt := change.Receipt{
			Effect:                effect,
			Observed:              effect.Target,
			Proof:                 ref(plan.ID, "a"),
			ObservedEndpointEpoch: effect.EndpointEpoch,
		}
		switch effect.Step {
		case change.VerifyCandidate:
			receipt.Observed = private
		case change.FenceOriginal:
			fence = change.PostgresReplicationWriterFenceObservation{
				Intent: change.PostgresReplicationWriterFenceIntent{
					Effect:           effect,
					FenceRevision:    20,
					VerifiedRevision: 19,
					Original:         origin,
					Standby:          private,
					Binding: change.PostgresReplicationWriterFenceBinding{
						Mode:      mode,
						Authority: ref(plan.ID, "b"),
						Serving: change.PostgresReplicationEndpoint{
							Network:    consumerNetwork,
							NetworkID:  serving.Candidate.NetworkID,
							EndpointID: strings.Repeat("c", 64),
							Address:    netip.MustParseAddr("10.0.1.2"),
						},
					},
					Private: change.PostgresReplicationEndpoint{
						Network:    privateNetwork,
						NetworkID:  strings.Repeat("d", 64),
						EndpointID: strings.Repeat("e", 64),
						Address:    netip.MustParseAddr("10.0.2.2"),
					},
				},
				GrantRevision:   21,
				ServingAbsent:   true,
				PrivateOnly:     true,
				RestartDisabled: true,
				ObservedAt:      at.Add(time.Second),
			}
			receipt.Proof, err = fence.Reference()
			if err != nil {
				t.Fatal(err)
			}
			receipt.FinalCommit = ref(plan.ID, "f")
		case change.EnableCandidate:
			receipt.Observed = generation
		case change.VerifyServing:
			receipt.Proof = servingProof
		}
		cutover, err = cutover.Acknowledge(plan, receipt)
		if err != nil {
			t.Fatal(err)
		}
	}
	original := executionplan.PostgresReplicationOriginalRetirementGrant{
		Basis: executionplan.PostgresReplicationOriginalRetirementBasis{
			ServingRevision: 33, ServingProof: servingProof, Serving: serving, Fence: fence},
		Revision:   34,
		AdmittedAt: at.Add(8 * time.Second),
		ExpiresAt:  at.Add(16 * time.Second),
		Replay:     true,
	}
	retired := executionplan.PostgresReplicationOriginalRetired{
		GrantRevision: 34,
		ContainerID:   origin.Target.ContainerID,
		Storage:       origin.Storage,
		StartedAt:     origin.Target.StartedAt,
		FinishedAt:    at.Add(9 * time.Second),
		ObservedAt:    at.Add(10 * time.Second),
		RestartPolicy: change.RestartPolicy{Name: "no"},
		ExitedCleanly: true,
	}
	retiredProof, err := retired.Reference(original)
	if err != nil {
		t.Fatal(err)
	}
	restart := executionplan.PostgresReplicationReplacementRestartGrant{
		Revision:                36,
		AdmittedAt:              at.Add(11 * time.Second),
		ExpiresAt:               at.Add(17 * time.Second),
		Replay:                  true,
		OriginalGrant:           original,
		OriginalRetired:         retired,
		OriginalRetiredRevision: 35,
		OriginalRetiredProof:    retiredProof,
		Policy:                  change.RestartPolicy{Name: "unless-stopped"},
	}
	restarted := executionplan.PostgresReplicationReplacementRestarted{
		GrantRevision: 36,
		Serving:       serving,
		Policy:        restart.Policy,
	}
	restarted.Serving.ObservedAt = at.Add(12 * time.Second)
	result, err := restarted.Reference(restart)
	if err != nil {
		t.Fatal(err)
	}
	done := at.Add(13 * time.Second)
	terminal.FinishedAt, terminal.Result, terminal.Outcome = &done, &result, workexecution.Succeeded
	native, err := recordcodec.Encode("backing-change-receipt", struct {
		Attempt backingRuntimeChangeAttempt          `json:"attempt"`
		Report  backingRuntimeChangeCheckpointReport `json:"report"`
	}{Attempt: runtimeChangeAttempt(terminal), Report: backingRuntimeChangeCheckpointReport{Receipt: cutover.Receipts[5], GrantRevision: 31}})
	if err != nil {
		t.Fatal(err)
	}
	return BackingPostgresRuntimeChangeReceipt{
			TaskCreatedAt:              at,
			VerifyServingGrantRevision: 31,
			AccessProofRevision:        32,
			Plan:                       plan,
			Cutover:                    cutover,
			RestartGrant:               restart,
			Restarted:                  restarted,
		}, terminal,
		workexecution.Checkpoint{
			AttemptID:  terminal.ID,
			Sequence:   12,
			RecordedAt: at.Add(7 * time.Second),
			StageID:    ids.DeriveAt(ids.KindStep, at, terminal.TaskID, "backing-change/"+string(change.VerifyServing)),
			Evidence:   runtimeChangeEvidence(plan.ID, native),
		}
}
