package executionplan

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"google.golang.org/protobuf/proto"
)

// BAK-24: the completed replication cutover has separate standby and serving
// generations. Rollback must dispatch against the generation that served writes.
func TestPostgresRuntimeChangeRollbackAssignmentUsesServingGeneration(t *testing.T) {
	t.Parallel()
	attempt, snapshot, _, _, _ := postgresRollbackAssignmentFixture(t)
	forward := snapshot.ForwardPlan
	forward.Operation, forward.RecoveryPoint, forward.RestoreArtifact = backingchange.ChangeRuntime, "", nil
	pin := backingchange.PostgresReplicationRuntimePin{
		Target: snapshot.OriginalRuntime.Target, Storage: snapshot.OriginalFence.Storage,
		ConfigHash: strings.Repeat("b", 64),
	}
	original, err := pin.Reference(forward.PriorRuntime.ID)
	if err != nil {
		t.Fatal(err)
	}
	forward.PriorRuntime = &original.Runtime
	reference, err := forward.Reference()
	if err != nil {
		t.Fatal(err)
	}
	progress, err := forward.NewCutover(reference)
	if err != nil {
		t.Fatal(err)
	}
	dormant, err := snapshot.Serving.Candidate.Prepared.Generation()
	if err != nil {
		t.Fatal(err)
	}
	forwardAttempt := attempt
	forwardAttempt.ID = ids.New(ids.KindAttempt)
	forwardAttempt.Input = reference
	verified := postgresPrivateShutdownWireFixture(t, forwardAttempt).Promotion.Intent.Standby
	verified.CandidateInput, verified.Preparation.Seed = forward.CandidateInput, forward.CandidateInput
	verified.CandidateVolume, verified.Preparation.Source = forward.CandidateVolume, pin
	verified.Created.GrantRevision, verified.CreatedRevision, verified.Observation.LaunchRevision = 37, 38, 39
	standby, err := verified.Generation()
	if err != nil {
		t.Fatal(err)
	}
	sourceConfig := workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("c", 64)}
	marker, err := backingchange.PostgresReplicationSourceRoleMarker(verified.AttemptID, 35, sourceConfig)
	if err != nil {
		t.Fatal(err)
	}
	cleanup := backingchange.PostgresRollbackReplicationCleanup{
		Standby: verified, StandbyRevision: 40, SeedHelperID: strings.Repeat("d", 64),
		Install: backingchange.PostgresReplicationProtectedSourceInstallGrant{
			Revision: 35, MaterialRevision: 34, MaterialEvidence: reference, SourceConfig: sourceConfig, Replay: true,
			AdmittedAt: verified.Created.CreatedAt.Add(
				-time.Second,
			), ExpiresAt: verified.Created.CreatedAt.Add(time.Second),
		},
		SourceFiles: backingchange.PostgresReplicationSourceFileManifest{
			PriorHBA: strings.Repeat("1", 64), PriorAuto: strings.Repeat("2", 64),
			NextHBA: strings.Repeat("3", 64), NextAuto: strings.Repeat("4", 64),
			TLSFiles: [3]string{strings.Repeat("5", 64), strings.Repeat("6", 64), strings.Repeat("7", 64)},
		},
		SourceInstalledAt: verified.Created.CreatedAt.Add(-time.Millisecond),
		Slot:              verified.Slot, RestartLSN: verified.SourceFloor.FlushLSN, Role: verified.Slot, RoleOID: 16821,
		RoleMarker: marker, SystemID: verified.SourceFloor.SystemID,
	}
	fence := backingchange.PostgresReplicationWriterFenceObservation{
		GrantRevision: 42,
		ServingAbsent: true, PrivateOnly: true, RestartDisabled: true,
		ObservedAt: snapshot.Serving.Candidate.StartedAt.Add(-time.Millisecond),
	}
	binding := postgresFenceWireFixture(t, attempt).Binding
	binding.Serving.Network = snapshot.OriginalRuntime.ConsumerNetworkID
	for range 6 {
		progress, err = progress.Begin(forward)
		if err != nil {
			t.Fatal(err)
		}
		receipt := backingchange.Receipt{Effect: *progress.Pending, Observed: progress.Pending.Target, Proof: reference}
		switch receipt.Effect.Step {
		case backingchange.VerifyCandidate:
			receipt.Observed, receipt.Proof = standby, verified.ObservationEvidence
		case backingchange.FenceOriginal:
			fence.Intent, err = backingchange.NewPostgresReplicationWriterFenceIntent(
				receipt.Effect,
				41,
				verified,
				cleanup.StandbyRevision,
				binding,
			)
			if err != nil {
				t.Fatal(err)
			}
			receipt.Proof, err = fence.Reference()
			if err != nil {
				t.Fatal(err)
			}
			receipt.FinalCommit = reference
		case backingchange.EnableCandidate:
			receipt.Observed = dormant
		}
		progress, err = progress.Acknowledge(forward, receipt)
		if err != nil {
			t.Fatal(err)
		}
	}
	request := snapshot.Plan.Request
	request.Retained = original
	snapshot.ForwardPlan, snapshot.ForwardProgress = forward, progress
	snapshot.OriginalReplication, snapshot.OriginalReplicationFence = &pin, &fence
	snapshot.OriginalReplicationCleanup = &cleanup
	snapshot.OriginalFence.FinishedAt = snapshot.Serving.ObservedAt.Add(time.Millisecond)
	snapshot.Plan, err = backingchange.PlanRollback(forward, progress, request)
	if err != nil {
		t.Fatal(err)
	}
	attempt.Input, err = snapshot.Plan.Reference()
	if err != nil {
		t.Fatal(err)
	}
	snapshot.Progress, err = snapshot.Plan.NewCutover(attempt.Input)
	if err != nil {
		t.Fatal(err)
	}
	wire, err := EncodePostgresRollbackAssignment(attempt, snapshot)
	if err != nil {
		t.Fatal(err)
	}
	_, opened, err := OpenPostgresRollbackAssignment(wire, attempt.Executor)
	if err != nil || opened.Plan.Candidate != dormant || opened.OriginalReplicationFence == nil ||
		opened.OriginalReplicationFence.Intent.Standby != standby || opened.OriginalReplicationCleanup == nil ||
		*opened.OriginalReplicationCleanup != cleanup {
		t.Fatalf("rollback failed to retain distinct serving and standby generations: %v", err)
	}
	snapshot.OriginalReplicationCleanup = nil
	if _, err := EncodePostgresRollbackAssignment(attempt, snapshot); err == nil {
		t.Fatal("runtime rollback accepted no cleanup proof")
	}
	missingFiles := cleanup
	missingFiles.SourceFiles = backingchange.PostgresReplicationSourceFileManifest{}
	snapshot.OriginalReplicationCleanup = &missingFiles
	if _, err := EncodePostgresRollbackAssignment(attempt, snapshot); err == nil {
		t.Fatal("runtime rollback accepted no original source-file evidence")
	}
	missingHelper := cleanup
	missingHelper.SeedHelperID = ""
	snapshot.OriginalReplicationCleanup = &missingHelper
	if _, err := EncodePostgresRollbackAssignment(attempt, snapshot); err == nil {
		t.Fatal("runtime rollback accepted no seed helper identity")
	}
	changed := cleanup
	changed.Slot = "gp_r_" + strings.Repeat("b", 48)
	changed.Role, changed.Standby.Slot = changed.Slot, changed.Slot
	snapshot.OriginalReplicationCleanup = &changed
	if _, err := EncodePostgresRollbackAssignment(attempt, snapshot); err == nil {
		t.Fatal("runtime rollback accepted a slot from an unrelated standby")
	}
}

func TestPostgresRollbackAssignmentReopensCommittedStageEvidence(t *testing.T) {
	t.Parallel()
	attempt, initial, preflight, fence, verified := postgresRollbackAssignmentFixture(t)
	assertRoundTrip := func(snapshot PostgresRollbackAssignment) {
		t.Helper()
		wire, err := EncodePostgresRollbackAssignment(attempt, snapshot)
		if err != nil {
			t.Fatal(err)
		}
		actual, opened, err := OpenPostgresRollbackAssignment(wire, attempt.Executor)
		if err != nil || !workexecution.SameAssignment(attempt, actual) || actual.StartedAt != nil ||
			opened.CheckpointRevision != snapshot.CheckpointRevision || opened.Progress.Plan != snapshot.Progress.Plan {
			t.Fatalf("rollback assignment lost its scoped progress: %#v %#v %v", actual, opened.Progress, err)
		}
		if snapshot.Stages.Started != nil &&
			(opened.Stages.Started == nil || *opened.Stages.Started != *snapshot.Stages.Started ||
				opened.Stages.StartedRevision != snapshot.Stages.StartedRevision ||
				!opened.Stages.StartedRecordedAt.Equal(snapshot.Stages.StartedRecordedAt)) {
			t.Fatalf("rollback assignment lost its exact original start receipt: %#v", opened.Stages)
		}
	}
	assertRoundTrip(initial)
	snapshot := initial
	advance := func(revision int64, step backingchange.RollbackStep, accepted bool) {
		t.Helper()
		if snapshot.Progress.Pending == nil {
			var err error
			snapshot.Progress, err = snapshot.Progress.Begin(snapshot.Plan)
			if err != nil {
				t.Fatal(err)
			}
		}
		effect := *snapshot.Progress.Pending
		if effect.Step != step {
			t.Fatalf("unexpected rollback grant %s before %s", effect.Step, step)
		}
		if accepted {
			var err error
			snapshot.Progress, err = snapshot.Progress.Acknowledge(snapshot.Plan, backingchange.RollbackReceipt{
				Effect: effect, Observed: effect.Target, Proof: attempt.Input,
			})
			if err != nil {
				t.Fatal(err)
			}
		}
		snapshot.StateRevision, snapshot.CheckpointRevision = revision, revision
	}
	advance(11, backingchange.FenceCurrent, false)
	snapshot.Stages.FenceGrantRevision, snapshot.Stages.Preflight = 11, &preflight
	assertRoundTrip(snapshot)
	snapshot.Stages.DisableRestartRevision, snapshot.Stages.ShutdownRevision = 12, 13
	assertRoundTrip(snapshot)
	advance(14, backingchange.FenceCurrent, true)
	snapshot.Stages.FenceRevision, snapshot.Stages.Fence = 14, &fence
	snapshot.Stages.FenceRecordedAt = fence.ObservedAt.Add(time.Millisecond)
	assertRoundTrip(snapshot)
	advance(15, backingchange.VerifyOriginal, true)
	snapshot.Stages.VerifyRevision, snapshot.Stages.VerifiedOriginal = 15, &verified
	assertRoundTrip(snapshot)
	advance(16, backingchange.EnableOriginal, false)
	enable := PostgresRollbackAssignmentEnableOriginal{VerifyRevision: 15, Observation: verified}
	enable.Observation.ObservedAt = enable.Observation.ObservedAt.Add(time.Second)
	snapshot.Stages.EnableRevision, snapshot.Stages.EnableOriginal = 16, &enable
	snapshot.Stages.EnableRecordedAt = enable.Observation.ObservedAt.Add(time.Millisecond)
	assertRoundTrip(snapshot)

	original, serving := snapshot.OriginalRuntime, snapshot.Serving.Candidate
	startedAt := snapshot.Stages.EnableRecordedAt.Add(time.Second)
	started := PostgresRollbackStartedReport{
		GrantRevision: snapshot.Stages.EnableRevision, Candidate: fence.Candidate, ObservedAt: startedAt.Add(time.Second),
		Original: PostgresRollbackStartedRuntime{ContainerID: original.Target.ContainerID, StartedAt: startedAt,
			LocalImageID: original.Target.ImageID, ArtifactSHA256: original.AppliedArtifactSHA256, Storage: snapshot.OriginalFence.Storage,
			NetworkID: serving.NetworkID, EndpointID: strings.Repeat("a", 64), Address: "10.0.4.7"},
	}
	snapshot.Stages.StartedRevision, snapshot.Stages.Started = 17, &started
	snapshot.Stages.StartedRecordedAt = started.ObservedAt.Add(time.Millisecond)
	if _, err := EncodePostgresRollbackAssignment(attempt, snapshot); err == nil {
		t.Fatal("pending start grant exposed a receipt before native acceptance")
	}
	advance(17, backingchange.EnableOriginal, true)
	assertRoundTrip(snapshot)
	for _, invalid := range []struct {
		name   string
		mutate func(*PostgresRollbackAssignment)
	}{
		{"missing receipt data", func(s *PostgresRollbackAssignment) { s.Stages.Started = nil }},
		{"missing recorded time", func(s *PostgresRollbackAssignment) { s.Stages.StartedRecordedAt = time.Time{} }},
		{"wrong receipt revision", func(s *PostgresRollbackAssignment) { s.Stages.StartedRevision++ }},
		{"wrong enable revision", func(s *PostgresRollbackAssignment) { s.Stages.Started.GrantRevision-- }},
		{"start before the grant", func(s *PostgresRollbackAssignment) { s.Stages.Started.Original.StartedAt = s.Stages.EnableRecordedAt }},
		{"different original inode", func(s *PostgresRollbackAssignment) { s.Stages.Started.Original.Storage.Inode++ }},
		{"different original image", func(s *PostgresRollbackAssignment) {
			s.Stages.Started.Original.LocalImageID = "sha256:" + strings.Repeat("3", 64)
		}},
		{"different original artifact", func(s *PostgresRollbackAssignment) {
			s.Stages.Started.Original.ArtifactSHA256 = strings.Repeat("3", 64)
		}},
		{"different consumer network", func(s *PostgresRollbackAssignment) { s.Stages.Started.Original.NetworkID = strings.Repeat("3", 64) }},
		{"replacement still owns endpoint", func(s *PostgresRollbackAssignment) {
			s.Stages.Started.Original.EndpointID = s.Serving.Candidate.EndpointID
		}},
		{"address carries a port", func(s *PostgresRollbackAssignment) { s.Stages.Started.Original.Address += ":5432" }},
		{"changed candidate fence", func(s *PostgresRollbackAssignment) {
			s.Stages.Started.Candidate.FinishedAt = s.Stages.Started.Candidate.FinishedAt.Add(time.Millisecond)
		}},
	} {
		t.Run(invalid.name, func(t *testing.T) {
			changed, observation := snapshot, *snapshot.Stages.Started
			changed.Stages.Started = &observation
			invalid.mutate(&changed)
			if _, err := EncodePostgresRollbackAssignment(attempt, changed); err == nil {
				t.Fatal("invalid committed original start was exposed in rollback assignment")
			}
		})
	}

	checkedAt := started.ObservedAt.Add(time.Second)
	servingReport := PostgresRollbackServingReport{
		StartedRevision: snapshot.Stages.StartedRevision, Original: started.Original, Candidate: started.Candidate,
		StableAlias: backingendpoint.New(
			snapshot.ForwardPlan.Service,
		), NetworkName: serving.Network, ServerVersion: "16.13",
		PostmasterStartedAt: started.Original.StartedAt.Truncate(time.Microsecond), Primary: true,
		CheckedAt: checkedAt, ObservedAt: checkedAt.Add(time.Millisecond),
	}
	snapshot.Stages.ServingRevision, snapshot.Stages.Serving = 18, &servingReport
	snapshot.Stages.ServingRecordedAt = servingReport.ObservedAt.Add(time.Millisecond)
	advance(18, backingchange.SwitchToOriginal, true)
	snapshot.Progress.Receipts[3].Proof.SHA256 = strings.Repeat("3", 64)
	if _, err := EncodePostgresRollbackAssignment(attempt, snapshot); err == nil {
		t.Fatal("a lone endpoint receipt exposed terminal replay before serving committed")
	}
	advance(18, backingchange.VerifyOriginalServing, true)
	snapshot.Progress.Receipts[4].Proof.SHA256 = strings.Repeat("4", 64)
	assertRoundTrip(snapshot)
	wire, err := EncodePostgresRollbackAssignment(attempt, snapshot)
	if err != nil {
		t.Fatal(err)
	}
	_, final, err := OpenPostgresRollbackAssignment(wire, attempt.Executor)
	if err != nil || final.Stages.Serving == nil || *final.Stages.Serving != servingReport ||
		final.Stages.ServingRevision != snapshot.StateRevision ||
		!final.Stages.ServingRecordedAt.Equal(snapshot.Stages.ServingRecordedAt) ||
		final.Progress.Pending != nil || len(final.Progress.Receipts) != 5 {
		t.Fatalf("completed rollback lost its terminal serving evidence: %#v %v", final.Stages, err)
	}
	if _, err := final.Progress.Begin(final.Plan); err == nil {
		t.Fatal("terminal rollback assignment issued another effect")
	}
	otherNetwork, err := networkname.New(ids.New(ids.KindNetwork))
	if err != nil {
		t.Fatal(err)
	}
	for _, invalid := range []struct {
		name   string
		mutate func(*PostgresRollbackAssignment)
	}{
		{"missing final serving report", func(s *PostgresRollbackAssignment) { s.Stages.Serving = nil }},
		{"wrong final receipt revision", func(s *PostgresRollbackAssignment) { s.Stages.ServingRevision++ }},
		{"wrong started receipt revision", func(s *PostgresRollbackAssignment) { s.Stages.Serving.StartedRevision-- }},
		{"changed running endpoint", func(s *PostgresRollbackAssignment) { s.Stages.Serving.Original.Address = "10.0.4.99" }},
		{"changed candidate fence", func(s *PostgresRollbackAssignment) {
			s.Stages.Serving.Candidate.FinishedAt = s.Stages.Serving.Candidate.FinishedAt.Add(time.Millisecond)
		}},
		{"wrong stable alias", func(s *PostgresRollbackAssignment) {
			s.Stages.Serving.StableAlias = backingendpoint.New(ids.New(ids.KindService))
		}},
		{"wrong network", func(s *PostgresRollbackAssignment) { s.Stages.Serving.NetworkName = otherNetwork }},
		{"old postmaster", func(s *PostgresRollbackAssignment) {
			s.Stages.Serving.PostmasterStartedAt = s.Stages.Serving.Original.StartedAt.Add(-time.Second)
		}},
		{"wrong PostgreSQL major", func(s *PostgresRollbackAssignment) { s.Stages.Serving.ServerVersion = "15.7" }},
		{"readiness before original start observation", func(s *PostgresRollbackAssignment) {
			s.Stages.Serving.CheckedAt = s.Stages.Started.ObservedAt.Add(-time.Millisecond)
		}},
		{"serving replaces endpoint proof", func(s *PostgresRollbackAssignment) {
			s.Progress.Receipts[4].Proof = s.Progress.Receipts[3].Proof
		}},
	} {
		t.Run(invalid.name, func(t *testing.T) {
			changed, observation := snapshot, *snapshot.Stages.Serving
			changed.Stages.Serving = &observation
			changed.Progress.Receipts = slices.Clone(snapshot.Progress.Receipts)
			invalid.mutate(&changed)
			if _, err := EncodePostgresRollbackAssignment(attempt, changed); err == nil {
				t.Fatal("invalid serving evidence was exposed in the rollback assignment")
			}
		})
	}

	unstarted := attempt
	unstarted.StartedAt = nil
	if _, err := EncodePostgresRollbackAssignment(unstarted, snapshot); err == nil {
		t.Fatal("an unstarted attempt published rollback grant authority")
	}
}

func TestPostgresRollbackAssignmentRejectsMixedAndTamperedPayloads(t *testing.T) {
	t.Parallel()
	attempt, snapshot, preflight, _, _ := postgresRollbackAssignmentFixture(t)
	progress, err := snapshot.Progress.Begin(snapshot.Plan)
	if err != nil {
		t.Fatal(err)
	}
	snapshot.Progress, snapshot.StateRevision, snapshot.CheckpointRevision = progress, 11, 11
	snapshot.Stages = PostgresRollbackAssignmentStages{FenceGrantRevision: 11,
		DisableRestartRevision: 12, ShutdownRevision: 13, Preflight: &preflight}
	wire, err := EncodePostgresRollbackAssignment(attempt, snapshot)
	if err != nil {
		t.Fatal(err)
	}
	for _, invalid := range []struct {
		name   string
		mutate func(*PostgresRollbackAssignment)
	}{
		{"wrong retained artifact", func(s *PostgresRollbackAssignment) { s.OriginalRuntime.AppliedArtifactSHA256 = strings.Repeat("3", 64) }},
		{"changed forward receipt proof", func(s *PostgresRollbackAssignment) {
			s.ForwardProgress.Receipts[5].Proof.SHA256 = strings.Repeat("e", 64)
		}},
		{"wrong preflight process", func(s *PostgresRollbackAssignment) { s.Stages.Preflight.Serving.Address = "10.0.4.99" }},
		{"changed original inode", func(s *PostgresRollbackAssignment) { s.OriginalFence.Storage.Inode++ }},
		{"shutdown without restart admission", func(s *PostgresRollbackAssignment) { s.Stages.DisableRestartRevision = 0 }},
		{"shutdown revision from future read", func(s *PostgresRollbackAssignment) { s.Stages.ShutdownRevision = s.ReadRevision + 1 }},
		{"checkpoint that did not publish the grant", func(s *PostgresRollbackAssignment) { s.CheckpointRevision++ }},
	} {
		t.Run(invalid.name, func(t *testing.T) {
			var altered PostgresRollbackAssignment
			if err := json.Unmarshal(wire.GetPostgresRollback(), &altered); err != nil {
				t.Fatal(err)
			}
			invalid.mutate(&altered)
			changed := proto.CloneOf(wire)
			changed.PostgresRollback, err = json.Marshal(altered)
			if err != nil {
				t.Fatal(err)
			}
			if _, _, err := OpenPostgresRollbackAssignment(changed, attempt.Executor); err == nil {
				t.Fatal("changed rollback snapshot decoded successfully")
			}
		})
	}
	changed := proto.CloneOf(wire)
	changed.Plan = []byte(`{}`)
	if _, _, err := OpenPostgresRollbackAssignment(changed, attempt.Executor); err == nil {
		t.Fatal("mixed forward and rollback assignment decoded successfully")
	}
	changed = proto.CloneOf(wire)
	changed.PostgresRollback = append(
		changed.PostgresRollback[:len(changed.PostgresRollback)-1],
		[]byte(`,"unknown":true}`)...)
	if _, _, err := OpenPostgresRollbackAssignment(changed, attempt.Executor); err == nil {
		t.Fatal("unknown rollback assignment field decoded successfully")
	}
}

func postgresRollbackAssignmentFixture(t *testing.T) (workexecution.Attempt, PostgresRollbackAssignment,
	PostgresRollbackPreflight, PostgresRollbackFenceReport, PostgresRollbackOriginalReport,
) {
	t.Helper()
	attempt, preflight, fence, verified := postgresRollbackWireFixture(t)
	capture, forward := directPredecessorFixture(t)
	attempt.Executor.HostID = capture.HostID
	prior := backingchange.DirectPredecessor{Target: capture.Target, HostID: capture.HostID, ServingRevision: 3,
		AppliedArtifactID: capture.Applied.GetArtifactId(), AppliedArtifactSHA256: verified.OriginalArtifactSHA256,
		ConsumerNetworkID: capture.ConsumerNetworkID, AuthorizedVolumeDirectory: capture.Applied.GetAuthorizedVolumeDir()}
	prior.Target.Engine, prior.Target.ContainerID, prior.Target.StartedAt = backingchange.Postgres, preflight.Original.ContainerID, preflight.Original.StartedAt
	prior.Target.ImageID, prior.Target.DataVolumeKey = verified.OriginalImageID, "retained-data-immutable"
	rawPrior, err := canonicalBackingPredecessor(prior, environmentpath.DefaultVolumeRoot)
	if err != nil {
		t.Fatal(err)
	}
	priorRef := instanceRestoreArtifactReference(ids.New(ids.KindPlan), rawPrior)
	forward.PriorRuntime = &priorRef
	prepared := &preflight.Serving.Prepared
	prepared.Input, prepared.DataVolumeID = forward.CandidateInput, forward.CandidateVolume
	prepared.DataDockerName = "gp_vol_" + strings.ToLower(forward.CandidateVolume)
	preflight.Serving.Network, err = networkname.New(prior.ConsumerNetworkID)
	if err != nil {
		t.Fatal(err)
	}
	dormant, err := prepared.Generation()
	if err != nil {
		t.Fatal(err)
	}
	reference, err := forward.Reference()
	if err != nil {
		t.Fatal(err)
	}
	progress, err := forward.NewCutover(reference)
	if err != nil {
		t.Fatal(err)
	}
	for range 6 {
		progress, err = progress.Begin(forward)
		if err != nil {
			t.Fatal(err)
		}
		receipt := backingchange.Receipt{Effect: *progress.Pending, Observed: progress.Pending.Target, Proof: reference}
		if receipt.Effect.Step == backingchange.VerifyCandidate {
			receipt.Observed, receipt.Proof = dormant, dormant.Runtime
		}
		progress, err = progress.Acknowledge(forward, receipt)
		if err != nil {
			t.Fatal(err)
		}
	}
	plan, err := backingchange.PlanRollback(forward, progress, backingchange.RollbackRequest{ID: ids.New(ids.KindPlan),
		Retained: backingchange.RuntimeGeneration{
			Runtime:  priorRef,
			VolumeID: prior.Target.DataVolumeID,
		}, DiscardCandidateWrites: true})
	if err != nil {
		t.Fatal(err)
	}
	attempt.Input, err = plan.Reference()
	if err != nil {
		t.Fatal(err)
	}
	rollback, err := plan.NewCutover(attempt.Input)
	if err != nil {
		t.Fatal(err)
	}
	return attempt, PostgresRollbackAssignment{
			ReadRevision:    25,
			StateRevision:   10,
			ForwardPlan:     forward,
			ForwardProgress: progress,
			Plan:            plan,
			Progress:        rollback,
			OriginalRuntime: prior,
			OriginalFence:   preflight.Original,
			Serving: PostgresServingObservation{Candidate: preflight.Serving, ServerVersion: "16.13",
				PostmasterStartedAt: preflight.Serving.StartedAt, ObservedAt: preflight.ObservedAt.Add(-time.Millisecond)},
		},
		preflight, fence, verified
}
