package backupruntime

import (
	"crypto/sha256"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func TestInterruptedPostgresServingVerifierKeepsItsOriginalCandidateAndDispatch(t *testing.T) {
	fixture, at := postgresCandidateGrantFixture(t)
	candidate := executionplan.DormantBackingCandidate{Input: fixture.Plan.CandidateInput,
		ArtifactID: ids.New(ids.KindConfig), ContainerID: strings.Repeat("a", 64),
		LocalImageID: "sha256:" + strings.Repeat(
			"b",
			64,
		), ConfigSHA256: sha256.Sum256([]byte("exact candidate config")),
		DataVolumeID: fixture.Plan.CandidateVolume, DataDockerName: "gp_vol_" + strings.ToLower(fixture.Plan.CandidateVolume),
		DataDevice: 1, DataInode: 2}
	network, err := networkname.New(ids.New(ids.KindNetwork))
	if err != nil {
		t.Fatal(err)
	}
	started := executionplan.StartedBackingPostgresCandidate{Prepared: candidate, Network: network,
		NetworkID: strings.Repeat("c", 64), EndpointID: strings.Repeat("d", 64), Address: "10.40.0.2", StartedAt: at}
	scope := executionplan.InterruptedPostgresServingScope{
		Forward:          fixture.Attempt,
		DispatchRevision: 20,
		GrantRevision:    30,
		Candidate:        started,
	}
	pending := backingchange.Effect{Step: backingchange.VerifyServing, Sequence: 6}
	proof := []byte{1, 2, 3}
	bound := executionplan.BoundBackingChange{Plan: fixture.Plan, Cutover: backingchange.Cutover{Pending: &pending}}
	assignment := &agentpb.BackingChangeAssignment{PriorAbsenceInput: proof}
	authority := interruptedPostgresServingAuthority(scope, bound, assignment)
	if authority.Operation != composehelper.PostgresRestoreVerify ||
		authority.DispatchRevision != scope.DispatchRevision ||
		authority.Prepared != candidate ||
		authority.Started == nil ||
		*authority.Started != started ||
		authority.Cutover.Pending == nil ||
		*authority.Cutover.Pending != pending ||
		len(authority.PriorInput) != len(proof) {
		t.Fatalf("helper request changed its granted verify operation: %+v", authority)
	}
	observedAt := scope.Forward.Deadline.Add(time.Second)
	result := composehelper.PostgresRestoreLifecycleResult{Started: started, DispatchRevision: scope.DispatchRevision,
		Serving: &composehelper.ServingPostgresRestore{Started: started, ServerVersion: "16.12",
			PostmasterStartedAt: at.Add(time.Millisecond), VerifiedAt: observedAt}}
	now := observedAt.Add(time.Second)
	if observation, err := readInterruptedPostgresServingResult(scope, result, now); err != nil ||
		observation.Candidate != started || observation.ObservedAt != result.Serving.VerifiedAt {
		t.Fatalf("exact Verify helper result was refused: %+v, %v", observation, err)
	}
	for _, trial := range []struct {
		name   string
		change func(*composehelper.PostgresRestoreLifecycleResult)
	}{
		{"wrong dispatch", func(result *composehelper.PostgresRestoreLifecycleResult) { result.DispatchRevision++ }},
		{"no serving query", func(result *composehelper.PostgresRestoreLifecycleResult) { result.Serving = nil }},
		{"endpoint replaced", func(result *composehelper.PostgresRestoreLifecycleResult) {
			result.Started.EndpointID = strings.Repeat("e", 64)
		}},
		{"candidate query on wrong process", func(result *composehelper.PostgresRestoreLifecycleResult) {
			result.Serving.Started.StartedAt = at.Add(time.Second)
		}},
		{"postmaster predates known process", func(result *composehelper.PostgresRestoreLifecycleResult) {
			result.Serving.PostmasterStartedAt = at.Add(-time.Second)
		}},
		{"future observation", func(result *composehelper.PostgresRestoreLifecycleResult) {
			result.Serving.VerifiedAt = now.Add(time.Second)
		}},
	} {
		t.Run(trial.name, func(t *testing.T) {
			changed, changedServing := result, *result.Serving
			changed.Serving = &changedServing
			trial.change(&changed)
			if _, err := readInterruptedPostgresServingResult(scope, changed, now); err == nil {
				t.Fatal("foreign helper result was accepted")
			}
		})
	}
}
