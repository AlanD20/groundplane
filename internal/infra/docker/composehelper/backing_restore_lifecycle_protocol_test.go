package composehelper

import (
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

func TestPostgresRestoreLifecycleRequiresFencedCutoverAndReservedStart(t *testing.T) {
	request := postgresRestoreLifecycleFixture(t)
	if _, err := MarshalPostgresRestoreLifecycleRequest(request); err != nil {
		t.Fatal(err)
	}
	for _, variant := range []string{"no reservation", "no fence", "foreign generation", "health in start step", "foreign host", "stale prior scope"} {
		t.Run(variant, func(t *testing.T) {
			foreign := request
			switch variant {
			case "no reservation":
				foreign.Authority.DispatchRevision = 0
			case "no fence":
				foreign.Authority.Cutover.Receipts = foreign.Authority.Cutover.Receipts[:1]
			case "foreign generation":
				foreign.Authority.Prepared.ContainerID = strings.Repeat("d", 64)
			case "health in start step":
				foreign.Authority.Operation = PostgresRestoreVerify
			case "foreign host":
				foreign.HostID = ids.New(ids.KindHost)
			case "stale prior scope":
				foreign.Authority.PriorInput = []byte("{}")
			}
			if _, err := MarshalPostgresRestoreLifecycleRequest(foreign); err == nil {
				t.Fatal("foreign lifecycle authority was accepted")
			}
		})
	}
	request.Authority.Operation = PostgresRestoreReconcile
	if _, err := MarshalPostgresRestoreLifecycleRequest(request); err != nil {
		t.Fatalf("exact replay must permit observation: %v", err)
	}
}

func TestPostgresRestoreEndpointObservationRequiresCommittedExactStart(t *testing.T) {
	request := postgresRestoreLifecycleFixture(t)
	plan := request.Input.Plan
	effect := request.Authority.Cutover.Pending
	cutover, err := request.Authority.Cutover.Acknowledge(
		plan,
		backingchange.Receipt{Effect: *effect, Observed: effect.Target, Proof: effect.Target.Runtime},
	)
	if err != nil {
		t.Fatal(err)
	}
	cutover, err = cutover.Begin(plan)
	if err != nil || cutover.Pending == nil || cutover.Pending.Step != backingchange.SwitchEndpoint {
		t.Fatalf("failed to grant endpoint observation: %v", err)
	}
	spec, err := openDormantPostgresSpec(request.Input)
	if err != nil {
		t.Fatal(err)
	}
	started := StartedPostgresRestore{
		Prepared:   request.Authority.Prepared,
		StartedAt:  time.Now().UTC(),
		Network:    spec.network,
		NetworkID:  strings.Repeat("e", 64),
		EndpointID: strings.Repeat("c", 64),
		Address:    "10.93.1.8",
	}
	request.Authority.Operation, request.Authority.Cutover, request.Authority.Started = PostgresRestoreObserveEndpoint, cutover, &started
	result := PostgresRestoreLifecycleResult{Started: started, DispatchRevision: request.Authority.DispatchRevision}
	if err := validatePostgresLifecycleResult(request, result); err != nil {
		t.Fatal(err)
	}
	result.Started.EndpointID = strings.Repeat("b", 64)
	if err := validatePostgresLifecycleResult(request, result); err == nil {
		t.Fatal("Direct endpoint observation accepted a different endpoint")
	}
	request.Authority.Operation = PostgresRestoreVerify
	if _, err := MarshalPostgresRestoreLifecycleRequest(request); err == nil {
		t.Fatal("endpoint observation incorrectly authorized a health proof")
	}
}

func postgresRestoreLifecycleFixture(t *testing.T) PostgresRestoreLifecycleRequest {
	t.Helper()
	fixture, candidate := postgresDormantHelperFixture(t)
	input := fixture.Input
	spec, err := openDormantPostgresSpec(input)
	if err != nil {
		t.Fatal(err)
	}
	host := ids.New(ids.KindHost)
	prior, old, err := executionplan.CaptureBackingInstanceAbsence(
		ids.New(ids.KindPlan),
		input.VolumeRoot,
		backingchange.DirectPredecessorAbsence{
			HostID: host, ProjectID: input.Plan.BackingProject, EnvironmentID: input.Plan.Environment, ServiceID: input.Plan.Service,
			ConsumerNetworkID: strings.TrimPrefix(spec.network, "gp_net_"), ConsumerDockerID: strings.Repeat("e", 64),
			AuthorizedVolumeDirectory: spec.artifact.AuthorizedVolumeDir,
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	input.Plan.PriorAbsence = &old
	planRef, err := input.Plan.Reference()
	if err != nil {
		t.Fatal(err)
	}
	cutover, err := input.Plan.NewCutover(planRef)
	if err != nil {
		t.Fatal(err)
	}
	generation, err := candidate.Generation()
	if err != nil {
		t.Fatal(err)
	}
	for _, step := range []backingchange.Step{backingchange.VerifyCandidate, backingchange.FenceOriginal, backingchange.VerifyFinalData} {
		cutover, err = cutover.Begin(input.Plan)
		if err != nil || cutover.Pending == nil || cutover.Pending.Step != step {
			t.Fatalf("could not begin %s: %v", step, err)
		}
		receipt := backingchange.Receipt{Effect: *cutover.Pending, Observed: cutover.Pending.Target,
			Proof: workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("a", 64)}}
		if step == backingchange.VerifyCandidate {
			receipt.Observed, receipt.Proof = generation, generation.Runtime
		}
		cutover, err = cutover.Acknowledge(input.Plan, receipt)
		if err != nil {
			t.Fatal(err)
		}
	}
	cutover, err = cutover.Begin(input.Plan)
	if err != nil {
		t.Fatal(err)
	}
	return PostgresRestoreLifecycleRequest{Input: input, HostID: host, Deadline: fixture.Deadline,
		Authority: PostgresRestoreLifecycleAuthority{Operation: PostgresRestoreStart, Cutover: cutover,
			Prepared: candidate, DispatchRevision: 17, PriorInput: prior}}
}
