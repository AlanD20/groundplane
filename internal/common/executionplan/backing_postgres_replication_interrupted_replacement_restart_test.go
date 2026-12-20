package executionplan

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

func TestInterruptedPostgresReplacementRestartRequiresOriginalRetired(t *testing.T) {
	attempt, original := postgresOriginalRetirementWireFixture(t)
	original.Replay = true
	source := original.Basis.Fence.Intent.Original
	retired := PostgresReplicationOriginalRetired{
		GrantRevision: original.Revision, ContainerID: source.Target.ContainerID, StartedAt: source.Target.StartedAt,
		Storage: source.Storage, FinishedAt: original.AdmittedAt.Add(time.Second), ObservedAt: original.ExpiresAt,
		RestartPolicy: backingchange.RestartPolicy{Name: "no"}, ExitedCleanly: true,
	}
	retiredProof, err := retired.Reference(original)
	if err != nil {
		t.Fatal(err)
	}
	retirement := &PostgresReplicationInterruptedOriginalRetirementScope{
		Basis: original.Basis, Grant: &original, Restart: &PostgresReplicationInterruptedReplacementRestartScope{
			OriginalRetired: retired, OriginalRetiredRevision: original.Revision + 1, OriginalRetiredProof: retiredProof,
		},
	}
	if !validInterruptedReplacementRestartScope(retirement) {
		t.Fatal("restart scope rejected an exact retained retirement receipt")
	}
	retirement.Restart.OriginalRetiredProof = original.Basis.ServingProof
	if validInterruptedReplacementRestartScope(retirement) {
		t.Fatal("restart scope accepted serving evidence as proof of original retirement")
	}
	retirement.Restart.OriginalRetiredProof = retiredProof
	original.Replay = false
	if validInterruptedReplacementRestartScope(retirement) {
		t.Fatal("restart scope reopened original retirement authority")
	}
	original.Replay = true
	grant := PostgresReplicationReplacementRestartGrant{
		OriginalGrant: original, OriginalRetired: retired, OriginalRetiredRevision: retirement.Restart.OriginalRetiredRevision,
		OriginalRetiredProof: retiredProof, Policy: backingchange.RestartPolicy{Name: "unless-stopped"},
		Revision: retired.GrantRevision + 2, AdmittedAt: retired.ObservedAt.Add(time.Second),
		ExpiresAt: retired.ObservedAt.Add(10 * time.Second),
	}
	attempt.Deadline = grant.AdmittedAt
	scope := PostgresReplicationBridgeRetirementScope{Forward: attempt}
	shutdown := &PostgresReplicationInterruptedShutdownScope{Storage: &PostgresReplicationInterruptedStorageScope{
		Create: &PostgresReplicationInterruptedCreateScope{
			Start: &PostgresReplicationInterruptedStartScope{OriginalRetirement: retirement},
		},
	}}
	admit := PostgresReplicationInterruptedStartReport{AdmitRestart: true}
	if !validInterruptedStartReport(scope, shutdown, admit) ||
		!validInterruptedStartReport(scope, shutdown, PostgresReplicationInterruptedStartReport{ReadInput: true}) {
		t.Fatal("restart scope rejected distinct runtime-read or admission request")
	}
	for _, report := range []PostgresReplicationInterruptedStartReport{
		{AdmitRestart: true, ReadInput: true},
		{AdmitRestart: true, AdmitRetirement: true},
		{AdmitRetirement: true},
		{OriginalRetired: &retired, RetirementGrant: &original},
	} {
		if validInterruptedStartReport(scope, shutdown, report) {
			t.Fatalf("restart scope accepted another phase: %+v", report)
		}
	}
	raw, err := json.Marshal(grant)
	if err != nil {
		t.Fatal(err)
	}
	opened, err := openInterruptedReplacementRestartReply(
		scope,
		retirement,
		admit,
		raw,
		grant.Revision,
		workexecution.Input{},
	)
	if err != nil || opened.ServingRecoveryReplacementRestartGrant == nil ||
		*opened.ServingRecoveryReplacementRestartGrant != grant {
		t.Fatalf("restart admission changed its basis: %+v, %v", opened, err)
	}
	if _, err := openInterruptedReplacementRestartReply(scope, retirement, admit, raw, grant.Revision, retiredProof); err == nil {
		t.Fatal("restart admission accepted a receipt proof")
	}
	observation := PostgresReplicationReplacementRestarted{
		GrantRevision: grant.Revision,
		Serving:       original.Basis.Serving,
		Policy:        grant.Policy,
	}
	observation.Serving.ObservedAt = grant.AdmittedAt.Add(time.Second)
	report := PostgresReplicationInterruptedStartReport{RestartGrant: &grant, ReplacementRestarted: &observation}
	if !validInterruptedStartReport(scope, shutdown, report) {
		t.Fatal("fresh restart-policy receipt rejected the retained running process")
	}
	replayed := grant
	replayed.Replay = true
	retirement.Restart.Grant = &replayed
	if validInterruptedStartReport(scope, shutdown, admit) || validInterruptedStartReport(scope, shutdown, report) {
		t.Fatal("retained restart grant reopened a mutating action")
	}
	report.RestartGrant = &replayed
	if validInterruptedStartReport(scope, shutdown, report) {
		t.Fatal("restart replay readback was accepted before expiry")
	}
	observation.Serving.ObservedAt = replayed.ExpiresAt
	if !validInterruptedStartReport(scope, shutdown, report) {
		t.Fatal("exact expired restart replay did not reopen readback")
	}
	proof, err := observation.Reference(replayed)
	if err != nil {
		t.Fatal(err)
	}
	opened, err = openInterruptedReplacementRestartReply(scope, retirement, report, nil, grant.Revision+1, proof)
	if err != nil || opened.ServingRecoveryReplacementRestarted == nil ||
		*opened.ServingRecoveryReplacementRestarted != observation {
		t.Fatalf("restart acknowledgment changed its receipt: %+v, %v", opened, err)
	}
	if _, err := openInterruptedReplacementRestartReply(scope, retirement, report, nil, grant.Revision+1, retiredProof); err == nil {
		t.Fatal("restart acknowledgment reused original retirement proof")
	}
	observation.Serving.PostmasterStartedAt = observation.Serving.PostmasterStartedAt.Add(time.Second)
	if validInterruptedStartReport(scope, shutdown, report) {
		t.Fatal("restart readback accepted a different PostgreSQL process")
	}
}
