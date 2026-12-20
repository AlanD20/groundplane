package executionplan

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

func TestInterruptedPostgresOriginalRetirementDistinguishesAdmissionAndReplay(t *testing.T) {
	attempt, grant := postgresOriginalRetirementWireFixture(t)
	attempt.Deadline = grant.AdmittedAt
	scope := PostgresReplicationBridgeRetirementScope{Forward: attempt}
	retirement := &PostgresReplicationInterruptedOriginalRetirementScope{Basis: grant.Basis}
	start := &PostgresReplicationInterruptedStartScope{OriginalRetirement: retirement}
	create := &PostgresReplicationInterruptedCreateScope{Start: start}
	shutdown := &PostgresReplicationInterruptedShutdownScope{
		Storage: &PostgresReplicationInterruptedStorageScope{Create: create},
	}
	admit := PostgresReplicationInterruptedStartReport{AdmitRetirement: true}
	if !validInterruptedStartReport(scope, shutdown, admit) ||
		!validInterruptedStartReport(scope, shutdown, PostgresReplicationInterruptedStartReport{ReadInput: true}) {
		t.Fatal("retirement scope did not permit runtime input and fresh stop admission")
	}
	for _, report := range []PostgresReplicationInterruptedStartReport{
		{ReadInput: true, AdmitRetirement: true},
		{ReadInput: true, RetirementGrant: &grant},
		{Admit: true},
		{Activate: true},
		{VerifyServing: &grant.Basis.Serving},
	} {
		if validInterruptedStartReport(scope, shutdown, report) {
			t.Fatalf("retirement scope authorized another phase: %+v", report)
		}
	}
	raw, err := json.Marshal(grant)
	if err != nil {
		t.Fatal(err)
	}
	opened, err := openInterruptedOriginalRetirementReply(
		scope,
		retirement,
		admit,
		raw,
		grant.Revision,
		workexecution.Input{},
	)
	if err != nil || opened.ServingRecoveryOriginalRetirementGrant == nil ||
		*opened.ServingRecoveryOriginalRetirementGrant != grant {
		t.Fatalf("admission reply lost exact grant: %+v, %v", opened, err)
	}
	if _, err := openInterruptedOriginalRetirementReply(scope, retirement, admit, raw, grant.Revision, grant.Basis.ServingProof); err == nil {
		t.Fatal("admission reply used receipt evidence")
	}
	if _, err := openInterruptedOriginalRetirementReply(scope, retirement, admit, raw, grant.Revision+1, workexecution.Input{}); err == nil {
		t.Fatal("admission reply accepted a different grant revision")
	}
	bad := grant
	bad.Basis.ServingProof.SHA256 = strings.Repeat("3", 64)
	raw, err = json.Marshal(bad)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := openInterruptedOriginalRetirementReply(scope, retirement, admit, raw, grant.Revision, workexecution.Input{}); err == nil {
		t.Fatal("admission reply substituted the serving proof")
	}

	original := grant.Basis.Fence.Intent.Original
	retired := PostgresReplicationOriginalRetired{
		GrantRevision: grant.Revision, ContainerID: original.Target.ContainerID, Storage: original.Storage, StartedAt: original.Target.StartedAt,
		FinishedAt: grant.AdmittedAt.Add(time.Second), ObservedAt: grant.AdmittedAt.Add(2 * time.Second),
		RestartPolicy: backingchange.RestartPolicy{Name: "no"}, ExitedCleanly: true,
	}
	report := PostgresReplicationInterruptedStartReport{RetirementGrant: &grant, OriginalRetired: &retired}
	if !validInterruptedStartReport(scope, shutdown, report) {
		t.Fatal("fresh stop receipt was rejected")
	}
	replayed := grant
	replayed.Replay = true
	retirement.Grant = &replayed
	if validInterruptedStartReport(scope, shutdown, admit) || validInterruptedStartReport(scope, shutdown, report) {
		t.Fatal("retained replay scope reopened mutation")
	}
	report.RetirementGrant = &replayed
	if validInterruptedStartReport(scope, shutdown, report) {
		t.Fatal("retained readback was accepted before grant expiry")
	}
	retired.ObservedAt = grant.ExpiresAt
	if !validInterruptedStartReport(scope, shutdown, report) {
		t.Fatal("same retired boot was rejected after grant expiry")
	}
	proof, err := retired.Reference(replayed)
	if err != nil {
		t.Fatal(err)
	}
	opened, err = openInterruptedOriginalRetirementReply(scope, retirement, report, nil, grant.Revision+1, proof)
	if err != nil || opened.ServingRecoveryOriginalRetired == nil || *opened.ServingRecoveryOriginalRetired != retired {
		t.Fatalf("commit acknowledgment lost exact observation: %+v, %v", opened, err)
	}
	if _, err := openInterruptedOriginalRetirementReply(scope, retirement, report, nil, grant.Revision+1, grant.Basis.ServingProof); err == nil {
		t.Fatal("commit acknowledgment reused predecessor evidence")
	}
	retired.Storage.Inode++
	if validInterruptedStartReport(scope, shutdown, report) {
		t.Fatal("retirement receipt substituted the source storage")
	}
}
