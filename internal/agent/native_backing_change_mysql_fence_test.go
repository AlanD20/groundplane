package agent

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func TestMySQLFenceActionLookupReconcilesLostAdmissionWithoutDispatchAuthority(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	assigned := time.Now().UTC().Add(-time.Second)
	exchange, start := nativeStartClockFixture(t, assigned)
	started, err := workexecution.DecodeAgentAttempt(start.GetAttempt(), exchange.identity)
	if err != nil {
		t.Fatal(err)
	}
	started.StartedAt = &assigned
	const grantRevision = 18
	fence := backingchange.Effect{Plan: started.Input, Sequence: 2, Step: backingchange.FenceOriginal,
		After: workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("a", 64)}}
	scope, err := executionplan.EncodeMySQLFenceCandidateRequest(started, fence, grantRevision)
	if err != nil {
		t.Fatal(err)
	}
	record := backingchange.MySQLFenceActionRequest{
		Action:        backingchange.MySQLFenceDisableRestart,
		GrantRevision: grantRevision,
		Storage: backingchange.MySQLFenceStorage{
			Device:     5,
			Inode:      11,
			ServerUUID: "11111111-2222-3333-4444-555555555555",
		},
		Target: backingchange.FenceTarget{Engine: backingchange.MySQL, ContainerID: strings.Repeat("b", 64),
			ImageID: "sha256:" + strings.Repeat(
				"c",
				64,
			), StartedAt: assigned.Add(-time.Hour), ProjectID: ids.New(ids.KindProject),
			EnvironmentID: ids.New(ids.KindEnvironment), ServiceID: ids.New(ids.KindService), ComposeName: "mysql",
			AppliedPlanID: ids.New(ids.KindPlan), RenderGeneration: 3, DataVolumeID: ids.New(ids.KindVolume),
			DataVolumeKey: "db-old", RestartPolicy: backingchange.RestartPolicy{Name: "always"}},
	}
	native := exchange.mySQLFenceActionAuthority(scope)
	request := func() *agentpb.BackingChangeMySQLFenceActionRequest {
		t.Helper()
		select {
		case outgoing := <-exchange.outgoing:
			return outgoing.GetBackingChangeMysqlFenceActionRequest()
		case <-ctx.Done():
			t.Fatal("MySQL fence action was not sent on the native stream")
			return nil
		}
	}
	send := func(wire *agentpb.BackingChangeMySQLFenceActionRequest, first bool) {
		t.Helper()
		ack, err := executionplan.EncodeMySQLFenceActionAck(wire, executionplan.MySQLFenceActionAcknowledgement{
			Recorded: &record, Revision: grantRevision + 1, First: first,
		})
		if err != nil {
			t.Fatal(err)
		}
		if handled, err := exchange.accept(&agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_BackingChangeMysqlFenceActionAck{
			BackingChangeMysqlFenceActionAck: ack,
		}}); err != nil ||
			!handled {
			t.Fatalf("ambiguous response did not bind its exact pending exchange: %v", err)
		}
	}
	admitCtx, abandon := context.WithCancel(ctx)
	defer abandon()
	type outcome struct {
		record *backingfence.RecordedMySQLFenceAction
		first  bool
		err    error
	}
	result := make(chan outcome, 1)
	go func() {
		got, first, err := native.Admit(admitCtx, record)
		result <- outcome{record: &got, first: first, err: err}
	}()
	lostAdmission := request()
	if lostAdmission.GetAdmit() == nil {
		t.Fatal("first action was not a durable admission request")
	}
	abandon()
	select {
	case got := <-result:
		if !errors.Is(got.err, context.Canceled) || got.first {
			t.Fatalf("lost response granted execution: %+v", got)
		}
	case <-ctx.Done():
		t.Fatal("abandoned action did not return")
	}
	go func() {
		got, err := native.Lookup(ctx, record.Action, record.Storage)
		result <- outcome{record: got, err: err}
	}()
	lookup := request()
	if !lookup.GetLookup() {
		t.Fatal("uncertain admission did not use an independent lookup")
	}
	send(lostAdmission, true)
	send(lookup, false)
	select {
	case got := <-result:
		if got.err != nil || got.record == nil || got.record.Request != record || got.first ||
			got.record.Revision != grantRevision+1 {
			t.Fatalf("lookup did not recover the exact read-only action: %+v", got)
		}
	case <-ctx.Done():
		t.Fatal("lookup did not return after exact evidence")
	}
	go func() {
		got, first, err := native.Admit(ctx, record)
		result <- outcome{record: &got, first: first, err: err}
	}()
	send(request(), false)
	select {
	case got := <-result:
		if got.err != nil || got.first || got.record == nil || got.record.Request != record {
			t.Fatalf("replayed admission attempted to dispatch again: %+v", got)
		}
	case <-ctx.Done():
		t.Fatal("admission replay did not return")
	}
}
