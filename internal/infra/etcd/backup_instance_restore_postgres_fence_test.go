package etcd

import (
	"strings"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	ledger "github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func verifyPostgresFenceActions(
	t *testing.T,
	queue *workqueue.Repository,
	repository *ledger.Repository,
	ref ledger.AttemptRef,
	fence ledger.PreparedInstanceGrant,
	fenceRevision int64,
	candidate executionplan.DormantBackingCandidate,
	at time.Time,
	commit func(...workqueue.Change) int64,
	interruptAfterStart bool,
	terminalStore ...postgresRestoreTerminalFixture,
) {
	t.Helper()
	ctx := t.Context()
	state, err := repository.Read(ctx, ref, fenceRevision)
	if err != nil {
		t.Fatal(err)
	}
	prior, err := executionplan.OpenBackingInstancePredecessor(fence.Inputs.PriorRuntime, state.Plan,
		ref.Executor.HostID, environmentpath.DefaultVolumeRoot)
	if err != nil {
		t.Fatal(err)
	}
	shutdown := ledger.PostgresFenceActionRequest{
		GrantRevision:   fenceRevision,
		Action:          ledger.PostgresFenceRequestShutdown,
		Target:          prior.Target,
		RestartDisabled: true,
		Storage:         change.PostgresStorageIdentity{Device: 1, Inode: 500},
	}
	observation := ledger.PostgresFencePresent{
		ContainerID:     prior.Target.ContainerID,
		Status:          "exited",
		RestartDisabled: true,
		StartedAt:       prior.Target.StartedAt,
		FinishedAt:      at,
		Storage:         shutdown.Storage,
	}
	receipt := ledger.PostgresFenceReceiptRequest{GrantRevision: fenceRevision, ObservedAt: at, Present: &observation}
	if _, err := repository.PreparePostgresFenceReceipt(ctx, ref, fenceRevision, receipt, at); err == nil {
		t.Fatal("enabled predecessor fence was accepted without its restart-disable admission")
	}
	if _, err := repository.PreparePostgresFenceAction(ctx, ref, fenceRevision, shutdown, at); err == nil {
		t.Fatal("enabled predecessor admitted shutdown before recording its restart-disable action")
	}
	disable := shutdown
	disable.Action, disable.RestartDisabled = ledger.PostgresFenceDisableRestart, false
	changed := disable
	changed.Target.ContainerID = strings.Repeat("e", 64)
	if _, err := repository.PreparePostgresFenceAction(ctx, ref, fenceRevision, changed, at); err == nil {
		t.Fatal("pending fence authorized disabling restart on a different container")
	}
	changed = disable
	changed.Storage = change.PostgresStorageIdentity{Device: candidate.DataDevice, Inode: candidate.DataInode}
	if _, err := repository.PreparePostgresFenceAction(ctx, ref, fenceRevision, changed, at); err == nil {
		t.Fatal("pending fence accepted predecessor storage shared with the candidate")
	}
	changed = disable
	changed.GrantRevision--
	if _, err := repository.PreparePostgresFenceAction(ctx, ref, fenceRevision, changed, at); err == nil {
		t.Fatal("pending fence accepted a stale grant revision")
	}
	first, err := repository.PreparePostgresFenceAction(ctx, ref, fenceRevision, disable, at)
	if err != nil || len(first.Change.Mutations) != 1 || first.ReplayRevision != 0 || !first.AdmittedAt.Equal(at) {
		t.Fatalf("first restart-disable admission = %#v, %v", first, err)
	}
	disabledRevision := commit(first.Change)
	if err := repository.ConfirmGrantReplay(ctx, first.Change.Conditions); err == nil {
		t.Fatal("a second first-admission transaction could dispatch the prior Docker action")
	}
	replayed, err := repository.PreparePostgresFenceAction(ctx, ref, disabledRevision, disable, at.Add(time.Second))
	if err != nil || len(replayed.Change.Mutations) != 0 || replayed.ReplayRevision != disabledRevision ||
		!replayed.AdmittedAt.Equal(at) {
		t.Fatalf("restart-disable replay lost the original admission: %#v, %v", replayed, err)
	}
	if err := repository.ConfirmGrantReplay(ctx, replayed.Change.Conditions); err != nil {
		t.Fatal(err)
	}
	changed = shutdown
	changed.Storage.Inode++
	if _, err := repository.PreparePostgresFenceAction(ctx, ref, disabledRevision, changed, at); err == nil {
		t.Fatal("shutdown admitted after the predecessor data directory changed")
	}
	changed = shutdown
	changed.RestartDisabled = false
	if _, err := repository.PreparePostgresFenceAction(ctx, ref, disabledRevision, changed, at); err == nil {
		t.Fatal("shutdown admitted without observing disabled restart after its first admission")
	}
	next, err := repository.PreparePostgresFenceAction(ctx, ref, disabledRevision, shutdown, at.Add(time.Second))
	if err != nil || len(next.Change.Mutations) != 1 || next.ReplayRevision != 0 ||
		!next.AdmittedAt.Equal(at.Add(time.Second)) {
		t.Fatalf("first shutdown admission = %#v, %v", next, err)
	}
	shutdownRevision := commit(next.Change)
	for _, admission := range []struct {
		request  ledger.PostgresFenceActionRequest
		revision int64
		at       time.Time
	}{{disable, disabledRevision, at}, {shutdown, shutdownRevision, at.Add(time.Second)}} {
		replayed, err := repository.PreparePostgresFenceAction(
			ctx,
			ref,
			shutdownRevision,
			admission.request,
			at.Add(2*time.Second),
		)
		if err != nil || len(replayed.Change.Mutations) != 0 || replayed.ReplayRevision != admission.revision ||
			!replayed.AdmittedAt.Equal(admission.at) {
			t.Fatalf("%s replay changed its first admission: %#v, %v", admission.request.Action, replayed, err)
		}
		if err := repository.ConfirmGrantReplay(ctx, replayed.Change.Conditions); err != nil {
			t.Fatal(err)
		}
	}
	fencedRevision := verifyPostgresFenceReceipt(
		t,
		repository,
		ref,
		receipt,
		shutdownRevision,
		at.Add(3*time.Second),
		commit,
	)
	verifyPostgresFinalDataAndStartWithInterruption(
		t,
		queue,
		repository,
		ref,
		fencedRevision,
		candidate,
		*state.Plan.RestoreArtifact,
		prior.ConsumerNetworkID,
		at.Add(5*time.Second),
		commit,
		interruptAfterStart,
		terminalStore...)
}

func verifyPostgresFenceReceipt(t *testing.T, repository *ledger.Repository, ref ledger.AttemptRef,
	request ledger.PostgresFenceReceiptRequest, revision int64, at time.Time, commit func(...workqueue.Change) int64,
) int64 {
	t.Helper()
	ctx := t.Context()
	request.ObservedAt = at
	request.Present.FinishedAt = at.Add(-time.Millisecond)
	for _, invalid := range []func(*ledger.PostgresFencePresent){
		func(proof *ledger.PostgresFencePresent) { proof.Status = "absent" },
		func(proof *ledger.PostgresFencePresent) { proof.ExitCode = 137 },
		func(proof *ledger.PostgresFencePresent) { proof.ContainerID = strings.Repeat("b", 64) },
		func(proof *ledger.PostgresFencePresent) { proof.StartedAt = proof.StartedAt.Add(time.Nanosecond) },
		func(proof *ledger.PostgresFencePresent) { proof.RestartDisabled = false },
	} {
		wrong, altered := request, *request.Present
		invalid(&altered)
		wrong.Present = &altered
		if _, err := repository.PreparePostgresFenceReceipt(ctx, ref, revision, wrong, at); err == nil {
			t.Fatalf("accepted unsafe predecessor proof %#v", altered)
		}
	}
	first, err := repository.PreparePostgresFenceReceipt(ctx, ref, revision, request, at)
	if err != nil || len(first.Change.Mutations) < 2 || first.ReplayRevision != 0 ||
		first.Receipt.Proof.Validate() != nil || first.Receipt.FinalCommit.ID != "" {
		t.Fatalf("clean predecessor fence observation did not produce its exact native receipt: %#v, %v", first, err)
	}
	originalRevision := commit(first.Change)
	replay, err := repository.PreparePostgresFenceReceipt(ctx, ref, originalRevision, request, at.Add(time.Second))
	if err != nil || replay.Receipt != first.Receipt || replay.ReplayRevision != originalRevision ||
		len(replay.Change.Mutations) != 0 {
		t.Fatalf("lost fence ACK did not replay its original receipt: %#v, %v", replay, err)
	}
	if err := repository.ConfirmGrantReplay(ctx, replay.Change.Conditions); err != nil {
		t.Fatal(err)
	}
	request.ObservedAt = request.ObservedAt.Add(time.Nanosecond)
	if _, err := repository.PreparePostgresFenceReceipt(ctx, ref, originalRevision, request, at.Add(time.Second)); err == nil {
		t.Fatal("changed replay replaced its first verified observation")
	}
	return originalRevision
}

func verifyPostgresFinalDataAndStart(
	t *testing.T,
	queue *workqueue.Repository,
	repository *ledger.Repository,
	ref ledger.AttemptRef,
	fencedRevision int64,
	candidate executionplan.DormantBackingCandidate,
	artifact workexecution.Input,
	consumerNetworkID string,
	at time.Time,
	commit func(...workqueue.Change) int64,
	terminalStore ...postgresRestoreTerminalFixture,
) {
	t.Helper()
	verifyPostgresFinalDataAndStartWithInterruption(t, queue, repository, ref, fencedRevision, candidate, artifact,
		consumerNetworkID, at, commit, false, terminalStore...)
}

func verifyPostgresFinalDataAndStartWithInterruption(
	t *testing.T,
	queue *workqueue.Repository,
	repository *ledger.Repository,
	ref ledger.AttemptRef,
	fencedRevision int64,
	candidate executionplan.DormantBackingCandidate,
	artifact workexecution.Input,
	consumerNetworkID string,
	at time.Time,
	commit func(...workqueue.Change) int64,
	interruptAfterStart bool,
	terminalStore ...postgresRestoreTerminalFixture,
) {
	t.Helper()
	ctx := t.Context()
	final, err := repository.PrepareInstanceGrant(ctx, ref, fencedRevision, 3, at)
	if err != nil || final.Effect.Step != change.VerifyFinalData {
		t.Fatalf("committed fence did not grant final-data verification: %#v, %v", final, err)
	}
	finalGrantRevision := commit(final.Change)
	early := ledger.PostgresCandidateStartRequest{GrantRevision: finalGrantRevision, Candidate: candidate}
	if _, err := repository.PreparePostgresCandidateStart(ctx, ref, finalGrantRevision, early, at); err == nil {
		t.Fatal("pending final-data verification authorized starting PostgreSQL")
	}
	request := ledger.PostgresFinalDataRequest{GrantRevision: finalGrantRevision, Candidate: candidate,
		ObservedAt: at.Add(time.Second), Artifact: artifact}
	bad := request
	bad.Candidate.DataInode++
	if _, err := repository.PreparePostgresFinalDataReceipt(ctx, ref, finalGrantRevision, bad, request.ObservedAt); err == nil {
		t.Fatal("final-data verification accepted a changed candidate data inode")
	}
	bad = request
	bad.Artifact.SHA256 = strings.Repeat("a", 64)
	if _, err := repository.PreparePostgresFinalDataReceipt(ctx, ref, finalGrantRevision, bad, request.ObservedAt); err == nil {
		t.Fatal("final-data verification accepted a different historical artifact")
	}
	verified, err := repository.PreparePostgresFinalDataReceipt(
		ctx,
		ref,
		finalGrantRevision,
		request,
		request.ObservedAt,
	)
	if err != nil || verified.Receipt.Proof.Validate() != nil ||
		verified.Receipt.FinalCommit != (workexecution.Input{}) ||
		verified.ReplayRevision != 0 ||
		len(verified.Change.Mutations) < 2 {
		t.Fatalf("exact final-data observation did not produce its fresh native receipt: %#v, %v", verified, err)
	}
	verifiedRevision := commit(verified.Change)
	enabled, err := repository.PrepareInstanceGrant(ctx, ref, verifiedRevision, 4, at.Add(2*time.Second))
	if err != nil || enabled.Effect.Step != change.EnableCandidate || enabled.Effect.After != verified.Receipt.Proof {
		t.Fatalf("verified final-data proof did not grant exact EnableCandidate: %#v, %v", enabled, err)
	}
	enableRevision := commit(enabled.Change)
	replay, err := repository.PreparePostgresFinalDataReceipt(ctx, ref, enableRevision, request, at.Add(3*time.Second))
	if err != nil || replay.Receipt != verified.Receipt || replay.ReplayRevision != verifiedRevision ||
		len(replay.Change.Mutations) != 0 {
		t.Fatalf(
			"final-data replay while enabling the candidate changed the original native receipt: %#v, %v",
			replay,
			err,
		)
	}
	start := ledger.PostgresCandidateStartRequest{GrantRevision: enableRevision, Candidate: candidate}
	wrong := start
	wrong.Candidate.ContainerID = strings.Repeat("b", 64)
	if _, err := repository.PreparePostgresCandidateStart(ctx, ref, enableRevision, wrong, at.Add(3*time.Second)); err == nil {
		t.Fatal("exact enable grant authorized a different candidate")
	}
	admitted, err := repository.PreparePostgresCandidateStart(ctx, ref, enableRevision, start, at.Add(3*time.Second))
	if err != nil || len(admitted.Change.Mutations) != 1 || admitted.ReplayRevision != 0 {
		t.Fatalf("failed to admit one exact candidate start: %#v, %v", admitted, err)
	}
	startRevision := commit(admitted.Change)
	if err := repository.ConfirmGrantReplay(ctx, admitted.Change.Conditions); err == nil {
		t.Fatal("a second first-admission transaction could start the candidate twice")
	}
	saved, err := repository.PreparePostgresCandidateStart(ctx, ref, startRevision, start, at.Add(4*time.Second))
	if err != nil || saved.ReplayRevision != startRevision || len(saved.Change.Mutations) != 0 {
		t.Fatalf("candidate start replay lost its original admission: %#v, %v", saved, err)
	}
	if err := repository.ConfirmGrantReplay(ctx, saved.Change.Conditions); err != nil {
		t.Fatal(err)
	}
	if interruptAfterStart {
		verifyPostgresInterruptedOriginalRecovery(
			t,
			repository,
			queue,
			ref,
			candidate,
			fencedRevision,
			verifiedRevision,
			enableRevision,
			startRevision,
			at.Add(5*time.Second),
			commit,
		)
		return
	}
	verifyPostgresStartedAndEndpoint(
		t,
		queue,
		repository,
		ref,
		enableRevision,
		startRevision,
		candidate,
		consumerNetworkID,
		at.Add(4*time.Second),
		commit,
		terminalStore...)
}

func verifyPostgresStartedAndEndpoint(
	t *testing.T,
	queue *workqueue.Repository,
	repository *ledger.Repository,
	ref ledger.AttemptRef,
	enableRevision, startRevision int64,
	candidate executionplan.DormantBackingCandidate,
	consumerNetworkID string,
	at time.Time,
	commit func(...workqueue.Change) int64,
	terminalStore ...postgresRestoreTerminalFixture,
) {
	t.Helper()
	ctx := t.Context()
	network, err := networkname.New(consumerNetworkID)
	if err != nil {
		t.Fatal(err)
	}
	started := executionplan.StartedBackingPostgresCandidate{
		Prepared:   candidate,
		StartedAt:  at.Add(-time.Millisecond),
		Network:    network,
		NetworkID:  strings.Repeat("b", 64),
		EndpointID: strings.Repeat("c", 64),
		Address:    "172.20.2.3",
	}
	request := ledger.PostgresCandidateEnabledRequest{GrantRevision: enableRevision, DispatchRevision: startRevision,
		Started: started, ObservedAt: at}
	if _, _, err := repository.ReadStartedPostgresAssignmentCandidate(ctx, ref, startRevision); err == nil {
		t.Fatal("assignment recovered a start observation using only committed dispatch")
	}
	if _, err := repository.PreparePostgresCandidateEnabled(ctx, ref, enableRevision, request, at); err == nil {
		t.Fatal("candidate start without committed dispatch produced a receipt")
	}
	wrong := request
	wrong.Started.StartedAt = at.Add(-2 * time.Second)
	if _, err := repository.PreparePostgresCandidateEnabled(ctx, ref, startRevision, wrong, at); err == nil {
		t.Fatal("observed process predating its dispatch produced a receipt")
	}
	wrong = request
	wrong.Started.Network, err = networkname.New(ids.New(ids.KindNetwork))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repository.PreparePostgresCandidateEnabled(ctx, ref, startRevision, wrong, at); err == nil {
		t.Fatal("valid process on the wrong logical consumer network produced a receipt")
	}
	enabled, err := repository.PreparePostgresCandidateEnabled(ctx, ref, startRevision, request, at)
	if err != nil || enabled.ReplayRevision != 0 || enabled.Receipt.Effect.Step != change.EnableCandidate ||
		enabled.Receipt.Proof.Validate() != nil {
		t.Fatalf("exact admitted PostgreSQL start did not produce its native receipt: %#v, %v", enabled, err)
	}
	enabledRevision := commit(enabled.Change)
	assigned, dispatchRevision, err := repository.ReadStartedPostgresAssignmentCandidate(ctx, ref, enabledRevision)
	if err != nil || assigned != started || dispatchRevision != startRevision {
		t.Fatalf("assignment lost its exact committed start and dispatch: %#v, %d, %v", assigned, dispatchRevision, err)
	}
	grant, err := repository.PrepareInstanceGrant(ctx, ref, enabledRevision, 5, at.Add(time.Second))
	if err != nil || grant.Effect.Step != change.SwitchEndpoint || grant.Effect.After != enabled.Receipt.Proof {
		t.Fatalf("accepted PostgreSQL start did not grant Direct endpoint observation: %#v, %v", grant, err)
	}
	grantRevision := commit(grant.Change)
	again, err := repository.PreparePostgresCandidateEnabled(ctx, ref, grantRevision, request, at.Add(time.Second))
	if err != nil || again.ReplayRevision != enabledRevision || again.Receipt != enabled.Receipt ||
		len(again.Change.Mutations) != 0 {
		t.Fatalf("start observation did not replay the same receipt: %#v, %v", again, err)
	}
	if _, _, err := repository.ReadVerifiedPostgresEndpoint(ctx, ref, grantRevision); err == nil {
		t.Fatal("serving reader accepted an endpoint grant without its observation")
	}
	observed := ledger.PostgresEndpointObservedRequest{
		GrantRevision: grantRevision,
		Started:       started,
		ObservedAt:    at.Add(2 * time.Second),
	}
	foreign := observed
	foreign.Started.Address = "172.20.2.4"
	if _, err := repository.PreparePostgresEndpointObserved(ctx, ref, grantRevision, foreign, observed.ObservedAt); err == nil {
		t.Fatal("Direct endpoint observation accepted a changed candidate address")
	}
	endpoint, err := repository.PreparePostgresEndpointObserved(ctx, ref, grantRevision, observed, observed.ObservedAt)
	if err != nil || endpoint.Receipt.Effect.Step != change.SwitchEndpoint ||
		endpoint.Receipt.ObservedEndpointEpoch != 0 ||
		endpoint.Receipt.Proof.Validate() != nil {
		t.Fatalf("exact Direct endpoint observation did not produce a native receipt: %#v, %v", endpoint, err)
	}
	endpointRevision := commit(endpoint.Change)
	replay, err := repository.PreparePostgresEndpointObserved(
		ctx,
		ref,
		endpointRevision,
		observed,
		observed.ObservedAt.Add(time.Second),
	)
	if err != nil || replay.Receipt != endpoint.Receipt || replay.ReplayRevision != endpointRevision ||
		len(replay.Change.Mutations) != 0 {
		t.Fatalf("Direct endpoint observation did not replay its original receipt: %#v, %v", replay, err)
	}
	readback, guards, err := repository.ReadVerifiedPostgresEndpoint(ctx, ref, endpointRevision)
	if err != nil || readback != started || len(guards) == 0 {
		t.Fatalf("serving reader lost the committed Direct endpoint: %#v, %v", readback, err)
	}
	verifyPostgresServingReceipt(
		t,
		queue,
		repository,
		ref,
		endpointRevision,
		started,
		observed.ObservedAt.Add(2*time.Second),
		commit,
		terminalStore...)
}
