package backingchange

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"maps"
	"net/netip"
	"path"
	"strings"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/postgrescandidateaccess"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingpostgresruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/services"
	"google.golang.org/protobuf/proto"
)

func postgresReplicationDirectEndpointTestNetwork(plan change.Plan) string {
	at, _ := ids.Timestamp(ids.KindPlan, plan.ID)
	return ids.DeriveAt(ids.KindNetwork, at, plan.ID, "direct-consumer")
}

func capturePostgresReplicationDirectEndpointRuntime(t *testing.T, plan *change.Plan) []byte {
	t.Helper()
	runtime := directPostgresReplicationRuntimeInputFixture(*plan)
	service := runtime.GetCompose().GetServices()[0]
	oldImage := service.GetImageReference()
	selectedDigest := strings.Repeat("a", 64)
	service.ImageChildDigest = bytes.Repeat([]byte{0xaa}, 32)
	service.ImageConfigDigest = bytes.Repeat([]byte{0x66}, 32)
	service.ImageReference = service.GetImageRepository() + "@sha256:" + selectedDigest
	runtime.ImageReference = service.GetImageRepository() + ":16.13-alpine@sha256:" + selectedDigest
	runtime.LocalImageIdSha256 = bytes.Clone(service.ImageConfigDigest)
	for _, label := range service.GetExpectedLabels() {
		switch label.GetKey() {
		case "com.groundplane.image-child-digest":
			label.Value = "sha256:" + selectedDigest
		case "com.groundplane.image-config-digest":
			label.Value = "sha256:" + hex.EncodeToString(service.GetImageConfigDigest())
		}
	}
	compose := runtime.GetCompose()
	directory, err := environmentpath.Derive(environmentpath.DefaultVolumeRoot, environmentpath.Scope{
		ProjectKind: environmentpath.ProjectKindBacking, ProjectID: plan.BackingProject, EnvironmentID: plan.Environment,
	})
	if err != nil {
		t.Fatal(err)
	}
	compose.AuthorizedVolumeDir = directory
	volumeKey := "db-" + strings.ToLower(plan.CandidateVolume)
	oldName := service.ComposeName
	service.ComposeName = "instance-" + volumeKey
	compose.Volumes[0].ComposeName = volumeKey
	network, err := networkname.New(postgresReplicationDirectEndpointTestNetwork(*plan))
	if err != nil {
		t.Fatal(err)
	}
	body := strings.Replace(string(compose.GetCanonicalYaml()), oldImage, service.GetImageReference(), 1)
	body = strings.Replace(body, "  "+oldName+":", "  "+service.ComposeName+":", 1)
	body = strings.Replace(body, "source: data,", "source: "+volumeKey+",", 1)
	body = strings.Replace(body, "  data:", "  "+volumeKey+":", 1)
	body = strings.Replace(
		body,
		"    volumes:\n",
		fmt.Sprintf("    networks:\n      backing:\n        aliases: [%s]\n    volumes:\n",
			backingendpoint.New(plan.Service)),
		1,
	)
	body = strings.Replace(
		body,
		", driver: local}",
		fmt.Sprintf(", driver: local, driver_opts: {type: none, o: bind, device: %s}}",
			path.Join(compose.GetAuthorizedVolumeDir(), volumeKey)),
		1,
	)
	body += fmt.Sprintf("networks:\n  backing:\n    name: %s\n    external: true\n", network)
	compose.CanonicalYaml = []byte(body)
	digest := sha256.Sum256(compose.GetCanonicalYaml())
	compose.YamlSha256 = digest[:]
	encoded, candidate, err := executionplan.CaptureBackingInstanceRuntime(ids.New(ids.KindPlan), *plan, runtime)
	if err != nil {
		t.Fatal(err)
	}
	plan.CandidateInput = candidate
	return encoded
}

func verifyPostgresReplicationDirectEndpoint(t *testing.T, store *mvccStore, repository *Repository, ref AttemptRef,
	started PreparedPostgresReplicationServingStarted, enabled change.Receipt, at time.Time,
) {
	t.Helper()
	ctx := t.Context()
	prepare := func() PreparedGrant {
		t.Helper()
		grant, err := repository.PreparePostgresReplicationDirectEndpointGrant(ctx, ref, store.revision, at)
		if err != nil || grant.Effect.Step != change.SwitchEndpoint || grant.Effect.Target != enabled.Observed ||
			grant.Effect.After != enabled.Proof || grant.ReplayRevision != 0 {
			t.Fatalf("Direct endpoint grant did not bind the exact serving generation: %v", err)
		}
		return grant
	}
	grant, duplicate := prepare(), prepare()
	raced := &mvccStore{records: maps.Clone(store.records), revision: store.revision}
	putRollbackJoined(t, raced, postgresReplicationRuntimeInputKey(ref.WorkID), []byte("changed reviewed runtime"))
	if result, err := raced.Transact(ctx, grant.Change.Conditions, grant.Change.Mutations); err != nil ||
		result.Succeeded {
		t.Fatalf("modified reviewed runtime raced endpoint grant: %+v %v", result, err)
	}
	grantRevision := store.commit(t, grant.Change)
	markFixtureFirstVersion(store, GrantKey(ref.WorkID, 5))
	verifyRecoveredOrdinaryDirectEndpointGrant(t, store, ref, started.Observation, grantRevision, at)
	if result, err := store.Transact(ctx, duplicate.Change.Conditions, duplicate.Change.Mutations); err != nil ||
		result.Succeeded {
		t.Fatalf("Direct endpoint grant committed twice: %+v %v", result, err)
	}
	readAt := at.Add(time.Second)
	replay, err := repository.PreparePostgresReplicationDirectEndpointGrant(ctx, ref, store.revision, readAt)
	if err != nil || replay.ReplayRevision != grantRevision || replay.Effect != grant.Effect ||
		len(replay.Change.Mutations) != 0 {
		t.Fatalf("exact Direct endpoint grant did not reopen: %v", err)
	}
	if _, err := repository.PreparePostgresReplicationDirectEndpoint(ctx, ref, store.revision, grantRevision, nil, readAt); err == nil {
		t.Fatal("lookup inferred a Direct readback before receipt")
	}
	loaded, err := repository.load(ctx, ref, store.revision)
	if err != nil {
		t.Fatal(err)
	}
	request := executionplan.PostgresReplicationDirectEndpointObservation{
		StableAlias: backingendpoint.New(loaded.state.Plan.Service),
		Serving:     started.Observation,
	}
	request.Serving.ObservedAt = readAt
	for _, mutate := range []func(*executionplan.PostgresReplicationDirectEndpointObservation){
		func(proof *executionplan.PostgresReplicationDirectEndpointObservation) {
			proof.StableAlias = backingendpoint.New(ids.New(ids.KindService))
		},
		func(proof *executionplan.PostgresReplicationDirectEndpointObservation) {
			proof.Serving.EndpointID = strings.Repeat("1", 64)
		},
		func(proof *executionplan.PostgresReplicationDirectEndpointObservation) {
			proof.Serving.Address = netip.MustParseAddr("10.77.25.4")
		},
		func(proof *executionplan.PostgresReplicationDirectEndpointObservation) {
			proof.Serving.Identity.FlushLSN = "0/1"
		},
		func(proof *executionplan.PostgresReplicationDirectEndpointObservation) {
			proof.Serving.ObservedAt = at.Add(-time.Millisecond)
		},
	} {
		foreign := request
		mutate(&foreign)
		if _, err := repository.PreparePostgresReplicationDirectEndpoint(ctx, ref, store.revision, grantRevision, &foreign, readAt); err == nil {
			t.Fatal("foreign attachment, alias or PostgreSQL lineage was credited")
		}
	}
	prepared, err := repository.PreparePostgresReplicationDirectEndpoint(
		ctx,
		ref,
		store.revision,
		grantRevision,
		&request,
		readAt,
	)
	proof, proofErr := request.Reference(grant.Effect)
	if err != nil || proofErr != nil || prepared.Receipt.Proof != proof ||
		prepared.Receipt.Observed != enabled.Observed ||
		prepared.Observation != request ||
		prepared.ReplayRevision != 0 {
		t.Fatalf("exact Direct endpoint readback did not prepare a native receipt: %v", err)
	}
	receiptRevision := store.commit(t, prepared.Change)
	markFixtureFirstVersion(store, ReceiptKey(ref.WorkID, 5))
	markFixtureFirstVersion(store, postgresReplicationDirectEndpointKey(ref.WorkID))
	finalAt := readAt.Add(time.Second)
	final, err := repository.PreparePostgresReplicationVerifyServingGrant(ctx, ref, store.revision, finalAt)
	if err != nil || final.Effect.After != prepared.Receipt.Proof || final.Effect.Target != enabled.Observed {
		t.Fatalf("VerifyServing did not name the verified Direct endpoint: %v", err)
	}
	for _, key := range []string{postgresReplicationDirectEndpointKey(ref.WorkID), ReceiptKey(ref.WorkID, 5), GrantKey(ref.WorkID, 5),
		PostgresReplicationConsumerAccessKey(ref.WorkID)} {
		drifted := &mvccStore{records: maps.Clone(store.records), revision: store.revision}
		putRollbackJoined(t, drifted, key, []byte("changed accepted Direct endpoint authority"))
		if result, err := drifted.Transact(ctx, final.Change.Conditions, final.Change.Mutations); err != nil ||
			result.Succeeded {
			t.Fatalf("serving grant ignored changed endpoint authority %s: %+v %v", key, result, err)
		}
		driftedRepository, err := NewRepository(drifted)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := driftedRepository.PreparePostgresReplicationVerifyServingGrant(ctx, ref, drifted.revision, finalAt); err == nil {
			t.Fatalf("serving grant accepted a substituted endpoint authority %s", key)
		}
	}
	finalRevision := store.commit(t, final.Change)
	reopened, err := repository.PreparePostgresReplicationVerifyServingGrant(ctx, ref, store.revision, finalAt)
	if err != nil || reopened.ReplayRevision != finalRevision || reopened.Effect != final.Effect ||
		len(reopened.Change.Mutations) != 0 {
		t.Fatalf("exact VerifyServing grant did not reopen: %v", err)
	}
	serving := started.Observation
	health := executionplan.PostgresServingObservation{
		Candidate: executionplan.StartedBackingPostgresCandidate{
			Prepared:   started.Grant.Created.Candidate,
			StartedAt:  serving.StartedAt,
			Network:    serving.Network,
			NetworkID:  serving.NetworkID,
			EndpointID: serving.EndpointID,
			Address:    serving.Address.String(),
		},
		ServerVersion: "16.13", PostmasterStartedAt: serving.StartedAt, ObservedAt: finalAt,
	}
	accessRequest := postgrescandidateaccess.ServingRequest{
		GrantRevision: finalRevision,
		EndpointProof: prepared.Receipt.Proof,
		Observation:   health,
	}
	authority, err := repository.PreparePostgresServingCredentials(ctx, ref, store.revision, accessRequest, finalAt)
	access := authority.Candidate.Access
	if err != nil || len(access.Consumers) != 0 || len(access.Credentials) != 0 ||
		access.GrantRevision != finalRevision ||
		access.Effect != final.Effect ||
		authority.Candidate.Plan.Operation != change.ChangeRuntime ||
		authority.Candidate.Plan.Consumers != loaded.state.Plan.Consumers {
		t.Fatalf("zero-consumer runtime change did not reopen its exact serving access grant: %v", err)
	}
	for _, alter := range []func(*postgrescandidateaccess.ServingRequest){
		func(foreign *postgrescandidateaccess.ServingRequest) { foreign.GrantRevision = grantRevision },
		func(foreign *postgrescandidateaccess.ServingRequest) { foreign.EndpointProof = enabled.Proof },
		func(foreign *postgrescandidateaccess.ServingRequest) {
			foreign.Observation.Candidate.EndpointID = strings.Repeat("3", 64)
		},
	} {
		foreign := accessRequest
		alter(&foreign)
		if _, err := repository.PreparePostgresServingCredentials(ctx, ref, store.revision, foreign, finalAt); err == nil {
			t.Fatal("foreign grant, proof or serving process selected consumer credentials")
		}
	}
	lookup, err := repository.PreparePostgresReplicationDirectEndpoint(
		ctx,
		ref,
		store.revision,
		grantRevision,
		nil,
		readAt.Add(time.Second),
	)
	if err != nil || lookup.ReplayRevision != receiptRevision || len(lookup.Change.Mutations) != 0 ||
		lookup.Observation != request || lookup.Receipt != prepared.Receipt {
		t.Fatalf("committed Direct readback did not reopen: %v", err)
	}
	foreign := request
	foreign.Serving.ObservedAt = readAt.Add(time.Second)
	if _, err := repository.PreparePostgresReplicationDirectEndpoint(ctx, ref, store.revision, grantRevision, &foreign, readAt.Add(time.Second)); err == nil {
		t.Fatal("a later readback replaced accepted Direct endpoint history")
	}
	servingRequest := PostgresServingRequest{GrantRevision: finalRevision, Observation: health}
	settled, err := repository.PreparePostgresServingReceipt(ctx, ref, store.revision, servingRequest, finalAt)
	if err != nil || settled.Receipt.Effect != final.Effect || settled.Receipt.Observed != enabled.Observed ||
		settled.Receipt.Proof.Validate() != nil {
		t.Fatalf("exact VerifyServing observation did not settle the runtime change checkpoint: %v", err)
	}
	forged := servingRequest
	forged.Observation.Candidate.EndpointID = strings.Repeat("3", 64)
	if _, err := repository.PreparePostgresServingReceipt(ctx, ref, store.revision, forged, finalAt); err == nil {
		t.Fatal("foreign process advanced serving checkpoint")
	}
	drifted := &mvccStore{records: maps.Clone(store.records), revision: store.revision}
	putRollbackJoined(t, drifted, PostgresReplicationConsumerAccessKey(ref.WorkID), []byte("changed consumer closure"))
	if result, err := drifted.Transact(ctx, settled.Change.Conditions, settled.Change.Mutations); err != nil ||
		result.Succeeded {
		t.Fatalf("changed consumer closure raced VerifyServing receipt: %+v %v", result, err)
	}
	finalReceiptRevision := store.commit(t, settled.Change)
	markFixtureFirstVersion(store, ReceiptKey(ref.WorkID, 6))
	markFixtureFirstVersion(store, GrantKey(ref.WorkID, 6))
	markFixtureFirstVersion(store, postgresReplicationVerifiedServingKey(ref.WorkID))
	retry, err := repository.PreparePostgresServingReceipt(
		ctx,
		ref,
		store.revision,
		servingRequest,
		finalAt.Add(time.Second),
	)
	if err != nil || retry.ReplayRevision != finalReceiptRevision || retry.Receipt != settled.Receipt ||
		len(retry.Change.Mutations) != 0 {
		t.Fatalf("exact VerifyServing reply did not reopen: %v", err)
	}
	forged = servingRequest
	forged.Observation.ObservedAt = finalAt.Add(time.Second)
	if _, err := repository.PreparePostgresServingReceipt(ctx, ref, store.revision, forged, forged.Observation.ObservedAt); err == nil {
		t.Fatal("a second observation rewrote the committed serving receipt")
	}
	verifyPostgresReplicationOriginalRetirement(
		t,
		store,
		repository,
		ref,
		finalReceiptRevision,
		finalAt.Add(time.Second),
	)
}

func verifyPostgresReplicationOriginalRetirement(t *testing.T, store *mvccStore, repository *Repository, ref AttemptRef,
	servingRevision int64, at time.Time,
) {
	t.Helper()
	ctx := t.Context()
	open, err := repository.PreparePostgresReplicationOriginalRetirement(
		ctx,
		ref,
		store.revision,
		servingRevision,
		true,
		at,
	)
	if err != nil || !open.Absent || len(open.Change.Mutations) != 0 {
		t.Fatalf("lookup admitted an original stop: %v", err)
	}
	first, err := repository.PreparePostgresReplicationOriginalRetirement(
		ctx,
		ref,
		store.revision,
		servingRevision,
		false,
		at,
	)
	if err != nil || first.Absent || first.Grant.Basis.ServingRevision != servingRevision ||
		!first.Grant.Basis.Fence.RestartDisabled || len(first.Change.Mutations) != 1 {
		t.Fatalf("exact retirement grant missing after verified serving: %v", err)
	}
	drifted := &mvccStore{records: maps.Clone(store.records), revision: store.revision}
	putRollbackJoined(
		t,
		drifted,
		postgresReplicationWriterFenceObservationKey(ref.WorkID),
		[]byte("changed original fence"),
	)
	if result, err := drifted.Transact(ctx, first.Change.Conditions, first.Change.Mutations); err != nil ||
		result.Succeeded {
		t.Fatalf("changed original fence raced retirement grant: %+v %v", result, err)
	}
	grantRevision := store.commit(t, first.Change)
	markFixtureFirstVersion(store, postgresReplicationOriginalRetirementKey(ref.WorkID))
	t.Run("replacement reads inherited original retirement", func(t *testing.T) {
		verifyRecoveredOrdinaryPostgresRetirement(t, store, ref, servingRevision, grantRevision)
	})
	now := at.Add(2 * time.Second)
	replay, err := repository.PreparePostgresReplicationOriginalRetirement(
		ctx,
		ref,
		store.revision,
		servingRevision,
		false,
		now,
	)
	if err != nil || replay.Grant.Revision != grantRevision || !replay.Grant.Replay ||
		len(replay.Change.Mutations) != 0 {
		t.Fatalf("retirement was dispatched again: %v", err)
	}
	if _, err := repository.PreparePostgresReplicationOriginalRetired(ctx, ref, store.revision, servingRevision, grantRevision, nil, now); err == nil {
		t.Fatal("looked up a successful retirement without a report")
	}
	source := replay.Grant.Basis.Fence.Intent.Original
	retired := executionplan.PostgresReplicationOriginalRetired{
		GrantRevision: grantRevision,
		ContainerID:   source.Target.ContainerID,
		Storage:       source.Storage,
		StartedAt:     source.Target.StartedAt,
		FinishedAt:    at.Add(time.Second),
		ObservedAt:    now,
		ExitedCleanly: true,
		RestartPolicy: change.RestartPolicy{Name: "no"},
	}
	for _, alter := range []func(*executionplan.PostgresReplicationOriginalRetired){
		func(report *executionplan.PostgresReplicationOriginalRetired) {
			report.RestartPolicy.Name = "unless-stopped"
		},
		func(report *executionplan.PostgresReplicationOriginalRetired) { report.Storage.Inode++ },
		func(report *executionplan.PostgresReplicationOriginalRetired) {
			report.FinishedAt = at.Add(-time.Millisecond)
		},
		func(report *executionplan.PostgresReplicationOriginalRetired) { report.ExitedCleanly = false },
	} {
		foreign := retired
		alter(&foreign)
		if _, err := repository.PreparePostgresReplicationOriginalRetired(ctx, ref, store.revision, servingRevision, grantRevision, &foreign, now); err == nil {
			t.Fatal("unsafe or unrelated stop was credited")
		}
	}
	stored, err := repository.PreparePostgresReplicationOriginalRetired(
		ctx,
		ref,
		store.revision,
		servingRevision,
		grantRevision,
		&retired,
		now,
	)
	if err != nil || stored.Evidence.Validate() != nil {
		t.Fatalf("clean source stop was not accepted: %v", err)
	}
	receiptRevision := store.commit(t, stored.Change)
	markFixtureFirstVersion(store, postgresReplicationOriginalRetiredKey(ref.WorkID))
	saved, err := repository.PreparePostgresReplicationOriginalRetired(
		ctx,
		ref,
		store.revision,
		servingRevision,
		grantRevision,
		nil,
		now,
	)
	if err != nil || saved.Observation != retired || saved.Evidence != stored.Evidence ||
		saved.ReplayRevision != receiptRevision || len(saved.Change.Mutations) != 0 {
		t.Fatalf("exact retired source receipt did not reopen: %v", err)
	}
	verifyPostgresReplicationReplacementRestart(
		t,
		store,
		repository,
		ref,
		servingRevision,
		grantRevision,
		receiptRevision,
		now.Add(time.Second),
	)
}

func verifyPostgresReplicationReplacementRestart(t *testing.T, store *mvccStore, repository *Repository, ref AttemptRef,
	servingRevision, retirementRevision, retiredRevision int64, at time.Time,
) {
	t.Helper()
	ctx := t.Context()
	open, err := repository.PreparePostgresReplicationReplacementRestart(ctx, ref, store.revision, servingRevision,
		retirementRevision, retiredRevision, true, at)
	if err != nil || !open.Absent || len(open.Change.Mutations) != 0 {
		t.Fatalf("lookup admitted a policy update: %v", err)
	}
	first, err := repository.PreparePostgresReplicationReplacementRestart(ctx, ref, store.revision, servingRevision,
		retirementRevision, retiredRevision, false, at)
	if err != nil || first.Absent || first.Grant.OriginalRetiredRevision != retiredRevision ||
		first.Grant.Policy != (change.RestartPolicy{Name: "unless-stopped"}) || len(first.Change.Mutations) != 1 {
		t.Fatalf("exact replacement policy grant missing: %v", err)
	}
	if _, err := repository.PreparePostgresReplicationReplacementRestart(ctx, ref, store.revision, servingRevision,
		retirementRevision, retiredRevision+1, false, at); err == nil {
		t.Fatal("foreign retirement proof authorized a restart policy change")
	}
	drifted := &mvccStore{records: maps.Clone(store.records), revision: store.revision}
	putRollbackJoined(
		t,
		drifted,
		postgresReplicationOriginalRetiredKey(ref.WorkID),
		[]byte("changed original retirement"),
	)
	if result, err := drifted.Transact(ctx, first.Change.Conditions, first.Change.Mutations); err != nil ||
		result.Succeeded {
		t.Fatalf("changed original retirement raced candidate policy grant: %+v %v", result, err)
	}
	grantRevision := store.commit(t, first.Change)
	markFixtureFirstVersion(store, postgresReplicationReplacementRestartKey(ref.WorkID))
	t.Run("replacement reads inherited restart policy", func(t *testing.T) {
		verifyRecoveredOrdinaryPostgresRestart(t, store, ref, retiredRevision, grantRevision)
	})
	now := at.Add(time.Second)
	replay, err := repository.PreparePostgresReplicationReplacementRestart(ctx, ref, store.revision, servingRevision,
		retirementRevision, retiredRevision, false, now)
	if err != nil || replay.Grant.Revision != grantRevision || !replay.Grant.Replay ||
		len(replay.Change.Mutations) != 0 {
		t.Fatalf("replacement policy grant dispatched again: %v", err)
	}
	if _, err := repository.PreparePostgresReplicationReplacementRestarted(ctx, ref, store.revision, servingRevision,
		retirementRevision, retiredRevision, grantRevision, nil, now); err == nil {
		t.Fatal("looked up a successful replacement policy without readback")
	}
	restarted := executionplan.PostgresReplicationReplacementRestarted{GrantRevision: grantRevision,
		Serving: replay.Grant.OriginalGrant.Basis.Serving, Policy: replay.Grant.Policy}
	restarted.Serving.ObservedAt = now
	for _, alter := range []func(*executionplan.PostgresReplicationReplacementRestarted){
		func(report *executionplan.PostgresReplicationReplacementRestarted) { report.Policy.Name = "always" },
		func(report *executionplan.PostgresReplicationReplacementRestarted) {
			report.Serving.Candidate.Prepared.DataInode++
		},
		func(report *executionplan.PostgresReplicationReplacementRestarted) {
			report.Serving.PostmasterStartedAt = report.Serving.PostmasterStartedAt.Add(time.Millisecond)
		},
	} {
		foreign := restarted
		alter(&foreign)
		if _, err := repository.PreparePostgresReplicationReplacementRestarted(ctx, ref, store.revision, servingRevision,
			retirementRevision, retiredRevision, grantRevision, &foreign, now); err == nil {
			t.Fatal("changed process, inode or restart policy was credited")
		}
	}
	stored, err := repository.PreparePostgresReplicationReplacementRestarted(ctx, ref, store.revision, servingRevision,
		retirementRevision, retiredRevision, grantRevision, &restarted, now)
	if err != nil || stored.Evidence.Validate() != nil {
		t.Fatalf("replacement restart policy was not recorded: %v", err)
	}
	resultRevision := store.commit(t, stored.Change)
	markFixtureFirstVersion(store, postgresReplicationReplacementRestartedKey(ref.WorkID))
	verifyInterruptedPostgresReplicationRestart(
		t,
		store,
		ref,
		servingRevision,
		grantRevision,
		resultRevision,
		stored.Evidence,
		now.Add(2*time.Hour),
	)
	saved, err := repository.PreparePostgresReplicationReplacementRestarted(ctx, ref, store.revision, servingRevision,
		retirementRevision, retiredRevision, grantRevision, nil, now)
	if err != nil || saved.Observation != restarted || saved.Evidence != stored.Evidence ||
		saved.ReplayRevision != resultRevision || len(saved.Change.Mutations) != 0 {
		t.Fatalf("exact replacement restart receipt did not reopen: %v", err)
	}
	view, err := repository.work.ReadResume(ctx, ref.TaskID, ref.WorkID, ref.AttemptID, ref.Executor)
	if err != nil {
		t.Fatal(err)
	}
	runtime, err := repository.ReadPostgresReplicationSettlementRuntime(ctx, view, stored.Evidence, now)
	if err != nil || runtime.Runtime.GetCompose().GetArtifactId() != restarted.Serving.Candidate.Prepared.ArtifactID ||
		runtime.Restart != restarted || runtime.RestartRev != resultRevision || runtime.Managed != nil {
		t.Fatalf("publication could not reopen the exact approved replacement runtime: %v", err)
	}
	if _, err := repository.ReadPostgresReplicationSettlementRuntime(ctx, view, replay.Grant.OriginalRetiredProof, now); err == nil {
		t.Fatal("original stop evidence alone could publish the replacement")
	}
	terminalTime := now.Add(time.Second)
	_, terminal, err := workexecution.Finish(
		view.Work.Item.Item,
		view.Attempt.Attempt,
		workexecution.Completion{
			Outcome:        workexecution.Succeeded,
			Evidence:       stored.Evidence,
			EffectsSettled: true,
		},
		terminalTime,
	)
	if err != nil {
		t.Fatal(err)
	}
	snapshot, err := repository.Read(ctx, ref, view.Work.ReadRevision)
	if err != nil {
		t.Fatal(err)
	}
	artifact, err := (proto.MarshalOptions{Deterministic: true}).Marshal(runtime.Runtime.GetCompose())
	if err != nil {
		t.Fatal(err)
	}
	published, err := environmentprojection.NewBackingPostgresRuntimeChangeReceipt(artifact, strings.Repeat("a", 64),
		terminal, *view.Checkpoint.Record, environmentprojection.BackingPostgresRuntimeChangeReceipt{
			Plan: snapshot.Plan, Cutover: snapshot.Cutover, RestartGrant: runtime.RestartGrant, Restarted: runtime.Restart,
			TaskCreatedAt: runtime.TaskCreatedAt, VerifyServingGrantRevision: runtime.VerifyServingGrantRevision,
			AccessProofRevision: runtime.AccessProofRevision, ImageReference: runtime.Runtime.ImageReference, Files: runtime.Runtime.Files,
		})
	if err != nil {
		t.Fatalf("the exact committed runtime receipts could not produce applied authority: %v", err)
	}
	compiled := environmentprojection.EnvironmentComposeProjection{EnvironmentID: snapshot.Plan.Environment,
		ComposeArtifact: artifact, RenderGeneration: published.RenderGeneration, BackingRuntime: published,
		DesiredServices: []services.EnvironmentServiceProjection{{EnvironmentID: snapshot.Plan.Environment,
			BackingNetworkID: runtime.RestartGrant.OriginalGrant.Basis.Fence.Intent.Binding.Serving.Network,
			Desired: core.Service{
				ID:             snapshot.Plan.Service,
				Adapter:        "postgres",
				AdapterVersion: "16",
				Restart:        "unless-stopped",
			}}}}
	current, err := backingpostgresruntime.FromRuntimeChange(compiled)
	if err != nil || current.LocalImageID != runtime.Restart.Serving.Candidate.Prepared.LocalImageID {
		t.Fatalf("the standard PostgreSQL reader could not select the verified replacement: %v", err)
	}
	compiled.DesiredServices[0].Desired.Restart = "no"
	if _, err := backingpostgresruntime.FromRuntimeChange(compiled); err == nil {
		t.Fatal("temporary staging restart policy became the serving desired policy")
	}
}
