package backingchange

import (
	"encoding/hex"
	"encoding/json"
	"maps"
	"net/netip"
	"slices"
	"strings"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func TestManagedPostgresDormantCandidateAdmissionBindsCheckpointAndReplaysReadOnly(t *testing.T) {
	ctx := t.Context()
	store, repository, ref, now := nativeCutoverFixtureWithPublication(t,
		func(at time.Time, plan *change.Plan) func(workexecution.Task, workexecution.Item) (workqueue.Change, error) {
			original := testInput("8")
			plan.PriorRuntime, plan.PriorAbsence = &original, nil
			return func(_ workexecution.Task, item workexecution.Item) (workqueue.Change, error) {
				authority := managedPostgresDormantCandidateTestAuthority(t, *plan, item, at)
				reference, err := CaptureManagedEndpointAuthority(*plan, authority)
				if err != nil {
					return workqueue.Change{}, err
				}
				return PrepareManagedEndpointPublication(item, *plan, authority, reference)
			}
		})
	markFixtureFirstVersion(store, managedEndpointAuthorityKey(ref.WorkID))
	grant, err := repository.PrepareGrant(ctx, ref, store.revision, 1, now)
	if err != nil {
		t.Fatal(err)
	}
	grantRevision := store.commit(t, grant.Change)
	authority, reference, err := repository.ReadManagedEndpointAssignment(ctx, ref, store.revision)
	if err != nil {
		t.Fatal(err)
	}
	sealed, err := authority.Transition.Seal()
	if err != nil {
		t.Fatal(err)
	}
	digest := sealed.BeforeDigest()
	recovered := executionplan.PostgresRecoveryObservation{
		ContainerID: strings.Repeat("3", 64), StartedAt: now.Add(time.Second), ServerVersion: "16.2",
		ImageID: [32]byte{4}, CatalogSHA256: [32]byte{3}, PayloadDevice: 5, PayloadInode: 6, DataInode: 7,
	}
	stopped := executionplan.PostgresShutdownObservation{
		ContainerID:   recovered.ContainerID,
		StartedAt:     recovered.StartedAt,
		FinishedAt:    now.Add(2 * time.Second),
		ControlSHA256: [32]byte{2},
	}
	approvedAt := now.Add(4 * time.Second)
	proof := change.ManagedPostgresDormantCandidatePreflight{
		Plan: authority.Plan, Authority: reference, Storage: change.PostgresStorageIdentity{Device: 5, Inode: 7},
		Address: change.ManagedPostgresCandidateAddressObservation{
			ProxyContainerID: authority.Proxy.ContainerID, ProxyStartedAt: authority.Proxy.StartedAt,
			UpstreamDockerID: authority.UpstreamNetwork.DockerID, UpstreamSubnet: netip.MustParsePrefix("10.91.2.0/29"),
			CandidateIP: authority.Transition.After.Upstream, ServingEpoch: authority.Transition.Before.Generation,
			ConfigSHA256: hex.EncodeToString(digest[:]), ObservedAt: now.Add(3 * time.Second),
		},
	}
	prepare := func(value *change.ManagedPostgresDormantCandidatePreflight, at time.Time) (
		PreparedManagedPostgresDormantCandidate, error,
	) {
		revision := store.revision
		loaded, err := repository.load(ctx, ref, revision)
		if err != nil {
			return PreparedManagedPostgresDormantCandidate{}, err
		}
		current, err := repository.PrepareGrant(ctx, ref, revision, 1, at)
		if err != nil {
			return PreparedManagedPostgresDormantCandidate{}, err
		}
		_, _, guard, err := repository.loadManagedEndpointAuthority(ctx, ref, revision, loaded)
		if err != nil {
			return PreparedManagedPostgresDormantCandidate{}, err
		}
		return repository.prepareManagedPostgresDormantCandidate(
			ctx,
			loaded,
			ref,
			revision,
			current,
			authority,
			reference,
			guard,
			recovered.ImageID,
			value,
			at,
		)
	}
	writeFixtureCheckpoint := func(key string, value any) int64 {
		t.Helper()
		wire, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		revision := store.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{
			Type: keyvalue.MutationPut, Key: key, Value: wire,
		}}})
		markFixtureFirstVersion(store, key)
		return revision
	}
	recoveryRevision := writeFixtureCheckpoint(CandidateLaunchKey(ref.WorkID)+"/postgres-recovery", recovered)
	if _, err := prepare(&proof, approvedAt); err == nil {
		t.Fatal("candidate Docker dispatch accepted a merely recovered but unproved stopped cluster")
	}
	shutdownRevision := writeFixtureCheckpoint(CandidateLaunchKey(ref.WorkID)+"/postgres-shutdown", stopped)
	if _, err := prepare(&proof, approvedAt); err == nil {
		t.Fatal("candidate placement without a durable data transfer was admitted")
	}
	transferAt := now.Add(2500 * time.Millisecond)
	pending, err := prepare(nil, transferAt)
	if err != nil || !pending.Absent || len(pending.Change.Mutations) != 0 {
		t.Fatalf("pre-transfer lookup is not read-only absence: %+v, %v", pending, err)
	}
	transfer, err := prepareManagedPostgresCandidateTransfer(pending)
	if err != nil || transfer.ReplayRevision != 0 || !transfer.AdmittedAt.Equal(transferAt) ||
		transfer.Effect != grant.Effect || transfer.AuthorityInput != reference || transfer.GrantRevision != grantRevision ||
		transfer.RecoveryRevision != recoveryRevision || transfer.ShutdownRevision != shutdownRevision {
		t.Fatalf("first transfer admission: %+v, %v", transfer, err)
	}
	transferRevision := store.commit(t, transfer.Change)
	transferKey := managedPostgresCandidateTransferKey(ref.WorkID)
	markFixtureFirstVersion(store, transferKey)
	if result, err := store.Transact(ctx, transfer.Change.Conditions, transfer.Change.Mutations); err != nil ||
		result.Succeeded {
		t.Fatalf("competing transfer reached the original admission: %+v, %v", result, err)
	}
	reopened, err := prepare(nil, approvedAt)
	if err != nil {
		t.Fatal(err)
	}
	transferReplay, err := prepareManagedPostgresCandidateTransfer(reopened)
	if err != nil || transferReplay.ReplayRevision != transferRevision ||
		!transferReplay.AdmittedAt.Equal(transferAt) ||
		len(transferReplay.Change.Mutations) != 0 {
		t.Fatalf("transfer replay changed the original admission: %+v, %v", transferReplay, err)
	}
	for _, trial := range []struct {
		name   string
		change func(*change.ManagedPostgresDormantCandidatePreflight)
		at     time.Time
	}{
		{"substituted inode", func(p *change.ManagedPostgresDormantCandidatePreflight) { p.Storage.Inode++ }, approvedAt},
		{"foreign bridge", func(p *change.ManagedPostgresDormantCandidatePreflight) {
			p.Address.UpstreamDockerID = strings.Repeat("1", 64)
		}, approvedAt},
		{"before clean shutdown", func(p *change.ManagedPostgresDormantCandidatePreflight) { p.Address.ObservedAt = now.Add(time.Second) }, approvedAt},
		{"stale address observation", func(p *change.ManagedPostgresDormantCandidatePreflight) {}, approvedAt.Add(time.Minute)},
	} {
		t.Run(trial.name, func(t *testing.T) {
			changed := proof
			trial.change(&changed)
			if _, err := prepare(&changed, trial.at); err == nil {
				t.Fatal("unproved Managed candidate was admitted")
			}
		})
	}
	if _, err := repository.PrepareManagedPostgresDormantCandidateDispatch(ctx, ref, store.revision,
		grantRevision, &proof, approvedAt); err == nil {
		t.Fatal("native dispatcher did not require its co-published runtime and source index")
	}
	missing, err := prepare(nil, approvedAt)
	if err != nil || !missing.Absent || len(missing.Change.Mutations) != 0 || !missing.AdmittedAt.IsZero() {
		t.Fatalf("exact absent lookup created placement authority: %+v, %v", missing, err)
	}
	first, err := prepare(&proof, approvedAt)
	if err != nil || first.ReplayRevision != 0 || first.Effect != grant.Effect ||
		first.RecoveryRevision != recoveryRevision || first.ShutdownRevision != shutdownRevision {
		t.Fatalf("first exact dormant dispatch: %+v, %v", first, err)
	}
	concurrent, err := prepare(&proof, approvedAt)
	if err != nil {
		t.Fatal(err)
	}
	dispatch := store.commit(t, first.Change)
	actionKey := managedPostgresDormantCandidateAdmissionKey(ref.WorkID)
	markFixtureFirstVersion(store, actionKey)
	if result, err := store.Transact(ctx, concurrent.Change.Conditions, concurrent.Change.Mutations); err != nil ||
		result.Succeeded {
		t.Fatalf("competing Docker dispatch reached the same write grant: %+v, %v", result, err)
	}
	replay, err := prepare(nil, approvedAt.Add(time.Minute))
	if err != nil || replay.ReplayRevision != dispatch || replay.Preflight != proof ||
		replay.AdmittedAt != first.AdmittedAt || len(replay.Change.Mutations) != 0 {
		t.Fatalf("lost ACK did not reopen the exact first admission as read-only: %+v, %v", replay, err)
	}
	if _, err := prepareManagedPostgresCandidateTransfer(replay); err == nil {
		t.Fatal("committed placement reopened transfer authorization")
	}
	snapshot, err := repository.Read(ctx, ref, dispatch)
	if err != nil {
		t.Fatal(err)
	}
	managed := managedStoppedPlacementAuthority{plan: snapshot.Plan, endpoint: authority, effect: grant.Effect}
	cleanup := storedPostgresInterruptedStoppedCleanupGrant{
		storedPostgresInterruptedCleanupGrant: storedPostgresInterruptedCleanupGrant{
			Attempt: ref, Plan: grant.Effect.Plan, CandidateGrantRevision: grantRevision, RecordedAt: approvedAt.Add(time.Minute),
		},
		RecoveryRevision: recoveryRevision, ShutdownRevision: shutdownRevision, ManagedEndpointInput: reference,
		TransferRevision: transferRevision, TransferDeadline: approvedAt.Add(time.Hour),
	}
	checkPlacement := func(cleanup storedPostgresInterruptedStoppedCleanupGrant, authority managedStoppedPlacementAuthority,
		storage change.PostgresStorageIdentity,
	) (keyvalue.Condition, time.Time, error) {
		return repository.readManagedPostgresStoppedPlacement(
			ctx,
			dispatch,
			cleanup,
			authority,
			storage,
			stopped.FinishedAt,
			transferAt,
		)
	}
	if guard, admittedAt, err := checkPlacement(cleanup, managed, proof.Storage); err != nil ||
		guard != (keyvalue.Condition{Key: actionKey, ModRevision: dispatch}) || !admittedAt.Equal(approvedAt) {
		t.Fatalf("stopped cleanup did not reopen exact placement: %+v %v %v", guard, admittedAt, err)
	}
	if _, _, err := checkPlacement(cleanup, managed, change.PostgresStorageIdentity{Device: proof.Storage.Device, Inode: proof.Storage.Inode + 1}); err == nil {
		t.Fatal("stopped cleanup accepted a different recovered inode")
	}
	changedEndpoint := managed
	changedEndpoint.endpoint.UpstreamNetwork.DockerID = strings.Repeat("1", 64)
	if _, _, err := checkPlacement(cleanup, changedEndpoint, proof.Storage); err == nil {
		t.Fatal("stopped cleanup accepted placement under a different upstream bridge")
	}
	cleanup.TransferRevision = 0
	if _, _, err := checkPlacement(cleanup, managed, proof.Storage); err == nil {
		t.Fatal("stopped cleanup accepted placement without ordered transfer authority")
	}
	verifyManagedPostgresDormantReceipt(
		t,
		store,
		repository,
		ref,
		replay,
		recovered,
		grantRevision,
		approvedAt.Add(time.Minute),
	)
}

func verifyManagedPostgresDormantReceipt(
	t *testing.T,
	store *mvccStore,
	repository *Repository,
	ref AttemptRef,
	placement PreparedManagedPostgresDormantCandidate,
	recovered executionplan.PostgresRecoveryObservation,
	grantRevision int64,
	at time.Time,
) {
	t.Helper()
	ctx := t.Context()
	loaded, err := repository.load(ctx, ref, store.revision)
	if err != nil {
		t.Fatal(err)
	}
	plan := loaded.state.Plan
	runtime := &agentpb.BackingInstanceRuntime{Compose: &agentpb.ComposeArtifact{ArtifactId: ids.New(ids.KindConfig)},
		LocalImageIdSha256: recovered.ImageID[:]}
	request := storedManagedPostgresVerifiedCandidate{
		Attempt:           ref,
		GrantRevision:     grantRevision,
		PlacementRevision: placement.ReplayRevision,
		Observed: executionplan.DormantBackingCandidate{
			Input:        plan.CandidateInput,
			ArtifactID:   runtime.GetCompose().GetArtifactId(),
			ContainerID:  strings.Repeat("d", 64),
			LocalImageID: "sha256:" + hex.EncodeToString(recovered.ImageID[:]),
			ConfigSHA256: [32]byte{
				1,
			},
			DataVolumeID:   plan.CandidateVolume,
			DataDockerName: "gp_vol_" + strings.ToLower(plan.CandidateVolume),
			DataDevice:     recovered.PayloadDevice,
			DataInode:      recovered.DataInode,
		},
	}
	prepare := func(value storedManagedPostgresVerifiedCandidate) (PreparedReceipt, error) {
		return repository.prepareManagedPostgresCandidateVerification(
			ctx,
			loaded,
			store.revision,
			value,
			placement,
			runtime,
			at,
		)
	}
	wrong := request
	wrong.Observed.DataInode++
	if _, err := prepare(wrong); err == nil {
		t.Fatal("foreign candidate inode received a native verification receipt")
	}
	wrong = request
	wrong.PlacementRevision--
	if _, err := prepare(wrong); err == nil {
		t.Fatal("different placement received a native verification receipt")
	}
	prepared, err := prepare(request)
	if err != nil {
		t.Fatal(err)
	}
	revision := store.commit(t, prepared.Change)
	key := managedPostgresVerifiedCandidateKey(ref.WorkID)
	markFixtureFirstVersion(store, key)
	markFixtureFirstVersion(store, GrantKey(ref.WorkID, 1))
	markFixtureFirstVersion(store, ReceiptKey(ref.WorkID, 1))
	if row := store.at(ReceiptKey(ref.WorkID, 1), store.revision); row == nil || row.ModRevision != revision ||
		store.at(key, revision).ModRevision != revision {
		t.Fatal("dormant observation and native verification were not committed together")
	}
	identity, err := workexecution.EncodeAgentAttempt(loaded.view.Attempt.Attempt)
	if err != nil {
		t.Fatal(err)
	}
	scope := &agentpb.BackingChangeLaunchRequest{Attempt: identity, EffectSequence: 1, GrantRevision: grantRevision,
		Action: &agentpb.BackingChangeLaunchRequest_Lookup{Lookup: true}}
	replay, err := repository.PrepareVerifiedManagedPostgresCandidate(
		ctx,
		ref,
		revision,
		scope,
		request.PlacementRevision,
		request.Observed,
		at,
	)
	if err != nil || replay.ReplayRevision != revision || len(replay.Change.Mutations) != 0 {
		t.Fatalf("lost verification ACK did not reopen the original receipt: %+v, %v", replay, err)
	}
	wrong = request
	wrong.Observed.ContainerID = strings.Repeat("e", 64)
	if _, err := repository.PrepareVerifiedManagedPostgresCandidate(ctx, ref, revision, scope, wrong.PlacementRevision, wrong.Observed, at); err == nil {
		t.Fatal("substituted container overwrote the committed verification")
	}
	if assigned, err := repository.ReadVerifiedManagedPostgresAssignmentCandidate(ctx, ref, revision); err != nil ||
		assigned != request.Observed {
		t.Fatalf("reconnect did not recover the exact committed candidate: %+v, %v", assigned, err)
	}
	for _, key := range []string{managedPostgresCandidateTransferKey(ref.WorkID), managedPostgresDormantCandidateAdmissionKey(ref.WorkID)} {
		changed := &mvccStore{records: maps.Clone(store.records), revision: revision}
		changed.records[key] = slices.Clone(changed.records[key])
		reader, err := NewRepository(changed)
		if err != nil {
			t.Fatal(err)
		}
		retained := changed.at(key, revision)
		rewritten := changed.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{
			Type: keyvalue.MutationPut, Key: key, Value: retained.Value,
		}}})
		markFixtureFirstVersion(changed, key)
		if _, err := reader.ReadVerifiedManagedPostgresAssignmentCandidate(ctx, ref, rewritten); err == nil {
			t.Fatalf("reconnect accepted %s rewritten after native candidate verification", key)
		}
	}
}

func managedPostgresDormantCandidateTestAuthority(
	t *testing.T,
	plan change.Plan,
	item workexecution.Item,
	at time.Time,
) change.ManagedEndpointAuthority {
	t.Helper()
	candidate := ids.New(ids.KindService)
	return change.ManagedEndpointAuthority{
		Plan: *item.Input, HostID: item.Placement.HostID,
		OriginalVolumeKey: "retained-data",
		Original:          change.RuntimeGeneration{Runtime: *plan.PriorRuntime, VolumeID: plan.PriorVolume},
		CandidateInput:    plan.CandidateInput, CandidateVolumeID: plan.CandidateVolume, CandidateServiceID: candidate,
		CandidateComposeName: "gp-db-instance-" + strings.ToLower(candidate), CandidateRenderGeneration: 2,
		Proxy: change.ManagedEndpointProxy{
			ContainerID: strings.Repeat("a", 64),
			ImageID:     "sha256:" + strings.Repeat("d", 64),
			StartedAt: at.Add(
				-time.Hour,
			),
			ServiceID:        ids.New(ids.KindService),
			ComposeName:      "proxy",
			AppliedPlanID:    ids.New(ids.KindPlan),
			RenderGeneration: 1,
		},
		ConsumerNetwork: change.ManagedEndpointNetwork{
			ID:       ids.New(ids.KindNetwork),
			DockerID: strings.Repeat("b", 64),
		},
		UpstreamNetwork: change.ManagedEndpointNetwork{
			ID:       ids.New(ids.KindNetwork),
			DockerID: strings.Repeat("c", 64),
		},
		ConsumerEndpointID: strings.Repeat("d", 64), ConsumerIP: netip.MustParseAddr("10.91.1.2"),
		Transition: backingendpoint.ManagedTransition{ServiceID: plan.Service, Port: change.ManagedPostgresPort,
			Before: backingendpoint.ManagedRoute{
				ReleaseID:  ids.New(ids.KindDeployment),
				Generation: plan.EndpointEpoch,
				Upstream:   netip.MustParseAddr("10.91.2.2"),
			},
			After: backingendpoint.ManagedRoute{
				ReleaseID:  ids.New(ids.KindDeployment),
				Generation: plan.EndpointEpoch + 1,
				Upstream:   netip.MustParseAddr("10.91.2.3"),
			}},
	}
}
