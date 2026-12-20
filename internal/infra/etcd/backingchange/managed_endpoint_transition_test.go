package backingchange

import (
	"encoding/hex"
	"net/netip"
	"strings"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

func TestManagedEndpointDispatchAndReceiptRetainTheirFirstCommittedRevision(t *testing.T) {
	store, repository, ref, now := nativeCutoverFixture(t)
	ctx := t.Context()
	authority, approved, grantRevision := prepareManagedEndpointFixture(t, store, repository, ref, now, true)
	delivered, reference, err := repository.ReadManagedEndpointAssignment(ctx, ref, store.revision)
	if err != nil || delivered != authority || reference != approved {
		t.Fatalf("Managed assignment changed reviewed endpoint authority: %+v, %v", delivered, err)
	}
	if _, err := repository.PrepareManagedEndpointDispatch(ctx, ref, store.revision, grantRevision, now); err == nil {
		t.Fatal(
			"proxy switch dispatch accepted a generic native grant without the typed PostgreSQL start and access evidence",
		)
	}
	prepare := func(at time.Time) (ManagedEndpointDispatch, error) {
		state, err := repository.load(ctx, ref, store.revision)
		if err != nil {
			return ManagedEndpointDispatch{}, err
		}
		grant, err := repository.PrepareGrant(ctx, ref, store.revision, 5, at)
		if err != nil {
			return ManagedEndpointDispatch{}, err
		}
		guard := keyvalue.Condition{Key: managedEndpointAuthorityKey(ref.WorkID), ModRevision: state.state.LockRevision}
		record := storedManagedEndpointDispatch{
			Attempt:       ref,
			GrantRevision: grantRevision,
			Effect:        grant.Effect,
			Authority:     approved,
			AdmittedAt:    at,
		}
		return repository.prepareManagedEndpointDispatch(
			ctx,
			store.revision,
			state.view.Checkpoint.Record.RecordedAt,
			authority,
			guard,
			record,
			grant,
		)
	}
	initial, err := prepare(now)
	if err != nil || initial.ReplayRevision != 0 || initial.Authority != authority ||
		initial.AuthorityInput != approved ||
		initial.Effect.Step != change.SwitchEndpoint ||
		initial.Effect.EndpointEpoch != authority.Transition.After.Generation {
		t.Fatalf("initial exact switch admission: %#v, %v", initial, err)
	}
	simultaneous, err := prepare(now)
	if err != nil {
		t.Fatal(err)
	}
	dispatchRevision := store.commit(t, initial.Change)
	markFixtureFirstVersion(store, managedEndpointDispatchKey(ref.WorkID))
	if result, err := store.Transact(ctx, simultaneous.Change.Conditions, simultaneous.Change.Mutations); err != nil ||
		result.Succeeded {
		t.Fatalf("concurrent admission bypassed the exact CAS: %+v, %v", result, err)
	}
	replay, err := prepare(now.Add(time.Second))
	if err != nil || replay.ReplayRevision != dispatchRevision || !replay.AdmittedAt.Equal(initial.AdmittedAt) ||
		len(replay.Change.Mutations) != 0 {
		t.Fatalf("switch admission replay: %#v, %v", replay, err)
	}
	sealed, err := authority.Transition.Seal()
	if err != nil {
		t.Fatal(err)
	}
	digest := sealed.AfterDigest()
	epoch := authority.Transition.After.Generation
	report := change.ManagedEndpointSwitchReport{
		GrantRevision:    grantRevision,
		DispatchRevision: dispatchRevision,
		Authority:        approved,
		Original:         authority.Original,
		Candidate:        initial.Effect.Target,
		Proxy:            authority.Proxy,
		ConfigSHA256:     hex.EncodeToString(digest[:]),
		ObservedAt:       now.Add(time.Second),
		Observation: backingendpoint.ManagedObservation{ActiveGeneration: epoch,
			RestartGeneration: epoch, SavedGeneration: epoch},
	}
	for _, test := range []struct {
		name   string
		change func(*change.ManagedEndpointSwitchReport)
	}{
		{"mixed restart epoch", func(report *change.ManagedEndpointSwitchReport) { report.Observation.RestartGeneration-- }},
		{"stale active epoch", func(report *change.ManagedEndpointSwitchReport) { report.Observation.ActiveGeneration-- }},
		{"stale saved epoch", func(report *change.ManagedEndpointSwitchReport) { report.Observation.SavedGeneration-- }},
		{"different manifest", func(report *change.ManagedEndpointSwitchReport) { report.ConfigSHA256 = strings.Repeat("d", 64) }},
		{"changed proxy runtime", func(report *change.ManagedEndpointSwitchReport) { report.Proxy.StartedAt = now }},
		{"different candidate", func(report *change.ManagedEndpointSwitchReport) { report.Candidate.Runtime = testInput("9") }},
		{"different original", func(report *change.ManagedEndpointSwitchReport) {
			report.Original.VolumeID = authority.CandidateVolumeID
		}},
		{"stale dispatch", func(report *change.ManagedEndpointSwitchReport) { report.DispatchRevision++ }},
		{"observation predates admission", func(report *change.ManagedEndpointSwitchReport) { report.ObservedAt = now.Add(-time.Second) }},
	} {
		t.Run(test.name, func(t *testing.T) {
			foreign := report
			test.change(&foreign)
			if _, err := repository.PrepareManagedEndpointReceipt(ctx, ref, store.revision, foreign, now.Add(time.Second)); err == nil {
				t.Fatal("foreign or incomplete switch evidence advanced the native cutover")
			}
		})
	}
	prepared, err := repository.PrepareManagedEndpointReceipt(ctx, ref, store.revision, report, now.Add(time.Second))
	if err != nil || prepared.Receipt.Observed != initial.Effect.Target ||
		prepared.Receipt.ObservedEndpointEpoch != epoch {
		t.Fatalf("exact switch receipt: %#v, %v", prepared, err)
	}
	receiptRevision := store.commit(t, prepared.Change)
	markFixtureFirstVersion(store, managedEndpointReceiptKey(ref.WorkID))
	if native := store.at(ReceiptKey(ref.WorkID, initial.Effect.Sequence), receiptRevision); native == nil ||
		native.ModRevision != receiptRevision {
		t.Fatal("native receipt was not co-committed with the endpoint witness")
	}
	serving, err := repository.PrepareGrant(ctx, ref, store.revision, 6, now.Add(2*time.Second))
	if err != nil || serving.Effect.After != prepared.Receipt.Proof {
		t.Fatalf("serving grant did not bind the exact converged endpoint: %#v, %v", serving, err)
	}
	store.commit(t, serving.Change)
	repeated, err := repository.PrepareManagedEndpointReceipt(ctx, ref, store.revision, report, now.Add(3*time.Second))
	if err != nil || repeated.ReplayRevision != receiptRevision || repeated.Receipt != prepared.Receipt ||
		len(repeated.Change.Mutations) != 0 {
		t.Fatalf("switch receipt did not replay by its first committed revision: %#v, %v", repeated, err)
	}
	report.ObservedAt = now.Add(2 * time.Second)
	if _, err := repository.PrepareManagedEndpointReceipt(ctx, ref, store.revision, report, now.Add(3*time.Second)); err == nil {
		t.Fatal("different observation overwrote the first committed switch receipt")
	}
}

func TestManagedEndpointDispatchRequiresOriginalPublicationRevision(t *testing.T) {
	store, repository, ref, now := nativeCutoverFixture(t)
	_, _, grantRevision := prepareManagedEndpointFixture(t, store, repository, ref, now, false)
	if _, err := repository.PrepareManagedEndpointDispatch(t.Context(), ref, store.revision, grantRevision, now); err == nil {
		t.Fatal("an independently recreated approval could dispatch the endpoint switch")
	}
}

func prepareManagedEndpointFixture(
	t *testing.T,
	store *mvccStore,
	repository *Repository,
	ref AttemptRef,
	now time.Time,
	joined bool,
) (
	change.ManagedEndpointAuthority, workexecution.Input, int64,
) {
	t.Helper()
	ctx := t.Context()
	snapshot, err := repository.Read(ctx, ref, store.revision)
	if err != nil {
		t.Fatal(err)
	}
	plan := snapshot.Plan
	authority := change.ManagedEndpointAuthority{Plan: snapshot.Cutover.Plan, HostID: ref.Executor.HostID,
		OriginalVolumeKey: "retained-data",
		Original:          change.RuntimeGeneration{VolumeID: plan.PriorVolume}, OriginalAbsence: *plan.PriorAbsence,
		CandidateInput: plan.CandidateInput, CandidateVolumeID: plan.CandidateVolume, CandidateServiceID: ids.New(ids.KindService),
		CandidateComposeName: "candidate", CandidateRenderGeneration: 5,
		Proxy: change.ManagedEndpointProxy{
			ServiceID:   ids.New(ids.KindService),
			ContainerID: strings.Repeat("a", 64),
			StartedAt:   now.Add(-time.Hour),
			ImageID: "sha256:" + strings.Repeat(
				"d",
				64,
			),
			AppliedPlanID:    ids.New(ids.KindPlan),
			ComposeName:      "stable-proxy",
			RenderGeneration: 4,
		},
		ConsumerNetwork: change.ManagedEndpointNetwork{
			ID:       ids.New(ids.KindNetwork),
			DockerID: strings.Repeat("b", 64),
		},
		UpstreamNetwork: change.ManagedEndpointNetwork{
			ID:       ids.New(ids.KindNetwork),
			DockerID: strings.Repeat("c", 64),
		},
		ConsumerEndpointID: strings.Repeat("d", 64), ConsumerIP: netip.MustParseAddr("10.92.1.2"),
		Transition: backingendpoint.ManagedTransition{ServiceID: plan.Service, Port: 5432,
			Before: backingendpoint.ManagedRoute{
				ReleaseID:  ids.New(ids.KindDeployment),
				Generation: plan.EndpointEpoch,
				Upstream:   netip.MustParseAddr("10.92.2.3"),
			},
			After: backingendpoint.ManagedRoute{
				ReleaseID:  ids.New(ids.KindDeployment),
				Generation: plan.EndpointEpoch + 1,
				Upstream:   netip.MustParseAddr("10.92.2.4"),
			}}}
	approved, err := CaptureManagedEndpointAuthority(plan, authority)
	if err != nil {
		t.Fatal(err)
	}
	item := workexecution.Item{
		ID:        ref.WorkID,
		Operation: workexecution.BackingChange,
		TargetID:  plan.Service,
		Phase:     workexecution.Ready,
		Placement: workexecution.Placement{
			Executor: workexecution.Agent,
			HostID:   ref.Executor.HostID,
		},
		Input: &authority.Plan,
	}
	changed := authority
	changed.Transition.After.Upstream = netip.MustParseAddr("10.92.2.5")
	if _, err := PrepareManagedEndpointPublication(item, plan, changed, approved); err == nil {
		t.Fatal("changed upstream passed the protected review reference")
	}
	publication, err := PrepareManagedEndpointPublication(item, plan, authority, approved)
	if err != nil {
		t.Fatal(err)
	}
	key := managedEndpointAuthorityKey(ref.WorkID)
	if joined {
		// Seed the added immutable key at the native fixture's original
		// publication revision, before any effects are prepared.
		store.records[key] = []keyvalue.KeyValue{
			{Key: key, Version: 1, ModRevision: snapshot.Revision, Value: publication.Mutations[0].Value},
		}
	} else {
		store.commit(t, publication)
		markFixtureFirstVersion(store, key)
	}
	for sequence := uint64(1); sequence <= 5; sequence++ {
		grant, err := repository.PrepareGrant(ctx, ref, store.revision, sequence, now)
		if err != nil {
			t.Fatal(err)
		}
		grantRevision := store.commit(t, grant.Change)
		if sequence == 5 {
			return authority, approved, grantRevision
		}
		receipt := change.Receipt{Effect: grant.Effect, Observed: grant.Effect.Target, Proof: testInput("a")}
		if sequence == 1 {
			receipt.Observed.Runtime = testInput("b")
		}
		prepared, err := repository.PrepareReceipt(
			ctx,
			ref,
			store.revision,
			Report{Receipt: receipt, GrantRevision: grantRevision},
			now,
		)
		if err != nil {
			t.Fatal(err)
		}
		store.commit(t, prepared.Change)
	}
	t.Fatal("fixture did not grant the endpoint switch")
	return change.ManagedEndpointAuthority{}, workexecution.Input{}, 0
}

func markFixtureFirstVersion(store *mvccStore, key string) {
	// This in-memory native fixture does not maintain etcd key versions.
	versions := store.records[key]
	versions[len(versions)-1].Version = 1
}
