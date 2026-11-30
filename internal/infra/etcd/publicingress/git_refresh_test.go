package publicingress

import (
	"bytes"
	"context"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
)

func TestGitRefreshAcquisitionFencesCompetingWorkAndLiveAuthority(t *testing.T) {
	state, hold, pending := gitRefreshFixture(t)
	ctx := t.Context()
	outcome, err := recordcodec.Encode(stateKind, state)
	if err != nil {
		t.Fatal(err)
	}
	claim := state.Applied.Claims[0]
	claimBody, err := recordcodec.Encode(claimKind, owner{HostID: state.HostID, EnvironmentID: claim.EnvironmentID})
	if err != nil {
		t.Fatal(err)
	}
	const processKey = "/test/process"
	key := Key(state.HostID)
	store := &gitRefreshStore{revision: state.Revision, records: map[string]*keyvalue.KeyValue{
		key:                      {Key: key, Value: outcome, ModRevision: 10},
		claimKey(claim.Hostname): {Key: claimKey(claim.Hostname), Value: claimBody, ModRevision: 10},
		processKey:               {Key: processKey, ModRevision: 9},
	}}
	repository := NewRepository(store)
	change, err := repository.PrepareReserveGitRefresh(
		ctx,
		state,
		hold,
		[]keyvalue.Condition{{Key: processKey, ModRevision: 9}},
	)
	if err != nil {
		t.Fatal(err)
	}
	if len(change.Conditions) != 2 {
		t.Fatal("reservation expanded inherited hostname claims into the transaction")
	}
	other := hold
	other.TaskID = ids.New(ids.KindTask)
	competing, err := repository.PrepareReserveGitRefresh(
		ctx,
		state,
		other,
		[]keyvalue.Condition{{Key: processKey, ModRevision: 9}},
	)
	if err != nil {
		t.Fatal(err)
	}
	store.records[processKey].ModRevision = 10
	if result, err := store.Transact(ctx, change.Conditions, change.Mutations); err != nil || result.Succeeded {
		t.Fatalf("superseded authenticated process let a hold acquire: %v", err)
	}
	store.records[processKey].ModRevision = 9
	if result, err := store.Transact(ctx, change.Conditions, change.Mutations); err != nil || !result.Succeeded {
		t.Fatalf("exact source did not acquire: %v", err)
	}
	if result, err := store.Transact(ctx, competing.Conditions, competing.Mutations); err != nil || result.Succeeded {
		t.Fatalf("competing reservation overwrote the first: %v", err)
	}
	if _, err := repository.ReadGitRefreshSourceCondition(ctx, state.HostID, hold, store.revision); err != nil {
		t.Fatalf("acquired source did not authorize native Release: %v", err)
	}
	other = hold
	other.Process[0]++
	if _, err := repository.ReadGitRefreshSourceCondition(ctx, state.HostID, other, store.revision); err == nil {
		t.Fatal("a different process matched the reservation")
	}
	held, err := repository.ReadAt(ctx, state.HostID, store.revision)
	if err != nil {
		t.Fatal(err)
	}
	move := held
	move.Move = &MoveReservation{
		TaskID: ids.New(ids.KindTask), EnvironmentID: hold.EnvironmentID, ServiceID: hold.ServiceID,
		SourceHostID: hold.SourceHostID, DestinationHostID: ids.New(ids.KindHost), SourceReleaseID: hold.SourceReleaseID,
		Source: hold.Source, Manifest: hold.Manifest, Process: hold.Process,
	}
	if _, err := repository.PrepareReplace(ctx, held, move, nil); err == nil {
		t.Fatal("Move acquired the edge already held by Git Deploy")
	}
	shortcut := held
	shortcut.LastIssued, shortcut.Applied = pending.Revision, pending
	shortcut.Active = &Receipt{RuntimeID: hold.Source.RuntimeID, Revision: pending.Revision, Digest: pending.Digest}
	observed, err := pending.PrivateEdge.Manifest.Observation()
	if err != nil {
		t.Fatal(err)
	}
	shortcut.PrivateEdge = &observed
	if _, err := repository.PrepareReplace(ctx, held, shortcut, nil); err == nil {
		t.Fatal("the reservation advanced without authorizing its pending publication")
	}
	next := held
	next.Pending, next.LastIssued = pending, pending.Revision
	staged, err := repository.PrepareStageGitRefresh(ctx, held, next, nil)
	if err != nil {
		t.Fatalf("the held Task could not stage its exact pending publication: %v", err)
	}
	if len(staged.Conditions) != 1 {
		t.Fatal("staging expanded inherited hostname claims into the transaction")
	}
	if result, err := store.Transact(ctx, staged.Conditions, staged.Mutations); err != nil || !result.Succeeded {
		t.Fatalf("stage exact pending publication: %v", err)
	}
	if _, err := repository.ReadGitRefreshSourceCondition(ctx, state.HostID, hold, store.revision); err == nil {
		t.Fatal("pending edge work still authorized native Release Start")
	}
	retargeted := next
	retargeted.Pending = pending.Clone()
	for index := range retargeted.Pending.PrivateEdge.Manifest.Publications {
		binding := &retargeted.Pending.PrivateEdge.Manifest.Publications[index]
		if binding.Capture != hold.Source {
			binding.Origin.Path = "/another-path/*"
		}
	}
	if _, err := repository.PrepareReplace(ctx, next, retargeted, nil); err == nil {
		t.Fatal("pending replacement changed a Route tuple")
	}
	ordinary := next
	ordinary.Pending = pending.Clone()
	ordinary.Pending.TaskID = ids.New(ids.KindTask)
	if _, err := repository.PrepareReplace(ctx, next, ordinary, nil); err == nil {
		t.Fatal("an ordinary publication replaced the held pending edge work")
	}
	clearHold := next
	clearHold.GitRefresh = nil
	if _, err := repository.PrepareReplace(ctx, next, clearHold, nil); err == nil {
		t.Fatal("generic publication removed the Git reservation")
	}
}

func gitRefreshFixture(t *testing.T) (State, GitRefreshReservation, *Publication) {
	t.Helper()
	state, _, _, _, _ := moveRestorationFixture(t)
	pending := state.Pending
	routeID := ids.New(ids.KindRoute)
	pending.Desired = Desired{Enabled: true, Addresses: pending.Desired.Addresses, RouteIDs: []string{routeID}}
	pending.ReviewToken = strings.Repeat("c", 64)
	pending.Claims = state.Applied.Claims
	state.Applied.TaskID, state.Applied.Revision = ids.New(ids.KindTask), state.Active.Revision
	state.Applied.Configuration, state.Applied.Digest = pending.Configuration, pending.Digest
	state.Applied.Desired, state.Applied.ReviewToken, state.Applied.Authorized = pending.Desired, pending.ReviewToken, true
	move := state.Move
	hold := GitRefreshReservation{
		TaskID: move.TaskID, EnvironmentID: move.EnvironmentID, ServiceID: move.ServiceID, SourceHostID: move.SourceHostID,
		SourceReleaseID: move.SourceReleaseID, Source: move.Source, Manifest: move.Manifest, Process: move.Process,
		Routes: []GitRefreshRoute{{RouteID: routeID, Binding: state.Applied.PrivateEdge.Manifest.Publications[0]}},
	}
	state.Move, state.Pending, state.LastIssued = nil, nil, state.Active.Revision
	return state, hold, pending
}

type gitRefreshStore struct {
	revision int64
	records  map[string]*keyvalue.KeyValue
}

func (store *gitRefreshStore) Get(ctx context.Context, key string) (*keyvalue.GetResult, error) {
	result, err := store.GetMany(ctx, keyvalue.GetManyRequest{Keys: []string{key}})
	return &keyvalue.GetResult{Entry: result.Values[0], ReadRevision: result.ReadRevision}, err
}

func (store *gitRefreshStore) GetMany(
	_ context.Context,
	request keyvalue.GetManyRequest,
) (*keyvalue.GetManyResult, error) {
	result := &keyvalue.GetManyResult{
		ReadRevision: store.revision,
		Values:       make([]*keyvalue.KeyValue, len(request.Keys)),
	}
	for index, key := range request.Keys {
		if record := store.records[key]; record != nil {
			entry := *record
			entry.Value = bytes.Clone(entry.Value)
			result.Values[index] = &entry
		}
	}
	return result, nil
}

func (store *gitRefreshStore) Transact(_ context.Context, guards []keyvalue.Condition,
	mutations []keyvalue.Mutation,
) (keyvalue.TransactionResult, error) {
	for _, guard := range guards {
		if keyvalue.RevisionOf(store.records[guard.Key]) != guard.ModRevision {
			return keyvalue.TransactionResult{Revision: store.revision}, nil
		}
	}
	store.revision++
	for _, mutation := range mutations {
		store.records[mutation.Key] = &keyvalue.KeyValue{
			Key: mutation.Key, Value: bytes.Clone(mutation.Value), ModRevision: store.revision,
		}
	}
	return keyvalue.TransactionResult{Succeeded: true, Revision: store.revision}, nil
}
