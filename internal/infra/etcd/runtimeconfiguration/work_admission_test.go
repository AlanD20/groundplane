package runtimeconfiguration

import (
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

// A Move shares the incumbent's immutable configuration while the destination
// has no prior Host file state. A rewritten head must fence the accepted Work.
func TestMoveWorkConditionsFenceIncumbentConfiguration(t *testing.T) {
	ctx := t.Context()
	store := newMemoryStore()
	repository := mustRepository(t, store)
	incumbent, err := repository.Stage(ctx, fixtureSnapshot(1, nil))
	if err != nil {
		t.Fatal(err)
	}
	withFiles, err := repository.Stage(ctx, fixtureSnapshot(2, fixtureRecords()))
	if err != nil {
		t.Fatal(err)
	}
	headKey := HeadKey(incumbent.EnvironmentID)
	writeHead := func(reference Reference) int64 {
		t.Helper()
		value, err := EncodeReference(reference)
		if err != nil {
			t.Fatal(err)
		}
		result, err := store.Transact(
			ctx,
			nil,
			[]Mutation{{Type: MutationPut, Key: headKey, Value: value}},
		)
		if err != nil || !result.Succeeded {
			t.Fatalf("publish acknowledged configuration: %+v, %v", result, err)
		}
		return result.Revision
	}
	revision := store.currentRevision()
	capture := WorkCapture{
		TaskID: fixtureID(ids.KindTask, 3), WorkItemID: fixtureID(ids.KindWorkItem, 4),
		Placement: workexecution.Placement{
			Executor: workexecution.Agent,
			HostID:   fixtureID(ids.KindHost, 5),
		},
		ReadRevision: revision, Generation: incumbent.Generation, Current: incumbent,
	}
	conditions, err := repository.MoveWorkConditions(ctx, capture, revision)
	if err != nil {
		t.Fatal(err)
	}
	wrongRoot := capture
	wrongRoot.Current.SHA256 = strings.Repeat("0", 64)
	if _, err := repository.MoveWorkConditions(ctx, wrongRoot, revision); err == nil {
		t.Fatal("an absent head allowed a different immutable configuration digest")
	}
	if result, err := store.Transact(ctx, conditions, []Mutation{
		{Type: MutationPut, Key: "/move-accepted", Value: []byte("accepted")},
	}); err != nil || !result.Succeeded {
		t.Fatalf(
			"retained stateless configuration without an Environment head did not authorize Move: %+v, %v",
			result,
			err,
		)
	}
	headRevision := writeHead(incumbent)
	if result, err := store.Transact(ctx, conditions, []Mutation{
		{Type: MutationPut, Key: "/move-admitted-without-head", Value: []byte("admitted")},
	}); err != nil || result.Succeeded {
		t.Fatalf("a newly published head did not fence the absence compare: %+v, %v", result, err)
	}
	conditions, err = repository.MoveWorkConditions(ctx, capture, headRevision)
	if err != nil {
		t.Fatalf("the exact incumbent reference should be usable when it is also the Environment head: %v", err)
	}
	replacedRevision := writeHead(withFiles)
	if result, err := store.Transact(ctx, conditions, []Mutation{
		{Type: MutationPut, Key: "/move-admitted", Value: []byte("admitted")},
	}); err != nil || result.Succeeded {
		t.Fatalf("changed configuration did not fence Move: %+v, %v", result, err)
	}
	if _, err := repository.MoveWorkConditions(ctx, capture, replacedRevision); err == nil {
		t.Fatal("Move substituted the new configuration for its incumbent")
	}
	capture.Current = withFiles
	if _, err := repository.MoveWorkConditions(ctx, capture, replacedRevision); err == nil {
		t.Fatal("Move accepted configuration with Host files")
	}
}
