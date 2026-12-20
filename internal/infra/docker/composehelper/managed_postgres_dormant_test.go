package composehelper

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

func TestManagedPostgresDormantEffectRecoversLostCommandWithoutRepeatingWrite(t *testing.T) {
	ctx := t.Context()
	effect := ManagedPostgresDormantEffect{
		AttemptID: ids.New(ids.KindAttempt), Input: workexecution.Input{ID: ids.New(ids.KindPlan)},
		Action: ManagedPostgresPrimaryCreate, TargetID: ids.New(ids.KindService),
	}
	var trace []string
	var object string
	var saved ManagedPostgresDormantEffectObservation
	admitted := false
	admit := func(_ context.Context, selected ManagedPostgresDormantEffect) (ManagedPostgresDormantGrant, error) {
		if selected != effect {
			t.Fatalf("admitted another work scope: %+v", selected)
		}
		trace = append(trace, "admit")
		grant := ManagedPostgresDormantGrant{
			Revision:   7,
			ReplayOnly: admitted,
			RecordedID: saved.DockerID,
			RecordedAt: saved.ObservedAt,
		}
		admitted = true
		return grant, nil
	}
	probe := func(context.Context) (string, error) {
		trace = append(trace, "probe")
		return object, nil
	}
	lost := errors.New("lost create response")
	create := func(context.Context) (string, error) {
		trace = append(trace, "create")
		object = "first container"
		return "", lost
	}
	record := func(_ context.Context, observation ManagedPostgresDormantEffectObservation) error {
		trace = append(trace, "record")
		if saved.DockerID != "" && saved != observation {
			t.Fatalf("replayed durable receipt changed: %+v", observation)
		}
		saved = observation
		return nil
	}
	if _, err := runManagedPostgresDormantEffect(ctx, effect, admit, record, probe, create); !errors.Is(err, lost) ||
		!slices.Equal(trace, []string{"admit", "probe", "create"}) {
		t.Fatalf("first create did not respect its admission: %v, %v", trace, err)
	}
	for range 2 {
		trace = nil
		observed, err := runManagedPostgresDormantEffect(ctx, effect, admit, record, probe, create)
		if err != nil || observed.DockerID != object || observed != saved ||
			!slices.Equal(trace, []string{"admit", "probe", "record"}) {
			t.Fatalf("replay attempted a second Docker write or changed its durable ID: %v, %v", trace, err)
		}
	}
	object = "replacement occupant"
	trace = nil
	if _, err := runManagedPostgresDormantEffect(ctx, effect, admit, record, probe, create); err == nil ||
		!slices.Equal(trace, []string{"admit", "probe"}) {
		t.Fatalf("recorded Docker ID was substituted after recovery: %v, %v", trace, err)
	}
}

func TestManagedPostgresDormantEffectRefusesUnprovedResource(t *testing.T) {
	for _, trial := range []struct {
		name        string
		before      string
		after       string
		replay      bool
		wantCreates int
	}{
		{name: "unknown replay with no observed effect", replay: true},
		{name: "new grant with an existing occupant", before: "previous object"},
		{name: "different post-create network ID", after: "different object", wantCreates: 1},
	} {
		t.Run(trial.name, func(t *testing.T) {
			var creates, records int
			current := trial.before
			_, err := runManagedPostgresDormantEffect(t.Context(), ManagedPostgresDormantEffect{}, func(context.Context,
				ManagedPostgresDormantEffect,
			) (ManagedPostgresDormantGrant, error) {
				return ManagedPostgresDormantGrant{Revision: 1, ReplayOnly: trial.replay}, nil
			}, func(context.Context, ManagedPostgresDormantEffectObservation) error {
				records++
				return nil
			}, func(context.Context) (string, error) {
				return current, nil
			}, func(context.Context) (string, error) {
				creates++
				current = trial.after
				return "new Docker ID", nil
			})
			if err == nil || creates != trial.wantCreates || records != 0 {
				t.Fatalf("unsafe object was adopted, creates=%d records=%d err=%v", creates, records, err)
			}
		})
	}
}

func TestManagedPostgresDormantProxyRefusesAnActivatedEndpoint(t *testing.T) {
	proxy := dormantPostgresContainer{Network: "clients", Networks: map[string]*dormantPostgresEndpoint{
		"clients": {}, "db-private": {},
	}}
	networks := map[string]dormantPostgresAttachment{"clients": {}, "db-private": {}}
	if !inactivePostgresAttachments(proxy, networks) {
		t.Fatal("proxy with prepared but unbound network objects was rejected")
	}
	proxy.Networks["clients"].EndpointID = "already-active"
	if inactivePostgresAttachments(proxy, networks) {
		t.Fatal("proxy with a live endpoint was accepted as unstarted")
	}
}
