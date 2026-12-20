package backupruntime

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/infra/docker/instancestage"
	"github.com/AlanD20/groundplane/internal/infra/docker/pginstancebackup"
)

func TestInterruptedPostgresCandidateRetiresOnlyProvenPrivateState(t *testing.T) {
	tests := []struct {
		name       string
		recorded   bool
		badStep    string
		wantEvents []string
	}{
		{
			name: "unknown launch retires created-only sandbox",
			wantEvents: []string{
				"source",
				"verifier",
				"unrecorded",
				"candidate absent",
				"remove stage",
				"stage absent",
				"candidate absent",
				"source",
			},
		},
		{
			name:     "known launch retires exact sandbox",
			recorded: true,
			wantEvents: []string{
				"source",
				"verifier",
				"recorded",
				"candidate absent",
				"remove stage",
				"stage absent",
				"candidate absent",
				"source",
			},
		},
		{name: "unclassified source blocks all local mutations", badStep: "source", wantEvents: []string{"source"}},
		{
			name:       "foreign verifier blocks stage cleanup",
			badStep:    "verifier",
			wantEvents: []string{"source", "verifier"},
		},
		{
			name:       "foreign candidate blocks stage removal",
			badStep:    "candidate absent",
			wantEvents: []string{"source", "verifier", "unrecorded", "candidate absent"},
		},
		{
			name:    "remaining stage blocks terminal proof",
			badStep: "stage absent",
			wantEvents: []string{
				"source",
				"verifier",
				"unrecorded",
				"candidate absent",
				"remove stage",
				"stage absent",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			request := pginstancebackup.RestoreCandidateRequest{
				Stage: instancestage.Spec{TaskID: "original", AttemptID: "old"},
			}
			var launch *postgresInstanceCandidateLaunch
			var retainedID string
			if tt.recorded {
				retainedID = strings.Repeat("a", 64)
				launch = &postgresInstanceCandidateLaunch{
					Engine: pginstancebackup.RestoreCandidateLaunch{ContainerID: retainedID},
				}
			}
			var observed []string
			step := func(name string) error {
				observed = append(observed, name)
				if name == tt.badStep {
					return errors.New("retained owner did not match")
				}
				return nil
			}
			err := retireInterruptedPostgresCandidate(
				t.Context(),
				request,
				launch,
				func() error { return step("source") },
				postgresCandidateRetirement{
					retireVerifier:   func(context.Context, pginstancebackup.RestoreCandidateRequest) error { return step("verifier") },
					retireUnrecorded: func(context.Context, pginstancebackup.RestoreCandidateRequest) error { return step("unrecorded") },
					retireRecorded: func(_ context.Context, _ pginstancebackup.RestoreCandidateRequest, actual postgresInstanceCandidateLaunch) error {
						if actual != *launch {
							t.Fatal("retirement changed exact retained launch")
						}
						return step("recorded")
					},
					requireAbsent: func(_ context.Context, _ pginstancebackup.RestoreCandidateRequest, id string) error {
						if id != retainedID {
							t.Fatal("absence check changed the retained ID")
						}
						return step("candidate absent")
					},
					removeStage: func(_ context.Context, actual instancestage.Spec) error {
						if actual != request.Stage {
							t.Fatal("retirement changed attempt staging identity")
						}
						return step("remove stage")
					},
					stageAbsent: func(context.Context, instancestage.Spec) (bool, error) {
						return step("stage absent") == nil, nil
					},
				},
			)
			if (err != nil) != (tt.badStep != "") || !slices.Equal(observed, tt.wantEvents) {
				t.Fatalf("cleanup events %v, error %v", observed, err)
			}
		})
	}
}
