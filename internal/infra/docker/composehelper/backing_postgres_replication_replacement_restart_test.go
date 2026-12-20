package composehelper

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
)

func TestPostgresReplicationReplacementRestartRejectsInexactPolicyReadback(t *testing.T) {
	for _, tt := range []struct {
		name string
		body string
		ok   bool
	}{
		{name: "exact approved policy", body: `{"RestartName":"unless-stopped","MaximumRetryCount":0}`, ok: true},
		{name: "still disabled", body: `{"RestartName":"no","MaximumRetryCount":0}`},
		{name: "unapproved policy", body: `{"RestartName":"always","MaximumRetryCount":0}`},
		{name: "unapproved retry count", body: `{"RestartName":"unless-stopped","MaximumRetryCount":1}`},
		{name: "missing retry count", body: `{"RestartName":"unless-stopped"}`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			commands := runner.NewFake()
			commands.RunFunc = func(context.Context, runner.RunCmdOpts) (runner.Result, error) {
				return runner.Result{Stdout: []byte(tt.body)}, nil
			}
			_, err := inspectPostgresReplicationRestartPolicy(
				t.Context(),
				commands,
				"candidate",
				backingchange.RestartPolicy{Name: "unless-stopped"},
			)
			if (err == nil) != tt.ok {
				t.Fatalf("unexpected restart policy observation: %v", err)
			}
		})
	}
}

func TestPostgresReplicationReplacementRestartIsReadOnlyOnReplay(t *testing.T) {
	now := time.Now().UTC()
	policy := backingchange.RestartPolicy{Name: "unless-stopped"}
	grant := executionplan.PostgresReplicationReplacementRestartGrant{Policy: policy, Replay: true}
	checked := false
	_, err := restorePostgresReplicationReplacementRestart(t.Context(), grant, now.Add(-time.Hour),
		func(_ context.Context, want backingchange.RestartPolicy) (executionplan.PostgresServingObservation, error) {
			if want != policy {
				t.Fatalf("replay expected policy %+v", want)
			}
			checked = true
			return executionplan.PostgresServingObservation{}, errors.New("replacement policy could not be verified")
		},
		func(context.Context) error {
			t.Fatal("restart update dispatched on replay")
			return nil
		})
	if !checked || err == nil {
		t.Fatalf("replay did not preserve missing readback: checked=%v err=%v", checked, err)
	}
}
