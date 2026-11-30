package etcd

import (
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/runtimeconfiguration"
)

func TestGitRestoredConfigurationUsesOnlyCapturedPredecessor(t *testing.T) {
	env := ids.New(ids.KindEnvironment)
	file := "exact-file"
	prior := runtimeconfiguration.Reference{
		ID: ids.New(ids.KindConfig), EnvironmentID: env, Generation: 1, SHA256: strings.Repeat("1", 64),
	}
	candidate := runtimeconfiguration.Reference{
		ID: ids.New(ids.KindConfig), EnvironmentID: env, Generation: 2, SHA256: strings.Repeat("2", 64),
	}
	capture := runtimeconfiguration.WorkCapture{Current: candidate, Prior: &prior, Destinations: []string{file}}
	mutation, err := prepareGitRestoredConfiguration(capture)
	if err != nil || mutation == nil || mutation.Type != keyvalue.MutationPut ||
		mutation.Key != runtimeconfiguration.HeadKey(env) {
		t.Fatalf("retained predecessor did not restore its owned head: %#v %v", mutation, err)
	}
	got, err := runtimeconfiguration.DecodeReference(mutation.Value)
	if err != nil || got != prior {
		t.Fatalf("restoration published a substituted configuration: %#v %v", got, err)
	}
	capture.Prior = nil
	mutation, err = prepareGitRestoredConfiguration(capture)
	if err != nil || mutation == nil || mutation.Type != keyvalue.MutationDelete ||
		mutation.Key != runtimeconfiguration.HeadKey(env) {
		t.Fatalf("exact captured absence did not remove the candidate head: %#v %v", mutation, err)
	}
	capture.Destinations = nil
	mutation, err = prepareGitRestoredConfiguration(capture)
	if err != nil || mutation != nil {
		t.Fatalf("no writes on Release still rewrote a head during restoration: %#v %v", mutation, err)
	}
}

func TestGitRestorationComparesExactTerminalAttempt(t *testing.T) {
	now, finished := time.Now().UTC(), time.Now().UTC().Add(time.Second)
	result := workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("a", 64)}
	attempt := workexecution.Attempt{
		ID: ids.New(
			ids.KindAttempt,
		), StartedAt: &now, FinishedAt: &finished, Outcome: workexecution.Succeeded, Result: &result,
	}
	if !sameGitRestorationTerminalAttempt(attempt, attempt) {
		t.Fatal("exact terminal evidence was refused")
	}
	changed := attempt
	changed.Outcome = workexecution.Failed
	if sameGitRestorationTerminalAttempt(changed, attempt) {
		t.Fatal("a changed outcome could authorize restoration")
	}
	changed = attempt
	otherResult := result
	otherResult.SHA256 = strings.Repeat("b", 64)
	changed.Result = &otherResult
	if sameGitRestorationTerminalAttempt(changed, attempt) {
		t.Fatal("a substituted result could authorize restoration")
	}
	changed = attempt
	otherTime := finished.Add(time.Second)
	changed.FinishedAt = &otherTime
	if sameGitRestorationTerminalAttempt(changed, attempt) {
		t.Fatal("the same assignment with different settlement time was accepted")
	}
}
