package backingfence

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/netip"
	"slices"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/network"
)

func TestPostgresRollbackFenceOrdersDurableActionsAndReconcilesLostDockerReplies(t *testing.T) {
	for _, disabled := range []bool{false, true} {
		name := "restart policy enabled"
		if disabled {
			name = "restart policy already disabled"
		}
		t.Run(name, func(t *testing.T) {
			executor, engine, expected := fixture(t, Postgres)
			if disabled {
				engine.container.HostConfig.RestartPolicy = container.RestartPolicy{
					Name: container.RestartPolicyDisabled,
				}
			}
			engine.updateError, engine.stopError = errors.New("lost update response"), errors.New("lost stop response")
			admit := func(ctx context.Context, action Action, target Target) (bool, error) {
				return true, engine.record(ctx, action, target)
			}
			verify := func(context.Context) error { return nil }
			proof, err := executor.FencePostgresRollback(t.Context(), expected, admit, verify)
			want := []string{
				"record: disable_restart",
				"disable_restart",
				"record: request_shutdown",
				"request_shutdown",
			}
			if disabled {
				want = slices.Delete(want, 1, 2)
			}
			if err != nil || proof.Status != Exited || !proof.Fenced() || !slices.Equal(engine.actions, want) {
				t.Fatalf("unexpected rollback dispatch or proof: %+v, %v, %v", proof, err, engine.actions)
			}
			observed, err := executor.Inspect(t.Context(), expected)
			if err != nil || observed != proof || !slices.Equal(engine.actions, want) {
				t.Fatalf("read-only reconciliation changed the runtime: %+v, %v", observed, err)
			}
		})
	}
}

func TestPostgresRollbackFenceNeverRepeatsAnUnresolvedAction(t *testing.T) {
	for _, unresolved := range []Action{DisableRestart, RequestShutdown} {
		t.Run(string(unresolved), func(t *testing.T) {
			executor, engine, expected := fixture(t, Postgres)
			if unresolved == RequestShutdown {
				engine.container.HostConfig.RestartPolicy = container.RestartPolicy{
					Name: container.RestartPolicyDisabled,
				}
			}
			admit := func(ctx context.Context, action Action, target Target) (bool, error) {
				return action != unresolved, engine.record(ctx, action, target)
			}
			proof, err := executor.FencePostgresRollback(
				t.Context(),
				expected,
				admit,
				func(context.Context) error { return nil },
			)
			if err == nil || proof.Fenced() || slices.Contains(engine.actions, string(unresolved)) {
				t.Fatalf(
					"replayed admission performed an unresolved Docker action: %+v, %v, %v",
					proof,
					err,
					engine.actions,
				)
			}
		})
	}
}

func TestPostgresRollbackFenceResumesAfterRestartExclusionWithFreshShutdown(t *testing.T) {
	executor, engine, expected := fixture(t, Postgres)
	interrupted := errors.New("transport interrupted before requesting shutdown admission")
	verify := func(context.Context) error { return nil }
	first := func(ctx context.Context, action Action, target Target) (bool, error) {
		if action == RequestShutdown {
			return false, interrupted
		}
		return true, engine.record(ctx, action, target)
	}
	if _, err := executor.FencePostgresRollback(t.Context(), expected, first, verify); !errors.Is(err, interrupted) {
		t.Fatalf("initial fencing did not stop at the interruption: %v", err)
	}
	beforeResume, err := executor.Inspect(t.Context(), expected)
	if err != nil || beforeResume.Status != Running || !beforeResume.RestartDisabled {
		t.Fatalf("expected the same running candidate with restart disabled: %+v, %v", beforeResume, err)
	}
	resumed := func(ctx context.Context, action Action, target Target) (bool, error) {
		return action == RequestShutdown, engine.record(ctx, action, target)
	}
	proof, err := executor.FencePostgresRollback(t.Context(), expected, resumed, verify)
	want := []string{
		"record: disable_restart",
		"disable_restart",
		"record: disable_restart",
		"record: request_shutdown",
		"request_shutdown",
	}
	if err != nil || !proof.Fenced() || !slices.Equal(engine.actions, want) {
		t.Fatalf("resume did not dispatch only the newly admitted shutdown: %+v, %v, %v", proof, err, engine.actions)
	}
}

func TestPostgresRollbackFenceDoesNotDispatchAfterLostAdmissionAcknowledgement(t *testing.T) {
	for _, lost := range []Action{DisableRestart, RequestShutdown} {
		t.Run(string(lost), func(t *testing.T) {
			executor, engine, expected := fixture(t, Postgres)
			unknown := errors.New("commit outcome was lost to the Agent")
			admitted := make(map[Action]bool)
			admit := func(ctx context.Context, action Action, target Target) (bool, error) {
				if err := engine.record(ctx, action, target); err != nil {
					return false, err
				}
				if admitted[action] {
					return false, nil
				}
				admitted[action] = true
				if action == lost {
					return false, unknown
				}
				return true, nil
			}
			verify := func(context.Context) error { return nil }
			if _, err := executor.FencePostgresRollback(t.Context(), expected, admit, verify); !errors.Is(
				err,
				unknown,
			) {
				t.Fatalf("unknown admission was not surfaced: %v", err)
			}
			if proof, err := executor.FencePostgresRollback(t.Context(), expected, admit, verify); err == nil ||
				proof.Fenced() {
				t.Fatalf("lost ACK was treated as dispatch authority: %+v, %v", proof, err)
			}
			if slices.Contains(engine.actions, string(lost)) {
				t.Fatalf("attempted Docker write for an unresolved admission: %v", engine.actions)
			}
			if lost == DisableRestart && admitted[RequestShutdown] {
				t.Fatal("requested shutdown before observing restart exclusion")
			}
		})
	}
}

func TestPostgresRollbackFenceDoesNotShutdownAfterOriginalFenceIsLost(t *testing.T) {
	executor, engine, expected := fixture(t, Postgres)
	admit := func(ctx context.Context, action Action, target Target) (bool, error) {
		return true, engine.record(ctx, action, target)
	}
	proof, err := executor.FencePostgresRollback(t.Context(), expected, admit, func(context.Context) error {
		if engine.container.HostConfig.RestartPolicy.Name == container.RestartPolicyDisabled {
			return errors.New("original reappeared as a writer")
		}
		return nil
	})
	if err == nil || proof.Fenced() ||
		!slices.Equal(engine.actions, []string{"record: disable_restart", "disable_restart"}) {
		t.Fatalf("lost original authority resulted in candidate shutdown: %+v, %v, %v", proof, err, engine.actions)
	}
}

func TestPostgresRollbackCandidateReadbackRequiresExactEndpointThenDetachment(t *testing.T) {
	executor, daemon, selected, target := missingFixture(t)
	target.Engine = Postgres
	candidate := DirectStartedCandidate{StartedAt: target.StartedAt, NetworkID: daemon.consumer.ID,
		EndpointID: strings.Repeat("3", 64), Address: netip.MustParseAddr("10.93.1.3"),
		DormantCandidate: DormantCandidate{ContainerID: target.ContainerID, ImageID: target.ImageID,
			ComposeName: target.ComposeName, AppliedPlanID: target.AppliedPlanID, RenderGeneration: target.RenderGeneration,
			ConfigSHA256: sha256.Sum256([]byte("exact accepted Compose config")),
			Volume:       AbsenceVolume{ID: target.DataVolumeID, Key: target.DataVolumeKey}}}
	entry := daemon.container
	entry.State.FinishedAt = "0001-01-01T00:00:00Z"
	entry.Config.Labels["com.docker.compose.config-hash"] = hex.EncodeToString(candidate.ConfigSHA256[:])
	entry.HostConfig.NetworkMode = container.NetworkMode(daemon.consumer.Name)
	entry.Mounts[0].Destination = Postgres.DataPath()
	entry.NetworkSettings = &container.NetworkSettings{Networks: make(map[string]*network.EndpointSettings)}
	attachToNetwork(
		&daemon.consumer,
		&entry,
		candidate.EndpointID,
		candidate.Address.String(),
		backingendpoint.New(target.ServiceID),
	)
	entry.NetworkSettings.Networks[daemon.consumer.Name].Aliases = []string{backingendpoint.New(target.ServiceID)}
	daemon.containers[entry.ID] = entry
	if got, err := executor.InspectPostgresRollbackCandidate(t.Context(), target, candidate, selected.ConsumerNetwork.ID, false); err != nil ||
		got.Status != Running {
		t.Fatalf("exact accepted PostgreSQL endpoint was not recognized: %+v, %v", got, err)
	}
	daemon.finishStop()
	entry.HostConfig.RestartPolicy = container.RestartPolicy{Name: container.RestartPolicyDisabled}
	if got, err := executor.InspectPostgresRollbackCandidate(t.Context(), target, candidate, selected.ConsumerNetwork.ID, true); err == nil ||
		got.Fenced() {
		t.Fatal("candidate fence was accepted while the old network endpoint remained attached")
	}
	delete(daemon.consumer.Containers, entry.ID)
	delete(entry.NetworkSettings.Networks, daemon.consumer.Name)
	if got, err := executor.InspectPostgresRollbackCandidate(t.Context(), target, candidate, selected.ConsumerNetwork.ID, true); err != nil ||
		got.Status != Exited ||
		!got.Fenced() {
		t.Fatalf("exact clean stop and detached endpoint were not readable without writes: %+v, %v", got, err)
	}
	entry.Config.Labels["com.docker.compose.config-hash"] = strings.Repeat("d", 64)
	if got, err := executor.InspectPostgresRollbackCandidate(t.Context(), target, candidate, selected.ConsumerNetwork.ID, true); err == nil ||
		got.Fenced() {
		t.Fatal("candidate fence was accepted from a changed Compose runtime")
	}
}
