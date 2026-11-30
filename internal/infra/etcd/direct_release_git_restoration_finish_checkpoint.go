package etcd

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"time"

	"github.com/AlanD20/groundplane/internal/common/releaseexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releasework"
	"github.com/AlanD20/groundplane/internal/infra/etcd/runtimeconfiguration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

var gitCompensationPhases = [...]releaseexecution.RecoveryPhase{
	releaseexecution.QuiesceForward, releaseexecution.InspectFailedRuntime, releaseexecution.RestoreConfiguration,
	releaseexecution.RestoreServingRuntime, releaseexecution.RemoveFailedCandidate, releaseexecution.VerifyRestoration,
}

func (ledger *ReleaseLedger) readGitRestorationTerminalCheckpoint(ctx context.Context, view workqueue.View,
	settled workqueue.AttemptSnapshot, sources GitReleaseRestorationSources,
) (workexecution.Checkpoint, []keyvalue.Condition, error) {
	var empty workexecution.Checkpoint
	attempt := settled.Attempt
	keys := []string{workqueue.CheckpointKey(attempt.ID), releasework.RecoveryKey(attempt.ID)}
	rows, err := readGitCompensationRows(ctx, ledger, keys, view.ReadRevision)
	if err != nil {
		return empty, nil, err
	}
	defer keyvalue.ClearValues(rows)
	if rows[0].ModRevision != rows[1].ModRevision || rows[0].ModRevision >= settled.Revision {
		return empty, nil, invalidGitReleaseRestoration(
			"Git compensation checkpoint did not precede its terminal settlement",
		)
	}
	checkpoint, err := workqueue.DecodeCheckpoint(rows[0].Value)
	if err != nil || attempt.Result == nil || checkpoint.Evidence != *attempt.Result {
		return empty, nil, invalidGitReleaseRestoration("Git compensation has no exact terminal checkpoint")
	}
	record, err := recordcodec.Decode[releasework.RecoveryRecord](rows[1].Value, "release-work-recovery")
	if err != nil {
		return empty, nil, err
	}
	input, retry, err := ledger.gitRestorationTerminalInput(ctx, view, attempt, sources)
	if err != nil {
		return empty, nil, err
	}
	report := record.Report
	if record.Group != nil || !releaseexecution.EqualGitRestoration(record.Git, input.Git) ||
		record.ForwardAttemptID != input.Forward.ID || input.Forward.Result == nil || record.SourceResult != *input.Forward.Result ||
		!releaseexecution.EqualRestorationInterruption(record.Interruption, input.Interruption) ||
		record.Disposition != input.Disposition || record.ActiveHookID != "" || record.HookServingReleaseID != "" ||
		report.Ack != nil || report.Progress.Phase != releaseexecution.RecoveryComplete || report.Progress.InFlight ||
		report.Progress.HookCount != 0 || attempt.FinishedAt == nil || report.Progress.UpdatedAt.After(*attempt.FinishedAt) {
		return empty, nil, invalidGitReleaseRestoration(
			"Git compensation checkpoint differs from its sealed native ancestry",
		)
	}
	expected, err := report.Checkpoint(input)
	if err != nil || !releaseexecution.EqualCheckpoint(expected, checkpoint) {
		return empty, nil, invalidGitReleaseRestoration(
			"Git compensation terminal evidence differs from the saved native cursor",
		)
	}
	effects, err := ledger.readGitCompensationEffects(
		ctx,
		view,
		record,
		input,
		sources.Release.Input.Configuration,
		rows[0].ModRevision,
	)
	if err != nil {
		return empty, nil, err
	}
	guards := append(retry,
		keyvalue.Condition{Key: keys[0], ModRevision: rows[0].ModRevision},
		keyvalue.Condition{Key: keys[1], ModRevision: rows[1].ModRevision},
	)
	return checkpoint, append(guards, effects...), nil
}

func (ledger *ReleaseLedger) gitRestorationTerminalInput(ctx context.Context, view workqueue.View,
	settled workexecution.Attempt, sources GitReleaseRestorationSources,
) (releaseexecution.RecoveryInput, []keyvalue.Condition, error) {
	var empty releaseexecution.RecoveryInput
	authority, err := GitReleaseRestorationAuthority(view.Task.Task, sources)
	if err != nil {
		return empty, nil, err
	}
	// Reconstruct only the historical envelope hashed before Finish. It has
	// no machine payload and cannot authorize another effect.
	historical := settled
	historical.FinishedAt, historical.Result, historical.Outcome = nil, nil, ""
	input := releaseexecution.RecoveryInput{
		Input: releaseexecution.Input{Attempt: historical}, Forward: sources.Source.Attempt, Git: authority,
		Disposition: agentpb.WorkReleaseRecoveryDisposition_WORK_RELEASE_RECOVERY_DISPOSITION_RESTORE_CAPTURED,
	}
	var conditions []keyvalue.Condition
	if historical.Direction == workexecution.Recovery {
		if historical.Number < 2 {
			return empty, nil, invalidGitReleaseRestoration("Git compensation Retry has no preceding failed attempt")
		}
		failure, err := ledger.LoadGitReleaseRestorationFailure(
			ctx,
			view,
			historical.Number-1,
			input.Forward,
			*authority,
		)
		if err != nil {
			return empty, nil, err
		}
		input.Interruption, conditions = &failure.Interruption, failure.Conditions
	}
	if err := input.ValidateIdentity(); err != nil {
		return empty, nil, err
	}
	return input, conditions, nil
}

func (ledger *ReleaseLedger) readGitCompensationEffects(
	ctx context.Context,
	view workqueue.View,
	record releasework.RecoveryRecord,
	input releaseexecution.RecoveryInput,
	capture runtimeconfiguration.WorkCapture,
	checkpointRevision int64,
) ([]keyvalue.Condition, error) {
	keys := make([]string, len(gitCompensationPhases))
	for index, proof := range record.Proofs {
		boundary := record.Boundaries[index]
		if index >= len(keys) {
			if proof != nil || boundary != nil {
				return nil, invalidGitReleaseRestoration("Git compensation has unexpected native effect stages")
			}
			continue
		}
		if proof == nil || boundary == nil || boundary.Ack == nil || !boundary.Progress.InFlight ||
			boundary.Progress.Phase != gitCompensationPhases[index] || boundary.Progress.Sequence != uint64(index)*2+1 ||
			index != 0 &&
				(boundary.Progress.Evidence == nil || *boundary.Progress.Evidence != *record.Proofs[index-1]) {
			return nil, invalidGitReleaseRestoration("Git compensation is missing its exact native effect stages")
		}
		keys[index] = releasework.RecoveryEffectKey(input.Input.Attempt.ID, boundary.Progress.Sequence)
	}
	terminal := record.Report.Progress.Evidence
	if terminal == nil || *terminal != *record.Proofs[len(keys)-1] {
		return nil, invalidGitReleaseRestoration(
			"Git compensation final checkpoint does not name its verified restoration",
		)
	}
	rows, err := readGitCompensationRows(ctx, ledger, keys, view.ReadRevision)
	if err != nil {
		return nil, err
	}
	defer keyvalue.ClearValues(rows)
	guards := make([]keyvalue.Condition, len(keys))
	var previous time.Time
	// This is the native configuration evidence digest of the captured
	// destination slice. The checkpoint contains no file values.
	destinations, err := json.Marshal(capture.Destinations)
	if err != nil {
		return nil, err
	}
	digest := sha256.Sum256(destinations)
	selected := hex.EncodeToString(digest[:])
	for index, value := range rows {
		boundary := *record.Boundaries[index]
		evidence, err := releaseexecution.DecodeRecoveryEffectEnvelope(
			input,
			boundary,
			value.Value,
			*record.Proofs[index],
		)
		if err != nil || value.ModRevision >= checkpointRevision || boundary.Progress.UpdatedAt.Before(previous) ||
			evidence.RecordedAt.After(record.Report.Progress.UpdatedAt) {
			return nil, invalidGitReleaseRestoration("Git compensation contains stale or substituted native evidence")
		}
		switch boundary.Progress.Phase {
		case releaseexecution.RestoreConfiguration:
			configuration := evidence.Result.Configuration
			if !matchesGitRestoredConfigurationProof(configuration, capture.Prior) ||
				configuration.SelectionSHA256 != selected {
				return nil, invalidGitReleaseRestoration("Git compensation did not restore the accepted configuration")
			}
		case releaseexecution.VerifyRestoration:
			final := evidence.Result
			exactConfiguration := matchesGitRestoredConfigurationProof(final.Configuration, capture.Prior) &&
				final.Configuration.SelectionSHA256 == selected
			runtime := final.Runtime
			exactRuntime := runtime != nil && runtime.Inventory == nil && runtime.Inspection &&
				runtime.AttemptID == input.Input.Attempt.ID && runtime.StageID == boundary.StageID &&
				runtime.Phase == releaseexecution.VerifyRestoration &&
				!runtime.ObservedAt.Before(
					boundary.Progress.UpdatedAt,
				) && !runtime.ObservedAt.After(evidence.RecordedAt)
			if !exactConfiguration || !exactRuntime {
				return nil, invalidGitReleaseRestoration(
					"Git compensation final verification does not prove restored files and runtime",
				)
			}
		}
		previous = evidence.RecordedAt
		guards[index] = keyvalue.Condition{Key: keys[index], ModRevision: value.ModRevision}
	}
	return guards, nil
}

func matchesGitRestoredConfigurationProof(proof *releaseexecution.RecoveryConfigurationProof,
	prior *runtimeconfiguration.Reference,
) bool {
	if proof == nil || len(proof.SelectionSHA256) != 64 {
		return false
	}
	if prior == nil {
		return proof.Absent && proof.Configuration == nil
	}
	config := proof.Configuration
	return !proof.Absent && config != nil && config.ID == prior.ID && config.EnvironmentID == prior.EnvironmentID &&
		config.Generation == prior.Generation && config.SHA256 == prior.SHA256 && config.SelectionSHA256 == proof.SelectionSHA256
}

func readGitCompensationRows(
	ctx context.Context,
	ledger *ReleaseLedger,
	keys []string,
	revision int64,
) ([]*keyvalue.KeyValue, error) {
	read, err := ledger.store.GetMany(ctx, keyvalue.GetManyRequest{Keys: keys, Revision: revision})
	if err != nil {
		return nil, err
	}
	if read == nil {
		return nil, invalidGitReleaseRestoration("Git compensation retained evidence is missing")
	}
	if read.ReadRevision != revision || len(read.Values) != len(keys) {
		keyvalue.ClearValues(read.Values)
		return nil, invalidGitReleaseRestoration("Git compensation evidence revision is incomplete")
	}
	for index, row := range read.Values {
		if row == nil || row.Key != keys[index] || row.ModRevision <= 0 || row.ModRevision > revision {
			keyvalue.ClearValues(read.Values)
			return nil, invalidGitReleaseRestoration("Git compensation evidence changed before Task finish")
		}
	}
	return read.Values, nil
}
