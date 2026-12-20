package backupruntime

import (
	"context"
	"math"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/backupstage"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// PrepareInstanceRestoreSource acquires a bounded source-only stage under the
// exact started attempt and committed VerifyCandidate grant. The dispatcher
// must only call this after the Controller has indexed the grant's recovery
// key. It must clean up through Staging.Cleanup after loading the archive,
// including on cancellation (using context.WithoutCancel for cleanup).
func (state *Staging) PrepareInstanceRestoreSource(ctx context.Context, started workexecution.Attempt,
	plan backingchange.Plan, effect backingchange.Effect, grantRevision int64, encoded []byte,
) (CaptureStage, error) {
	if ctx == nil || state == nil || started.StartedAt == nil || grantRevision <= 0 {
		return CaptureStage{}, invalidInstanceRestoreDownloadAccess()
	}
	ctx, cancel := context.WithDeadline(ctx, started.Deadline)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return CaptureStage{}, err
	}
	artifact, err := executionplan.OpenBackingInstanceRestoreCandidateArtifact(started, plan, effect, encoded)
	if err != nil {
		return CaptureStage{}, err
	}
	point := artifact.GetPointId()
	step, key, err := executionplan.BackingInstanceRestoreStagingIdentity(started.TaskID, started.ID, point)
	if err != nil {
		return CaptureStage{}, err
	}
	evidence := artifact.GetExpectedEvidence()
	plaintext, ciphertext := evidence.GetSourceSizeBytes(), evidence.GetStoredSizeBytes()
	if plaintext == 0 || ciphertext == 0 || ciphertext > math.MaxInt64 || plaintext > math.MaxInt64-ciphertext {
		return CaptureStage{}, errs.New(
			errs.KindStateConflict,
			"Backing Service restore source exceeds its staging bound",
		)
	}
	ids := backupstage.IDs{Task: started.TaskID, Step: step, Point: point}
	state.mu.Lock()
	defer state.mu.Unlock()
	if state.closed {
		return CaptureStage{}, errs.New(errs.KindStateConflict, "Backup staging session is closed")
	}
	disposition := state.sourceRecovery[string(key)]
	if state.active[ids] != nil || state.prepared[ids] != nil || state.held[ids] != nil ||
		disposition != nil && disposition.GetDiscardRecovered() == nil {
		return CaptureStage{}, errs.New(
			errs.KindStateConflict,
			"Retained Backing Service restore source requires startup classification",
		)
	}
	stage, err := state.stager.Prepare(ctx, ids, backupstage.Bounded(plaintext+ciphertext))
	if err != nil {
		return CaptureStage{}, err
	}
	state.active[ids] = stage
	return CaptureStage{IDs: ids, Stage: stage}, nil
}

// RequireInstanceRestoreSourceReleased checks the exact source lease before
// candidate verification is acknowledged. Startup admission has already
// classified every retained entry in this session's confined staging root.
func (state *Staging) RequireInstanceRestoreSourceReleased(started workexecution.Attempt, point string) error {
	if state == nil || started.StartedAt == nil {
		return invalidInstanceRestoreDownloadAccess()
	}
	step, key, err := executionplan.BackingInstanceRestoreStagingIdentity(started.TaskID, started.ID, point)
	if err != nil {
		return err
	}
	ids := backupstage.IDs{Task: started.TaskID, Step: step, Point: point}
	state.mu.Lock()
	defer state.mu.Unlock()
	disposition := state.sourceRecovery[string(key)]
	if state.closed || state.active[ids] != nil || state.prepared[ids] != nil || state.held[ids] != nil ||
		disposition != nil && disposition.GetDiscardRecovered() == nil {
		return errs.New(errs.KindStateConflict, "Backing Service restore source remains staged")
	}
	return nil
}
