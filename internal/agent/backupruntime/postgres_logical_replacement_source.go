package backupruntime

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/agent/backupartifact"
	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/backupstage"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

// PostgresLogicalReplacementSource owns a verified custom dump read handle.
// The dispatcher must retain the private source staging lease through import.
type PostgresLogicalReplacementSource struct {
	artifact *backupstage.Artifact
	evidence backupstage.ArtifactEvidence
	logical  *agentpb.BackupPostgresLogicalReplacement
	deadline time.Time
}

// StagePostgresLogicalReplacement verifies the complete immutable logical
// object before returning a reader and its release function. The caller must
// release the source after the import finishes. Only the exact started
// VerifyCandidate grant can enter this path.
func StagePostgresLogicalReplacement(
	ctx context.Context,
	bound executionplan.BoundBackingChange,
	started workexecution.Attempt,
	effect backingchange.Effect,
	revision int64,
	download func(context.Context) (backupartifact.DownloadInput, func(), error),
) (_ *PostgresLogicalReplacementSource, _ func(), resultErr error) {
	if ctx == nil || download == nil {
		return nil, nil, invalidPostgresInstanceCandidate()
	}
	if err := validateLogicalPostgresCandidateAuthority(bound, started, effect, revision, time.Now()); err != nil {
		return nil, nil, err
	}
	authority, err := backupartifact.NewPostgresLogicalReplacementAuthority(bound.Plan, bound.Artifact)
	if err != nil {
		return nil, nil, err
	}
	ctx, cancel := context.WithDeadline(ctx, started.Deadline)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	input, release, err := download(ctx)
	defer func() {
		if resultErr != nil && release != nil {
			release()
		}
	}()
	if err != nil {
		return nil, nil, err
	}
	if input.Authority != nil {
		return nil, nil, invalidPostgresInstanceCandidate()
	}
	input.Authority = authority
	staged, err := backupartifact.Download(ctx, input)
	if err != nil {
		return nil, nil, err
	}
	if staged.Source == nil || staged.SourceEvidence.Name != executionplan.BackupSourceStagingFinal {
		return nil, nil, invalidPostgresInstanceCandidate()
	}
	return &PostgresLogicalReplacementSource{artifact: staged.Source, evidence: staged.SourceEvidence,
		logical: proto.CloneOf(
			bound.Artifact.GetPostgresLogicalReplacement(),
		), deadline: started.Deadline}, release, nil
}

func validateLogicalPostgresCandidateAuthority(bound executionplan.BoundBackingChange, started workexecution.Attempt,
	effect backingchange.Effect, revision int64, now time.Time,
) error {
	if revision <= 0 || bound.Plan.Operation != backingchange.ReplaceWithDatabase || started.Validate() != nil ||
		started.Executor.Executor != workexecution.Agent || !workexecution.SameAssignment(bound.Attempt, started) ||
		started.Direction != workexecution.Forward || started.StartedAt == nil || started.FinishedAt != nil ||
		now.Before(
			*started.StartedAt,
		) || !now.Before(started.Deadline) || effect.Step != backingchange.VerifyCandidate ||
		len(bound.Cutover.Receipts) != 0 || bound.Cutover.Plan != started.Input ||
		(bound.Cutover.Pending == nil) != (bound.PendingGrantRevision == 0) ||
		bound.Cutover.Pending != nil && (*bound.Cutover.Pending != effect || bound.PendingGrantRevision != revision) {
		return invalidPostgresInstanceCandidate()
	}
	first, err := (backingchange.Cutover{Plan: started.Input}).Begin(bound.Plan)
	if err != nil || first.Pending == nil || *first.Pending != effect {
		return invalidPostgresInstanceCandidate()
	}
	return nil
}

// ReadArchive opens the exact confined plaintext inode. The import callback
// requires EOF and the same digest and byte count from its PostgreSQL tool.
func (source *PostgresLogicalReplacementSource) ReadArchive(
	ctx context.Context,
	read func(context.Context, *backupstage.ArtifactReader, backupstage.ArtifactEvidence, *agentpb.BackupPostgresLogicalReplacement) error,
) (resultErr error) {
	if source == nil || source.artifact == nil || source.logical == nil || ctx == nil || read == nil {
		return invalidPostgresInstanceCandidate()
	}
	ctx, cancel := context.WithDeadline(ctx, source.deadline)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return err
	}
	reader, err := source.artifact.OpenPrefix(ctx)
	if err != nil {
		return err
	}
	defer func() {
		if err := reader.Close(); err != nil {
			resultErr = errs.WrapJoined(errs.KindStorageUnavailable, resultErr, err)
		}
	}()
	return read(ctx, reader, source.evidence, proto.CloneOf(source.logical))
}
