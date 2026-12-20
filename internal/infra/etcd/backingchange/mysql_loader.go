package backingchange

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func mysqlLoaderKey(workID string) string { return CandidateLaunchKey(workID) + "/mysql-loader" }

// PrepareMySQLLoader records exactly one MySQL Shell writer under the
// acknowledged candidate boot and original VerifyCandidate grant. The
// Controller joins the exact authenticated session before committing.
// A nil observation only looks up the original checkpoint.
func (repository *Repository) PrepareMySQLLoader(ctx context.Context, ref AttemptRef, revision int64,
	request *agentpb.BackingChangeLaunchRequest, observed *executionplan.MySQLLoaderObservation, at time.Time,
) (PreparedCandidateCheckpoint[executionplan.MySQLLoaderObservation], error) {
	var zero PreparedCandidateCheckpoint[executionplan.MySQLLoaderObservation]
	if !request.GetLookup() {
		return zero, conflict("MySQL loader requires a lookup of the recorded boot launch")
	}
	launch, err := repository.PrepareCandidateLaunch(ctx, ref, revision, request, at)
	if err != nil {
		return zero, err
	}
	if launch.Launch.GetMysql() == nil || launch.LaunchRevision <= 0 {
		return zero, conflict("MySQL loader requires a durable isolated boot launch")
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	inputs, _, err := repository.ReadInstanceInputs(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	plan := loaded.state.Plan
	if loaded.state.Cutover.Pending == nil {
		return zero, conflict("MySQL loader has no active candidate grant")
	}
	artifact, err := executionplan.OpenBackingInstanceRestoreCandidateArtifact(
		loaded.view.Attempt.Attempt, plan, *loaded.state.Cutover.Pending, inputs.Artifact)
	if err != nil {
		return zero, err
	}
	runtime, err := executionplan.OpenBackingInstanceRuntime(inputs.Runtime, plan)
	if err != nil {
		return zero, err
	}
	validate := func(observation executionplan.MySQLLoaderObservation) error {
		return executionplan.ValidateMySQLLoaderObservation(
			observation, launch.Launch, loaded.view.Attempt.Attempt, plan, artifact, runtime, at)
	}
	return prepareCandidateCheckpoint(ctx, repository, launch.Change, mysqlLoaderKey(ref.WorkID),
		revision, launch.LaunchRevision, observed, validate)
}
