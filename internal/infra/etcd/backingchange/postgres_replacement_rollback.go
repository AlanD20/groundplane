package backingchange

import (
	"context"
	"slices"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

// PostgresReplacementAccessRollback is the validated predecessor scope and its
// prospective atomic reverse publication. Admission returns no mutations.
type PostgresReplacementAccessRollback struct {
	TaskID              string
	Plan                workexecution.Input
	Consumers           workexecution.Input
	PublicationRevision int64
	Environments        []string
	Guards              []keyvalue.Condition
	Mutations           []keyvalue.Mutation
}

func (repository *Repository) ReadPostgresReplacementAccessRollback(ctx context.Context,
	forwardWorkID string, revision int64,
) (PostgresReplacementAccessRollback, error) {
	return repository.postgresReplacementAccessRollback(ctx, forwardWorkID, revision, false)
}

func (repository *Repository) PreparePostgresReplacementAccessRollback(ctx context.Context,
	forwardWorkID string, revision int64,
) (PostgresReplacementAccessRollback, error) {
	return repository.postgresReplacementAccessRollback(ctx, forwardWorkID, revision, true)
}

// RequireSettledPostgresRestoreAccess verifies the co-commit for successful
// logical replacement acknowledgments, including delivery replay.
func (repository *Repository) RequireSettledPostgresRestoreAccess(
	ctx context.Context,
	authority workqueue.ResumeView,
) error {
	task, attempt := authority.Work.Task.Task, authority.Attempt.Attempt
	logicalWorkID := ids.DeriveAt(
		ids.KindWorkItem,
		task.CreatedAt,
		task.ID,
		workqueue.BackingDatabaseReplacementPreparationKind,
	)
	if attempt.WorkItemID != logicalWorkID {
		return nil
	}
	revision := authority.Work.ReadRevision
	ref := AttemptRef{TaskID: attempt.TaskID, WorkID: logicalWorkID, AttemptID: attempt.ID, Executor: attempt.Executor}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return err
	}
	if loaded.state.Plan.Operation != change.ReplaceWithDatabase ||
		loaded.view.Attempt.Revision != authority.Attempt.Revision ||
		attempt.FinishedAt == nil ||
		attempt.Outcome != workexecution.Succeeded ||
		attempt.Result == nil {
		return conflict("logical PostgreSQL access history requires the exact successful attempt")
	}
	key := PostgresServingPublicationKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return err
	}
	defer keyvalue.ClearValues(rows)
	publication, err := decode[PostgresServingPublication](postgresServingPublicationKind, rows[0], key, revision)
	if err != nil || rows[0].ModRevision != authority.Attempt.Revision || publication.Attempt != ref ||
		publication.ServiceID != loaded.state.Plan.Service || publication.ServingProof != *attempt.Result {
		return conflict("logical PostgreSQL access history lacks its successful serving publication")
	}
	_, err = repository.requirePostgresReplacementHistory(ctx, ref, revision, loaded.state, publication, rows[0])
	return err
}

func (repository *Repository) postgresReplacementAccessRollback(ctx context.Context,
	forwardWorkID string, revision int64, restore bool,
) (PostgresReplacementAccessRollback, error) {
	var zero PostgresReplacementAccessRollback
	if ids.Validate(ids.KindWorkItem, forwardWorkID) != nil || revision <= 0 {
		return zero, conflict("logical PostgreSQL rollback requires a fixed forward publication")
	}
	publicationKey, historyKey := PostgresServingPublicationKey(
		forwardWorkID,
	), postgresReplacementAccessKey(
		forwardWorkID,
	)
	published, err := repository.readExact(ctx, revision, publicationKey, historyKey)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(published)
	publication, err := decode[PostgresServingPublication](
		postgresServingPublicationKind,
		published[0],
		publicationKey,
		revision,
	)
	if err != nil {
		return zero, err
	}
	history, err := decodePostgresReplacementAccessHistory(publication, published[0], published[1], forwardWorkID)
	if err != nil {
		return zero, err
	}
	defer history.clear()
	row := published[1]

	keys := make([]string, len(history.Rows))
	for index, row := range history.Rows {
		keys[index] = row.Key
	}
	current, err := repository.readExact(ctx, revision, keys...)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(current)
	result := PostgresReplacementAccessRollback{
		TaskID:              history.TaskID,
		Plan:                history.Plan,
		Consumers:           history.Consumers,
		PublicationRevision: row.ModRevision,
		Environments:        history.Environments,
	}
	result.Guards = append(result.Guards, keyvalue.Condition{Key: publicationKey, ModRevision: row.ModRevision},
		keyvalue.Condition{Key: historyKey, ModRevision: row.ModRevision})
	for index, saved := range history.Rows {
		value := current[index]
		condition, err := postgresReplacementRollbackCondition(saved, value, row.ModRevision)
		if err != nil {
			return zero, err
		}
		result.Guards = append(result.Guards, condition)
	}
	if restore {
		for _, saved := range history.Rows {
			if !saved.Unchanged {
				result.Mutations = append(
					result.Mutations,
					keyvalue.Mutation{Type: keyvalue.MutationPut, Key: saved.Key,
						Value: slices.Clone(saved.Prior)},
				)
			}
		}
	}
	return result, nil
}

func decodePostgresReplacementAccessHistory(
	publication PostgresServingPublication,
	publicationRow, row *keyvalue.KeyValue,
	forwardWorkID string,
) (history postgresReplacementAccessHistory, resultErr error) {
	historyKey := postgresReplacementAccessKey(forwardWorkID)
	if publication.Attempt.WorkID != forwardWorkID || publication.Attempt.validate() != nil ||
		!recordcodec.ValidSHA256(publication.ReplacementAccessSHA256) || publicationRow.Version != 1 ||
		row == nil || row.Key != historyKey || row.Version != 1 || row.ModRevision != publicationRow.ModRevision ||
		len(
			row.Value,
		) > keyvalue.MaximumBytes || evidence(row.Value, publication.ServingProof).SHA256 != publication.ReplacementAccessSHA256 {
		return history, conflict("logical PostgreSQL rollback lost the exact committed access ancestry")
	}
	decoded, err := recordcodec.Decode[postgresReplacementAccessHistory](row.Value, postgresReplacementAccessKind)
	if err != nil {
		return history, err
	}
	history = decoded
	defer func() {
		if resultErr != nil {
			history.clear()
		}
	}()
	if history.TaskID != publication.Attempt.TaskID || history.WorkID != forwardWorkID ||
		history.Plan.Validate() != nil ||
		history.Plan.ID != publication.ServingProof.ID ||
		history.Consumers.Validate() != nil ||
		len(history.Environments) == 0 ||
		len(history.Environments) > backupruntime.MaxDatabaseRestoreConsumers+1 ||
		len(history.Rows) == 0 ||
		len(history.Rows) > keyvalue.MaximumDirectPostgresRestoreOperationsPerArm-2 {
		return history, conflict("logical PostgreSQL rollback ancestry differs from the forward publication")
	}
	previous := ""
	for _, environment := range history.Environments {
		if ids.Validate(ids.KindEnvironment, environment) != nil || environment <= previous {
			return history, conflict("logical PostgreSQL rollback ancestry contains invalid affected environments")
		}
		previous = environment
	}

	return history, nil
}

// Task finish and collection need the immutable co-commit, even if a later
// rollback or independent change has already advanced the live Attach rows.
func (repository *Repository) requirePostgresReplacementHistory(ctx context.Context, ref AttemptRef, revision int64,
	state storedState, publication PostgresServingPublication, publicationRow *keyvalue.KeyValue,
) ([]keyvalue.Condition, error) {
	if state.Plan.Operation != change.ReplaceWithDatabase {
		if publication.ReplacementAccessSHA256 != "" {
			return nil, conflict("physical PostgreSQL restore unexpectedly contains logical access ancestry")
		}
		return nil, nil
	}
	key := postgresReplacementAccessKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return nil, err
	}
	defer keyvalue.ClearValues(rows)
	history, err := decodePostgresReplacementAccessHistory(publication, publicationRow, rows[0], ref.WorkID)
	if err != nil {
		return nil, err
	}
	defer history.clear()
	if history.Plan != state.Cutover.Plan || history.Consumers != state.Plan.Consumers ||
		!slices.Contains(history.Environments, state.Plan.Environment) {
		return nil, conflict("logical PostgreSQL access history differs from its terminal plan")
	}
	return []keyvalue.Condition{{Key: key, ModRevision: rows[0].ModRevision}}, nil
}

func postgresReplacementRollbackCondition(saved postgresReplacementRow, value *keyvalue.KeyValue,
	publicationRevision int64,
) (keyvalue.Condition, error) {
	condition := keyvalue.Condition{Key: saved.Key}
	if saved.Key == "" || saved.PriorRevision <= 0 || saved.PriorRevision >= publicationRevision ||
		saved.Unchanged != (len(saved.Prior) == 0) || saved.Unchanged && saved.CurrentSHA256 == "" {
		return condition, conflict("logical PostgreSQL rollback has invalid predecessor lineage")
	}
	if saved.CurrentSHA256 == "" {
		if value != nil {
			return condition, conflict("logical PostgreSQL rollback access changed after publication")
		}
		return condition, nil
	}
	condition.ModRevision = publicationRevision
	if saved.Unchanged {
		condition.ModRevision = saved.PriorRevision
	}
	if value == nil || value.Key != saved.Key ||
		!matchesCandidateAccessRecord(value, condition.ModRevision, saved.CurrentSHA256) {
		return condition, conflict("logical PostgreSQL rollback access changed after publication")
	}
	return condition, nil
}
