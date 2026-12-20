package backingservices

import (
	"context"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

type ManagedPostgresTerminalPromotion struct {
	Topology        change.ManagedPostgresTopology
	Previous        ManagedPostgresPreviousInstallation
	Authority       change.ManagedEndpointAuthority
	Switch          change.ManagedEndpointSwitchReport
	SwitchRevision  int64
	ServingRevision int64
	RestartRevision int64
	RestartProof    workexecution.Input
	Condition       keyvalue.Condition
}

// ReadManagedPostgresTerminalPromotion reopens the promotion committed with this
// terminal attempt. The mutable installation and applied head can advance before
// the public Task finishes, so this read uses the retained witness at revision.
func ReadManagedPostgresTerminalPromotion(ctx context.Context, store interface {
	GetMany(context.Context, keyvalue.GetManyRequest) (*keyvalue.GetManyResult, error)
}, projectID string, terminal workqueue.AttemptSnapshot, revision int64) (ManagedPostgresTerminalPromotion, error) {
	var zero ManagedPostgresTerminalPromotion
	attempt := terminal.Attempt
	if store == nil || keyvalue.ValidateContext(ctx) != nil || ids.Validate(ids.KindProject, projectID) != nil ||
		attempt.Validate() != nil || attempt.Direction != workexecution.Forward || attempt.Executor.Executor != workexecution.Agent ||
		attempt.Outcome != workexecution.Succeeded || attempt.StartedAt == nil || attempt.FinishedAt == nil || attempt.Result == nil ||
		terminal.Revision <= 0 || revision < terminal.Revision {
		return zero, invalidManagedPostgresInstallation()
	}
	key := ManagedPostgresPromotionKey(projectID, attempt.TaskID)
	read, err := store.GetMany(ctx, keyvalue.GetManyRequest{Keys: []string{key}, Revision: revision})
	if err != nil {
		return zero, err
	}
	if read == nil {
		return zero, invalidManagedPostgresInstallation()
	}
	defer keyvalue.ClearValues(read.Values)
	if read.ReadRevision != revision || len(read.Values) != 1 {
		return zero, invalidManagedPostgresInstallation()
	}
	row := read.Values[0]
	if row == nil || row.Key != key || row.Version != 1 || row.ModRevision != terminal.Revision {
		return zero, invalidManagedPostgresInstallation()
	}
	record, err := recordcodec.Decode[managedPostgresPromotion](row.Value, managedPostgresPromotionKind)
	if err != nil || record.Plan.BackingProject != projectID || record.HeadRevision >= row.ModRevision ||
		record.RestartRevision >= row.ModRevision || !matchesManagedPostgresPromotionAttempt(record.Terminal, attempt) {
		return zero, invalidManagedPostgresInstallation()
	}
	topology, err := managedPromotedPostgresTopology(record)
	if err != nil {
		return zero, err
	}
	return ManagedPostgresTerminalPromotion{Topology: topology, Previous: record.Previous, Authority: record.Authority,
		Switch: record.Switch, SwitchRevision: record.SwitchRevision, ServingRevision: record.ServingRevision,
		RestartRevision: record.RestartRevision, RestartProof: record.Serving.RestartProof,
		Condition: keyvalue.Condition{Key: key, ModRevision: row.ModRevision}}, nil
}

func matchesManagedPostgresPromotionAttempt(saved, terminal workexecution.Attempt) bool {
	return workexecution.SameAssignment(saved, terminal) && saved.Outcome == terminal.Outcome &&
		saved.StartedAt != nil && saved.StartedAt.Equal(*terminal.StartedAt) &&
		saved.FinishedAt != nil && saved.FinishedAt.Equal(*terminal.FinishedAt) && saved.Result != nil && *saved.Result == *terminal.Result
}
