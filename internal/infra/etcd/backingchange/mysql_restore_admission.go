package backingchange

import (
	"context"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/attachments"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupplanning"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"google.golang.org/protobuf/proto"
)

func (repository *Repository) readDirectMySQLAdmissionGuards(
	ctx context.Context,
	loaded snapshot,
	inputs InstanceInputs,
	hostID string,
) ([]keyvalue.Condition, error) {
	plan, revision := loaded.state.Plan, loaded.view.Work.ReadRevision
	if plan.Mode != change.Direct {
		return nil, conflict("MySQL restore requires Direct cutover authority")
	}
	runtime, prior, err := inputs.validate(plan, hostID)
	if err != nil {
		return nil, err
	}
	var networkID string
	if prior.Runtime != nil && prior.Runtime.Target.Engine == change.MySQL {
		networkID = prior.Runtime.ConsumerNetworkID
	} else if prior.Absence != nil {
		if len(inputs.Access) != 0 && prior.Absence.ConsumerDockerID == "" {
			return nil, conflict("connected MySQL restore requires the exact surviving consumer network")
		}
		networkID = prior.Absence.ConsumerNetworkID
	} else {
		return nil, conflict("Direct MySQL restore requires its reviewed predecessor or absence evidence")
	}
	guards, err := repository.readDirectMySQLPlacementGuards(ctx, loaded, networkID, hostID, inputs.Access)
	if err != nil {
		return nil, err
	}
	root, err := repository.readMySQLServingRoot(ctx, runtime, revision)
	defer root.Clear()
	if err != nil {
		return nil, err
	}
	if !proto.Equal(root.Pin, runtime.GetMysqlServingRoot()) {
		return nil, conflict("Direct MySQL restore serving root changed after review")
	}
	return append(guards, root.Conditions...), nil
}

func (repository *Repository) readDirectMySQLPlacementGuards(
	ctx context.Context,
	loaded snapshot,
	networkID, hostID string,
	reviewed []backupplanning.InstanceRestoreConsumer,
) ([]keyvalue.Condition, error) {
	plan, revision := loaded.state.Plan, loaded.view.Work.ReadRevision
	key := workqueue.ExecutorKey(workexecution.Identity{Executor: workexecution.Agent, HostID: hostID})
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return nil, err
	}
	defer keyvalue.ClearValues(rows)
	unavailable := errs.New(errs.KindAgentReadinessChanged, "Agent has not reported Direct MySQL restore support")
	if rows[0] == nil || rows[0].Key != key {
		return nil, unavailable
	}
	executor, err := workqueue.DecodeExecutor(rows[0].Value)
	if err != nil || executor.Identity.HostID != hostID || executor.Identity.Executor != workexecution.Agent ||
		!executor.Allows(workexecution.BackingChange) || !executor.BackingMySQLDirect ||
		(loaded.view.ActiveAttempt && (executor.Identity != loaded.view.Attempt.Attempt.Executor || rows[0].ModRevision != loaded.view.ExecutorRevision)) {
		return nil, unavailable
	}
	guards, err := repository.readMySQLCurrentConsumerClosure(ctx, plan, networkID, revision, reviewed)
	if err != nil {
		return nil, err
	}
	return append([]keyvalue.Condition{{Key: key, ModRevision: rows[0].ModRevision}}, guards...), nil
}

func (repository *Repository) readMySQLCurrentConsumerClosure(ctx context.Context, plan change.Plan, networkID string,
	revision int64, reviewed []backupplanning.InstanceRestoreConsumer,
) ([]keyvalue.Condition, error) {
	guard, err := attachments.BackingZoneCreationCondition(ctx, repository.store, networkID, revision)
	if err != nil {
		return nil, err
	}
	guards := []keyvalue.Condition{guard}
	if len(reviewed) != 0 {
		planner := backupplanning.NewPlanner(mysqlAdmissionSnapshot{Store: repository.store, revision: revision})
		selected, err := planner.PrepareInstanceRestoreConsumers(ctx, plan.BackingProject, revision)
		if err != nil {
			return nil, err
		}
		reference, err := InstanceConsumerReference(plan.Consumers.ID, selected.Consumers)
		if err != nil || selected.ReadRevision != revision || reference != plan.Consumers {
			return nil, conflict("Direct MySQL restore consumers changed after review")
		}
		access, err := repository.readPostgresCandidateAccess(ctx, plan, reviewed, revision)
		if err != nil {
			return nil, err
		}
		defer access.Clear()
		if len(access.Credentials) == 0 {
			return nil, conflict("Direct MySQL restore requires the reviewed protected consumer credentials")
		}
		return JoinPostgresCredentialReadConditions(guards, selected.Conditions, access.Conditions)
	}
	for _, prefix := range []string{attachments.AttachBackingProjectPrefix(plan.BackingProject), attachments.AttachBackingServiceKey(plan.Service, "")} {
		read, err := repository.store.Range(ctx, keyvalue.RangeRequest{Prefix: prefix, Limit: 1, Revision: revision})
		if err != nil {
			return nil, err
		}
		if read == nil {
			return nil, conflict("Direct MySQL restore consumer closure is unavailable")
		}
		keyvalue.ClearRangeValues(read.Values)
		if read.ReadRevision != revision || len(read.Values) != 0 || read.More {
			return nil, conflict("Direct MySQL restore requires no current consumers")
		}
		guards = append(guards, keyvalue.Condition{Key: prefix, Prefix: true})
	}
	return guards, nil
}

type mysqlAdmissionSnapshot struct {
	workqueue.Store
	revision int64
}

func (snapshot mysqlAdmissionSnapshot) Get(ctx context.Context, key string) (*keyvalue.GetResult, error) {
	read, err := snapshot.GetMany(ctx, keyvalue.GetManyRequest{Keys: []string{key}, Revision: snapshot.revision})
	if err != nil {
		return nil, err
	}
	if read == nil || read.ReadRevision != snapshot.revision || len(read.Values) != 1 {
		return nil, conflict("MySQL admission could not reopen the reviewed snapshot")
	}
	return &keyvalue.GetResult{Entry: read.Values[0], ReadRevision: read.ReadRevision}, nil
}
