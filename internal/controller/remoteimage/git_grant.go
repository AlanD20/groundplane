package remoteimage

import (
	"context"
	"slices"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/remotefetch"
	"github.com/AlanD20/groundplane/internal/common/remotehost"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/remotehosts"
	"github.com/AlanD20/groundplane/internal/infra/etcd/remoteimages"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const gitAssociationKind = "remote-git-fetch-association"

func gitAssociationKey(serviceID, requestID string) string {
	return "/v1/remote-git-fetch-associations/" + serviceID + "/" + requestID
}

type gitAssociation struct {
	TaskID string `json:"task_id"`
}

func prepareGitAssociation(plan remoteimages.Plan, change *workqueue.Change) error {
	if plan.Git == nil {
		return nil
	}
	key := gitAssociationKey(plan.Git.ServiceID, plan.Git.RequestID)
	value, err := recordcodec.Encode(gitAssociationKind, gitAssociation{TaskID: plan.TaskID})
	if err != nil {
		return err
	}
	change.Conditions = append(change.Conditions, keyvalue.Condition{Key: key})
	change.Mutations = append(change.Mutations, keyvalue.Mutation{Type: keyvalue.MutationPut, Key: key, Value: value})
	return nil
}

func retireGitAssociation(plan keyvalue.Versioned[remoteimages.Plan], change *workqueue.Change) {
	if plan.Record.Git == nil {
		return
	}
	key := gitAssociationKey(plan.Record.Git.ServiceID, plan.Record.Git.RequestID)
	change.Conditions = append(change.Conditions, keyvalue.Condition{Key: key, ModRevision: plan.Revision})
	change.Mutations = append(change.Mutations, keyvalue.Mutation{Type: keyvalue.MutationDelete, Key: key})
}

// AuthorizeStartedGitFetch grants reads of one immutable plan to the current
// enrolled Agent for a durable, active Start. The gateway restricts content to
// descriptors in the plan and binds the stream to the returned Attempt ID.
func (service *Service) AuthorizeStartedGitFetch(ctx context.Context, peer remotehost.Authorization,
	serviceID, requestID string,
) (remoteimages.Plan, string, error) {
	if service.managedGit == nil || !peer.Identity.Valid() || peer.HostRevision <= 0 ||
		ids.Validate(ids.KindService, serviceID) != nil || ids.Validate(ids.KindOperation, requestID) != nil {
		return remoteimages.Plan{}, "", grantDenied()
	}
	key := gitAssociationKey(serviceID, requestID)
	read, err := service.reader.GetMany(ctx, keyvalue.GetManyRequest{Keys: []string{key}})
	if err != nil {
		return remoteimages.Plan{}, "", err
	}
	if read == nil || len(read.Values) != 1 || read.ReadRevision < peer.HostRevision {
		return remoteimages.Plan{}, "", grantDenied()
	}
	defer keyvalue.ClearValues(read.Values)
	value := read.Values[0]
	if value == nil || value.Key != key || value.ModRevision <= 0 || value.ModRevision > read.ReadRevision {
		return remoteimages.Plan{}, "", grantDenied()
	}
	association, err := recordcodec.Decode[gitAssociation](value.Value, gitAssociationKind)
	if err != nil || ids.Validate(ids.KindTask, association.TaskID) != nil {
		return remoteimages.Plan{}, "", grantDenied()
	}
	revision := read.ReadRevision
	plan, err := remoteimages.ReadPlan(ctx, service.reader, association.TaskID, revision)
	if err != nil {
		return remoteimages.Plan{}, "", err
	}
	record := plan.Record
	if record.Git == nil || record.Git.ServiceID != serviceID || record.Git.RequestID != requestID ||
		plan.Revision != value.ModRevision || record.Executor.HostID != peer.Identity.HostID ||
		record.Executor.AgentID != peer.Identity.AgentID {
		return remoteimages.Plan{}, "", grantDenied()
	}
	view, err := service.readStartedGitFetch(ctx, record, revision)
	if err != nil {
		return remoteimages.Plan{}, "", err
	}
	if _, err := service.capture(ctx, view.Work.Task.Task, view.Work.Item.Item, revision); err != nil {
		return remoteimages.Plan{}, "", err
	}
	selected, err := service.resolveGit(ctx, gitPlanInput(record), revision)
	if err != nil {
		return remoteimages.Plan{}, "", err
	}
	peerEnrollment := keyvalue.Condition{Key: remotehosts.Key(peer.Identity.HostID), ModRevision: peer.HostRevision}
	if selected.Identity != record.Executor || !slices.Contains(selected.Conditions, peerEnrollment) ||
		!time.Now().UTC().Before(view.Attempt.Attempt.Deadline) {
		return remoteimages.Plan{}, "", grantDenied()
	}
	return record, view.Attempt.Attempt.ID, nil
}

func (service *Service) readStartedGitFetch(ctx context.Context, plan remoteimages.Plan,
	revision int64,
) (workqueue.ResumeView, error) {
	taskID := plan.TaskID
	task, _, err := service.queue.ReadTask(ctx, taskID, revision)
	if err != nil {
		return workqueue.ResumeView{}, err
	}
	if task.Task.FinishedAt != nil || task.Task.Stop != nil || task.Task.TargetID != plan.Executor.HostID ||
		task.Task.ExpectedItems != 1 || !task.Task.PublicationComplete {
		return workqueue.ResumeView{}, grantDenied()
	}
	workID := ids.DeriveAt(ids.KindWorkItem, task.Task.CreatedAt, taskID, remotefetch.Kind)
	work, err := service.queue.ReadWork(ctx, taskID, workID, revision)
	if err != nil {
		return workqueue.ResumeView{}, err
	}
	item := work.Item.Item
	if item.Phase != workexecution.Running || item.ForwardRevoked || item.ActiveAttemptID == "" {
		return workqueue.ResumeView{}, grantDenied()
	}
	// Executor generations fence process replacement independently of the
	// authenticated enrollment generation checked through the Host revision.
	view, err := service.queue.ReadResumeAt(ctx, taskID, workID, item.ActiveAttemptID, plan.Executor, revision)
	if err != nil {
		return workqueue.ResumeView{}, err
	}
	attempt := view.Attempt.Attempt
	if !view.CurrentExecutor || !view.ActiveAttempt || attempt.Direction != workexecution.Forward ||
		attempt.StartedAt == nil || time.Now().UTC().Before(*attempt.StartedAt) || attempt.FinishedAt != nil {
		return workqueue.ResumeView{}, grantDenied()
	}
	return view, nil
}

func grantDenied() error {
	return errs.New(errs.KindRequestForbidden, "no active managed Git Fetch authorizes this registry read")
}
