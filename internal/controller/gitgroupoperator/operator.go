// Package gitgroupoperator maps human Group Run requests to the native Git Group owner.
package gitgroupoperator

import (
	"context"
	"regexp"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/gitdelivery"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type Native interface {
	ReviewGitGroupDeployment(context.Context, workexecution.Scope, string,
		[]gitdelivery.GroupSourceSelection) (gitdelivery.GroupReview, error)
	StartGitGroupDeployment(context.Context, workexecution.Scope, string, string, string,
		[]gitdelivery.GroupSourceSelection) (gitdelivery.GroupExecution, error)
	GitGroupDeployment(
		context.Context,
		workexecution.Scope,
		string,
		string,
	) (gitdelivery.GroupExecution, []gitdelivery.Run, error)
	StopGitGroupDeployment(context.Context, workexecution.Scope, string, string) (string, error)
}

type Reader interface {
	GetMany(context.Context, keyvalue.GetManyRequest) (*keyvalue.GetManyResult, error)
}

type Operator struct {
	reader Reader
	native Native
	tasks  *workqueue.Repository
}

func New(reader Reader, native Native, tasks *workqueue.Repository) (*Operator, error) {
	if reader == nil || native == nil || tasks == nil {
		return nil, errs.New(
			errs.KindInternal,
			"Release Group Git operation requires native scope, Git delivery and Task storage",
		)
	}
	return &Operator{reader: reader, native: native, tasks: tasks}, nil
}

var (
	operationKeyPattern = regexp.MustCompile(`^[A-Za-z0-9._:-]{16,128}$`)
	gitCommitPattern    = regexp.MustCompile(`^[a-f0-9]{40}$`)
	reviewIDPattern     = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)
)

func (operator *Operator) Review(ctx context.Context, envID, groupID string,
	input api.GitGroupRunSelection,
) (api.GitGroupRunReview, error) {
	var empty api.GitGroupRunReview
	scope, err := operator.scope(ctx, envID, groupID)
	if err != nil {
		return empty, err
	}
	sources, err := selections(input.Sources, false)
	if err != nil {
		return empty, err
	}
	review, err := operator.native.ReviewGitGroupDeployment(ctx, scope, groupID, sources)
	if err != nil {
		return empty, err
	}
	if review.GroupID != groupID {
		return empty, inconsistent()
	}
	output := api.GitGroupRunReview{GroupID: groupID, EnvironmentID: envID, ReviewID: review.ReviewID,
		GroupRevision: review.GroupRevision, DesiredRevision: review.DesiredRevision,
		Sources: make([]api.GitGroupReviewSource, len(review.Sources))}
	for index, source := range review.Sources {
		output.Sources[index] = api.GitGroupReviewSource{
			GitGroupReviewedSource: api.GitGroupReviewedSource{ServiceID: source.ServiceID, Commit: source.Commit},
			BindingRevision:        source.BindingRevision,
		}
	}
	return output, nil
}

func (operator *Operator) Start(
	ctx context.Context, envID, groupID string, input api.GitGroupRunStart, key string,
) (api.GitGroupRunAccepted, error) {
	var empty api.GitGroupRunAccepted
	if !operationKeyPattern.MatchString(key) || !reviewIDPattern.MatchString(input.ReviewID) {
		return empty, errs.New(
			errs.KindValidationFailed,
			"Git Group start requires an exact review and idempotency key",
		)
	}
	scope, err := operator.scope(ctx, envID, groupID)
	if err != nil {
		return empty, err
	}
	supplied := make([]api.GitGroupSourceSelection, len(input.Sources))
	for i, source := range input.Sources {
		supplied[i] = api.GitGroupSourceSelection(source)
	}
	sources, err := selections(supplied, true)
	if err != nil {
		return empty, err
	}
	// The native execution record is both the durable reservation and replay
	// receipt. Its exact review and source selection must match on every replay.
	runID := ids.DeriveAt(ids.KindOperation, time.UnixMilli(1), envID+"/"+groupID+"/"+key, "git-group-run")
	execution, err := operator.native.StartGitGroupDeployment(ctx, scope, groupID, runID, input.ReviewID, sources)
	if err != nil {
		return empty, err
	}
	return accepted(execution, scope, groupID, runID)
}

func (operator *Operator) Stop(ctx context.Context, envID, groupID, runID string) (api.GitGroupRunStop, error) {
	var empty api.GitGroupRunStop
	scope, err := operator.runScope(ctx, envID, groupID, runID)
	if err != nil {
		return empty, err
	}
	taskID, err := operator.native.StopGitGroupDeployment(ctx, scope, groupID, runID)
	if err != nil {
		return empty, err
	}
	if taskID != "" && ids.Validate(ids.KindTask, taskID) != nil {
		return empty, inconsistent()
	}
	return api.GitGroupRunStop{ID: runID, NativeTaskID: taskID}, nil
}

func selections(input []api.GitGroupSourceSelection, resolved bool) ([]gitdelivery.GroupSourceSelection, error) {
	if !resolved && len(input) == 0 {
		return nil, nil
	}
	if len(input) < 2 || len(input) > 32 {
		return nil, errs.New(errs.KindValidationFailed, "Select between 2 and 32 ordered Release Group sources")
	}
	result := make([]gitdelivery.GroupSourceSelection, len(input))
	services := make(map[string]struct{}, len(input))
	for index, source := range input {
		_, repeated := services[source.ServiceID]
		if repeated || ids.Validate(ids.KindService, source.ServiceID) != nil ||
			((resolved || source.Commit != "") && (!gitCommitPattern.MatchString(source.Commit) ||
				source.Commit == "0000000000000000000000000000000000000000")) {
			return nil, errs.New(
				errs.KindValidationFailed,
				"Git Group sources must name unique Services and valid commits",
			)
		}
		services[source.ServiceID] = struct{}{}
		result[index] = gitdelivery.GroupSourceSelection(source)
	}
	return result, nil
}

func accepted(execution gitdelivery.GroupExecution, scope workexecution.Scope,
	groupID, runID string,
) (api.GitGroupRunAccepted, error) {
	if execution.Group.Scope != scope || execution.Group.GroupID != groupID || execution.Group.ID != runID {
		return api.GitGroupRunAccepted{}, inconsistent()
	}
	return api.GitGroupRunAccepted{EnvironmentID: scope.EnvironmentID, GroupID: groupID, ID: runID}, nil
}

func inconsistent() error {
	return errs.New(errs.KindInternal, "Release Group Git evidence does not match its native scope")
}
