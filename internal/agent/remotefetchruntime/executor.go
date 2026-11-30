// Package remotefetchruntime performs one exact digest-only Agent Fetch.
package remotefetchruntime

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/imagefetch"
	"github.com/AlanD20/groundplane/internal/common/remotefetch"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type Journal interface {
	BeginRemoteImage(context.Context, workexecution.Attempt) (bool, *string, error)
	SettleTerminalDelivery(context.Context, string) error
}

type Host interface {
	FetchPublicImage(context.Context, imagefetch.Plan) (string, error)
	ObservePublicImage(context.Context, imagefetch.Plan) (string, error)
}

// ManagedGitHost is available only when the destination Docker engine has its
// own provisioned managed-registry TLS credentials.
type ManagedGitHost interface {
	FetchManagedGitImage(context.Context, imagefetch.Plan) (string, error)
	ObserveManagedGitImage(context.Context, imagefetch.Plan) (string, error)
}

type Exchange interface {
	StartAttempt(context.Context, workexecution.Attempt) (*agentpb.WorkStartAck, error)
	ReportRemoteImage(context.Context, *agentpb.RemoteImageResultRequest) error
}

type Executor struct {
	journal    Journal
	host       Host
	managedGit ManagedGitHost
}

// New leaves managed Git Fetch disabled when managedGit is nil.
func New(journal Journal, host Host, managedGit ManagedGitHost) (*Executor, error) {
	if journal == nil || host == nil {
		return nil, errs.New(errs.KindInternal, "Remote Fetch requires a Host Docker runtime and Agent journal")
	}
	return &Executor{journal: journal, host: host, managedGit: managedGit}, nil
}

func (executor *Executor) ManagedGitReady() bool {
	return executor != nil && executor.managedGit != nil
}

func (executor *Executor) Run(ctx context.Context, attempt workexecution.Attempt,
	plan imagefetch.Plan, exchange Exchange) error {
	if attempt.Direction != workexecution.Forward {
		return errs.New(errs.KindStateConflict, "Remote Fetch has no mutating recovery")
	}
	if _, err := remotefetch.EncodeAssignment(attempt, plan); err != nil {
		return err
	}
	return executor.run(ctx, attempt, plan, exchange, executor.host.FetchPublicImage, executor.host.ObservePublicImage)
}

// RunManagedGit executes only work admitted by the authenticated managed
// assignment decoder. It independently checks the immutable input seal before
// the journal and Docker receive the execution.
func (executor *Executor) RunManagedGit(ctx context.Context, attempt workexecution.Attempt,
	plan imagefetch.Plan, exchange Exchange,
) error {
	if !executor.ManagedGitReady() || attempt.Direction != workexecution.Forward {
		return errs.New(errs.KindStateConflict, "managed Git Fetch is not available for this execution")
	}
	if err := remotefetch.ValidateGitPlan(plan); err != nil {
		return err
	}
	if _, err := workexecution.EncodeAgentAttempt(attempt); err != nil {
		return err
	}
	_, digest, err := imagefetch.Encode(plan)
	if err != nil {
		return err
	}
	if attempt.Input.SHA256 != digest {
		return errs.New(errs.KindValidationFailed, "managed Git Fetch does not match the sealed attempt input")
	}
	return executor.run(
		ctx,
		attempt,
		plan,
		exchange,
		executor.managedGit.FetchManagedGitImage,
		executor.managedGit.ObserveManagedGitImage,
	)
}

type fetchImage func(context.Context, imagefetch.Plan) (string, error)

func (executor *Executor) run(ctx context.Context, attempt workexecution.Attempt,
	plan imagefetch.Plan, exchange Exchange, fetch, observe fetchImage,
) error {
	start, err := exchange.StartAttempt(ctx, attempt)
	if err != nil {
		return err
	}
	started, reconcile, err := workexecution.DecodeAgentStartAck(start, attempt)
	if err != nil {
		return err
	}
	attempt.StartedAt = &started
	fresh, saved, err := executor.journal.BeginRemoteImage(ctx, attempt)
	if err != nil {
		return err
	}
	localID := ""
	if saved != nil {
		localID = *saved
	} else {
		effect, cancel := context.WithDeadline(ctx, attempt.Deadline)
		action := fetch
		if !fresh || reconcile {
			action = observe
		}
		observed, err := action(effect, plan)
		cancel()
		if err == nil && (observed == plan.ConfigDigest || observed == plan.ManifestDigest) {
			localID = observed
		}
	}
	request, err := remotefetch.EncodeReport(attempt, localID)
	if err != nil {
		return err
	}
	if err := exchange.ReportRemoteImage(ctx, request); err != nil {
		return err
	}
	return executor.journal.SettleTerminalDelivery(ctx, attempt.ID)
}
