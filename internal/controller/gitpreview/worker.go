package gitpreview

import (
	"context"
	"errors"
	"log/slog"
	"time"

	policy "github.com/AlanD20/groundplane/internal/common/gitpreviewpolicy"
	"github.com/AlanD20/groundplane/internal/controller/gitdelivery"
	"github.com/AlanD20/groundplane/internal/infra/etcd/githubconnection"
	policyrecord "github.com/AlanD20/groundplane/internal/infra/etcd/gitpreviewpolicy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/githubapp"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const wakeLimit = 4
const ownedLimit = 4
const pollTimeout = 20 * time.Second
const minimumInterval = 30 * time.Second

type previewPolicies interface {
	Lookup(context.Context, string, int64) (policyrecord.Snapshot, error)
	Find(context.Context, policy.Source, int64) (policyrecord.SourceIndex, error)
	Conditions(context.Context, policyrecord.Snapshot) ([]keyvalue.Condition, error)
	RetirementConditions(context.Context, policyrecord.Snapshot, string, policy.Source) ([]keyvalue.Condition, error)
	ListProjects(context.Context, string, int64) ([]string, string, error)
}

type previewProvider interface {
	Observe(context.Context, policy.Source, int64) (githubapp.PullRequest, error)
	Discover(context.Context, policy.Source, string, int) ([]int64, bool, error)
}

type wakeQueue interface {
	PendingPullRequestWakes(context.Context, string) ([]gitdelivery.PullRequestWakeReceipt, string, error)
	CompletePullRequestWakeFenced(context.Context, gitdelivery.PullRequestWakeReceipt, []keyvalue.Condition) error
}

type previewLifecycle interface {
	Advance(context.Context, Identity) (Progress, error)
}

type mutationAdmission interface {
	CheckMutation(context.Context, string) error
}

type Worker struct {
	repository *Repository
	policies   previewPolicies
	provider   previewProvider
	wakes      wakeQueue
	lifecycle  previewLifecycle
	admission  mutationAdmission

	wakeAfter         string
	wakeBatch         []gitdelivery.PullRequestWakeReceipt
	ownedAfter        string
	projectAfter      string
	discoveryPage     int
	discoveryDeepPage int
	discoveryMore     bool
}

// NewWorker requires all lifecycle ports. App composition owns whether and
// when it starts Run and installs AdmitWake on the existing signed intake.
func NewWorker(repository *Repository, policies *policyrecord.Repository, provider *GitHubReader,
	wakes *gitdelivery.Service, lifecycle *Coordinator, admission mutationAdmission,
) (*Worker, error) {
	if repository == nil || policies == nil || provider == nil || wakes == nil || lifecycle == nil || admission == nil {
		return nil, errs.New(errs.KindInternal, "PR preview worker owners are required")
	}
	return &Worker{
		repository: repository,
		policies:   policies,
		provider:   provider,
		wakes:      wakes,
		lifecycle:  lifecycle,
		admission:  admission,
	}, nil
}

// AdmitWake only authorizes storing a hint, based on a positive current
// index member. Even a signed hint grants no forward preview effects.
func (worker *Worker) AdmitWake(ctx context.Context, wake gitdelivery.PullRequestWake) ([]keyvalue.Condition, error) {
	if err := worker.admission.CheckMutation(ctx, ""); err != nil {
		return nil, err
	}
	source, err := wakeSource(wake.Source)
	if err != nil {
		return nil, err
	}
	index, err := worker.policies.Find(ctx, source, 0)
	if err != nil {
		return nil, err
	}
	var rejected error
	for _, snapshot := range index.Policies {
		guards, err := worker.policies.Conditions(ctx, snapshot)
		if err != nil {
			rejected = err
			continue
		}
		return append(guards, index.Condition), nil
	}
	if rejected != nil {
		return nil, rejected
	}
	return nil, errs.New(errs.KindScopeUnauthorized, "GitHub repository has no current PR preview policy")
}

// Run is the sole owner of polling cursors. It bounds queue work, owned
// observations and new discovery independently, so a failing provider read
// in one lane cannot prevent the others from advancing.
func (worker *Worker) Run(ctx context.Context, interval time.Duration, logger *slog.Logger) error {
	if interval < minimumInterval || logger == nil {
		return errs.New(errs.KindValidationFailed, "PR preview polling interval or logger is invalid")
	}
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-timer.C:
			for _, poll := range []func(context.Context) error{worker.pollWakes, worker.pollOwned, worker.pollDiscovery} {
				call, cancel := context.WithTimeout(ctx, pollTimeout)
				err := worker.admission.CheckMutation(call, "")
				if err == nil {
					err = poll(call)
				}
				cancel()
				if err != nil && ctx.Err() == nil {
					kind, _ := errs.KindOf(err)
					logger.DebugContext(ctx, "PR preview poll could not settle all candidates", "kind", kind)
				}
			}
			timer.Reset(interval)
		}
	}
}

func (worker *Worker) pollWakes(ctx context.Context) error {
	if len(worker.wakeBatch) == 0 {
		batch, after, err := worker.wakes.PendingPullRequestWakes(ctx, worker.wakeAfter)
		if err != nil {
			return err
		}
		worker.wakeBatch, worker.wakeAfter = batch, after
	}
	var result error
	for count := min(len(worker.wakeBatch), wakeLimit); count > 0 && ctx.Err() == nil; count-- {
		receipt := worker.wakeBatch[0]
		worker.wakeBatch = worker.wakeBatch[1:]
		result = errors.Join(result, worker.processWake(ctx, receipt))
	}
	return result
}

type readyObservation struct {
	basis  Snapshot
	policy policyrecord.Snapshot
	guards []keyvalue.Condition
}

func (worker *Worker) processWake(ctx context.Context, receipt gitdelivery.PullRequestWakeReceipt) error {
	wake := receipt.Wake
	source, err := wakeSource(wake.Source)
	if err != nil {
		return err
	}
	index, err := worker.policies.Find(ctx, source, 0)
	if err != nil {
		return err
	}
	ack := []keyvalue.Condition{index.Condition}
	var candidates []readyObservation
	var failures error
	for _, entry := range index.Policies {
		basis, err := worker.repository.Read(ctx, identityFor(entry.Policy, wake.Number))
		if err != nil {
			failures = errors.Join(failures, err)
			continue
		}
		guards, err := worker.policies.Conditions(ctx, entry)
		if err != nil {
			proof, retireErr := worker.policies.RetirementConditions(ctx, entry, basis.identity.TenantID, source)
			if retireErr != nil {
				failures = errors.Join(failures, retireErr)
				continue
			}
			if len(proof) == 0 {
				failures = errors.Join(failures, err)
				continue
			}
			if err := worker.admission.CheckMutation(ctx, ""); err != nil {
				return err
			}
			observed, err := worker.repository.ObserveExcluded(ctx, basis, Admission{
				ConnectionGeneration: source.Generation, PolicyRevision: entry.Revision,
				ProjectLimit: entry.Policy.Quota, Guards: append(proof, index.Condition),
			})
			if err != nil {
				failures = errors.Join(failures, err)
				continue
			}
			ack = append(
				ack,
				keyvalue.Condition{Key: observed.observationKey(), ModRevision: observed.observationRevision},
			)
			continue
		}
		candidates = append(
			candidates,
			readyObservation{basis: basis, policy: entry, guards: append(guards, index.Condition)},
		)
	}
	if len(candidates) > 0 {
		live, err := worker.provider.Observe(ctx, source, wake.Number)
		if err != nil {
			return errors.Join(failures, err)
		}
		for _, candidate := range candidates {
			observed, err := worker.commitObservation(ctx, candidate, live)
			if err != nil {
				failures = errors.Join(failures, err)
				continue
			}
			ack = append(
				ack,
				keyvalue.Condition{Key: observed.observationKey(), ModRevision: observed.observationRevision},
			)
		}
	}
	if failures != nil {
		return failures
	}
	if err := worker.admission.CheckMutation(ctx, ""); err != nil {
		return err
	}
	return worker.wakes.CompletePullRequestWakeFenced(ctx, receipt, ack)
}

func (worker *Worker) commitObservation(
	ctx context.Context,
	candidate readyObservation,
	live githubapp.PullRequest,
) (Snapshot, error) {
	if err := worker.admission.CheckMutation(ctx, ""); err != nil {
		return Snapshot{}, err
	}
	identity := candidate.basis.identity
	decision := candidate.policy.Policy
	if live.Number != identity.Number || live.BaseRepositoryID != identity.RepositoryID ||
		(live.State != "open" && live.State != "closed") || (live.State == "open" && live.BaseRef == "") {
		return Snapshot{}, errs.New(errs.KindStateConflict, "GitHub returned a different PR preview observation")
	}
	admission := Admission{ConnectionGeneration: decision.Source.Generation, PolicyRevision: candidate.policy.Revision,
		ProjectLimit: decision.Quota, Guards: candidate.guards}
	if live.State == "closed" || live.HeadRepositoryID != identity.RepositoryID || live.BaseRef != decision.BaseRef {
		return worker.repository.ObserveExcluded(ctx, candidate.basis, admission)
	}
	return worker.repository.Observe(ctx, candidate.basis, Observation{
		Number: live.Number, BaseRepositoryID: live.BaseRepositoryID, HeadRepositoryID: live.HeadRepositoryID,
		Open: true, HeadSHA: live.HeadSHA,
	}, admission)
}

func (worker *Worker) retireObsolete(
	ctx context.Context,
	basis Snapshot,
	current policyrecord.Snapshot,
	source policy.Source,
) (bool, error) {
	proof, err := worker.policies.RetirementConditions(ctx, current, basis.identity.TenantID, source)
	if err != nil || len(proof) == 0 {
		return false, err
	}
	if basis.state.Phase == PhaseOpen {
		if err := worker.admission.CheckMutation(ctx, ""); err != nil {
			return false, err
		}
		_, err := worker.repository.BeginRetirement(ctx, basis, proof)
		return err == nil, err
	}
	return true, nil
}

func wakeSource(source gitdelivery.PullRequestWakeSource) (policy.Source, error) {
	if source.ConnectionGeneration <= 0 {
		return policy.Source{}, errs.New(errs.KindValidationFailed, "PR preview wake generation is invalid")
	}
	selected := policy.Source{ConnectionID: source.ConnectionID, ScopeKind: source.ConnectionScopeKind,
		ScopeID: source.ConnectionScopeID, Generation: uint64(source.ConnectionGeneration),
		InstallationID: source.InstallationID, RepositoryID: source.RepositoryID}
	return selected, selected.Validate()
}

func identityFor(decision policy.Policy, number int64) Identity {
	source := decision.Source
	return Identity{TenantID: decision.TenantID, ProjectID: decision.ProjectID,
		Connection: githubconnection.Scope{
			Kind: source.ScopeKind,
			ID:   source.ScopeID,
		}, ConnectionID: source.ConnectionID,
		InstallationID: source.InstallationID, RepositoryID: source.RepositoryID, Number: number}
}

func stateSource(state State) policy.Source {
	return policy.Source{ConnectionID: state.Identity.ConnectionID, ScopeKind: state.Identity.Connection.Kind,
		ScopeID: state.Identity.Connection.ID, Generation: state.ConnectionGeneration,
		InstallationID: state.Identity.InstallationID, RepositoryID: state.Identity.RepositoryID}
}
