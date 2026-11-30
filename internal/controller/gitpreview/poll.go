package gitpreview

import (
	"context"
	"errors"

	policyrecord "github.com/AlanD20/groundplane/internal/infra/etcd/gitpreviewpolicy"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func (worker *Worker) pollOwned(ctx context.Context) error {
	identities, after, err := worker.repository.ListOwned(ctx, worker.ownedAfter, ownedLimit)
	if err != nil {
		return err
	}
	worker.ownedAfter = after
	var result error
	for _, identity := range identities {
		if ctx.Err() != nil {
			return errors.Join(result, ctx.Err())
		}
		result = errors.Join(result, worker.refreshOwned(ctx, identity))
	}
	return result
}

func (worker *Worker) refreshOwned(ctx context.Context, identity Identity) error {
	basis, err := worker.repository.Read(ctx, identity)
	if err != nil {
		return err
	}
	state, exists := basis.State()
	if !exists || state.Phase == PhaseRetired {
		return nil
	}
	if state.Phase == PhaseOpen {
		current, err := worker.policies.Lookup(ctx, identity.ProjectID, 0)
		if err != nil {
			return err
		}
		source := stateSource(state)
		retired, err := worker.retireObsolete(ctx, basis, current, source)
		if err != nil {
			return err
		}
		if !retired {
			if err := worker.observeCandidate(ctx, basis, current); err != nil {
				return err
			}
		}
	}
	if err := worker.admission.CheckMutation(ctx, ""); err != nil {
		return err
	}
	_, err = worker.lifecycle.Advance(ctx, identity)
	return err
}

func (worker *Worker) pollDiscovery(ctx context.Context) error {
	if worker.discoveryPage == 0 {
		worker.discoveryPage, worker.discoveryDeepPage = 1, 2
	}
	projects, after, err := worker.policies.ListProjects(ctx, worker.projectAfter, 1)
	if err != nil {
		return err
	}
	worker.projectAfter = after
	if after == "" {
		defer worker.rotateDiscovery()
	}
	if len(projects) == 0 {
		return nil
	}
	snapshot, err := worker.policies.Lookup(ctx, projects[0], 0)
	if err != nil || !snapshot.Found() {
		return err
	}
	if _, err := worker.policies.Conditions(ctx, snapshot); err != nil {
		return err
	}
	numbers, more, err := worker.provider.Discover(
		ctx,
		snapshot.Policy.Source,
		snapshot.Policy.BaseRef,
		worker.discoveryPage,
	)
	if err != nil {
		return err
	}
	worker.discoveryMore = worker.discoveryMore || more
	var result error
	for _, number := range numbers {
		if ctx.Err() != nil {
			return errors.Join(result, ctx.Err())
		}
		result = errors.Join(result, worker.discoverCandidate(ctx, snapshot, number))
	}
	return result
}

// Alternate a full pass over the newest page with a deeper page. One busy
// repository cannot block other policies or make recent opens wait for depth.
func (worker *Worker) rotateDiscovery() {
	if worker.discoveryPage == 1 {
		if worker.discoveryMore {
			worker.discoveryPage = worker.discoveryDeepPage
		}
	} else {
		worker.discoveryPage = 1
		if worker.discoveryMore {
			worker.discoveryDeepPage++
		} else {
			worker.discoveryDeepPage = 2
		}
	}
	worker.discoveryMore = false
}

func (worker *Worker) discoverCandidate(ctx context.Context, candidate policyrecord.Snapshot, number int64) error {
	current, err := worker.policies.Lookup(ctx, candidate.Policy.ProjectID, 0)
	if err != nil || !current.Found() || current.Policy.Source != candidate.Policy.Source {
		return err
	}
	basis, err := worker.repository.Read(ctx, identityFor(current.Policy, number))
	if err != nil || owned(basis.state) {
		return err
	}
	return worker.observeCandidate(ctx, basis, current)
}

func (worker *Worker) observeCandidate(ctx context.Context, basis Snapshot, policy policyrecord.Snapshot) error {
	guards, err := worker.policies.Conditions(ctx, policy)
	if err != nil {
		return err
	}
	live, err := worker.provider.Observe(ctx, policy.Policy.Source, basis.identity.Number)
	if err != nil {
		return err
	}
	_, err = worker.commitObservation(ctx, readyObservation{basis: basis, policy: policy, guards: guards}, live)
	return err
}

// PolicyCapture implements the coordinator's native-effect policy port. A
// worker must first durably revalidate the live PR against this policy revision.
type PolicyCapture struct{ policies *policyrecord.Repository }

func NewPolicyCapture(policies *policyrecord.Repository) (*PolicyCapture, error) {
	if policies == nil {
		return nil, errs.New(errs.KindInternal, "PR preview policy repository is required")
	}
	return &PolicyCapture{policies: policies}, nil
}

func (capture *PolicyCapture) CaptureOpen(ctx context.Context, state State) (CapturedPolicy, error) {
	current, err := capture.policies.Lookup(ctx, state.Identity.ProjectID, 0)
	if err != nil {
		return CapturedPolicy{}, err
	}
	proof, err := capture.policies.RetirementConditions(ctx, current, state.Identity.TenantID, stateSource(state))
	if err != nil {
		return CapturedPolicy{}, err
	}
	if len(proof) > 0 {
		return CapturedPolicy{Revoked: true, Conditions: proof}, nil
	}
	if current.Revision != state.PolicyRevision {
		return CapturedPolicy{}, stateConflict()
	}
	guard, err := capture.policies.Conditions(ctx, current)
	if err != nil {
		return CapturedPolicy{}, err
	}
	return CapturedPolicy{ConnectionGeneration: current.Policy.Source.Generation, PolicyRevision: current.Revision,
		PresetID: current.Policy.PresetID, PreviewDomain: current.Policy.HostnameSuffix, CIDRPool: current.Policy.CIDRPool,
		Conditions: guard}, nil
}
