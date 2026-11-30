package publicingress

import (
	"bytes"
	"context"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// GitRefreshReservation holds the exact serving edge for one same-Host Deploy.
// Process is pinned by an authenticated edge observation. The acquisition
// caller must compare that observation's storage authority in the same commit.
type GitRefreshReservation struct {
	TaskID          string                                  `json:"task_id"`
	EnvironmentID   string                                  `json:"environment_id"`
	ServiceID       string                                  `json:"service_id"`
	SourceHostID    string                                  `json:"source_host_id"`
	SourceReleaseID string                                  `json:"source_release_id"`
	Source          ingressexecution.Receipt                `json:"source"`
	Manifest        ingressexecution.PrivateEdgeObservation `json:"manifest"`
	Process         [16]byte                                `json:"process"`
	Routes          []GitRefreshRoute                       `json:"routes"`
}

type GitRefreshRoute struct {
	RouteID string                                  `json:"route_id"`
	Binding ingressexecution.PrivateEdgePublication `json:"binding"`
}

func (hold GitRefreshReservation) Equal(other GitRefreshReservation) bool {
	return hold.TaskID == other.TaskID && hold.EnvironmentID == other.EnvironmentID &&
		hold.ServiceID == other.ServiceID && hold.SourceHostID == other.SourceHostID &&
		hold.SourceReleaseID == other.SourceReleaseID && hold.Source == other.Source && hold.Manifest == other.Manifest &&
		hold.Process == other.Process && slices.Equal(hold.Routes, other.Routes)
}

func (hold GitRefreshReservation) ValidForEdge(edgeHostID string) bool {
	if ids.Validate(ids.KindHost, edgeHostID) != nil || ids.Validate(ids.KindTask, hold.TaskID) != nil ||
		ids.Validate(
			ids.KindEnvironment,
			hold.EnvironmentID,
		) != nil || ids.Validate(ids.KindService, hold.ServiceID) != nil ||
		ids.Validate(ids.KindHost, hold.SourceHostID) != nil || hold.SourceHostID == edgeHostID ||
		ids.Validate(
			ids.KindDeployment,
			hold.SourceReleaseID,
		) != nil || !hold.Source.Valid() || !hold.Manifest.Valid() ||
		hold.Manifest.Generation == 0 || hold.Process == [16]byte{} || len(hold.Routes) == 0 ||
		len(hold.Routes) > ingressexecution.MaximumPrivateEdgePublications {
		return false
	}
	bindings := make([]ingressexecution.PrivateEdgePublication, len(hold.Routes))
	for index, route := range hold.Routes {
		binding := route.Binding
		if ids.Validate(ids.KindRoute, route.RouteID) != nil ||
			index > 0 && hold.Routes[index-1].RouteID >= route.RouteID ||
			binding.Capture != hold.Source ||
			binding.Origin.ReleaseID != hold.SourceReleaseID ||
			!binding.Origin.Serving {
			return false
		}
		bindings[index] = binding
	}
	_, err := (ingressexecution.PrivateEdgeManifest{Generation: hold.Manifest.Generation, Publications: bindings}).Digest()
	return err == nil
}

// MatchesSource requires the exact active receipt, observed manifest and
// selected bindings. Move and ordinary pending publication are excluded.
func (hold GitRefreshReservation) MatchesSource(state State) bool {
	if state.Move != nil || state.Pending != nil || state.Active == nil || state.PrivateEdge == nil ||
		hold.Source != ingressexecution.Receipt(*state.Active) || hold.Manifest != *state.PrivateEdge ||
		!hold.retainsSource(state) {
		return false
	}
	active := 0
	for _, binding := range state.appliedPrivateEdge().Manifest.Publications {
		if binding.Capture == hold.Source {
			active++
		}
	}
	return active <= ingressexecution.MaximumPrivateEdgePublications/2
}

func (hold GitRefreshReservation) retainsSource(state State) bool {
	if !hold.ValidForEdge(state.HostID) || state.Active == nil || state.Applied == nil ||
		state.appliedPrivateEdge() == nil || state.PrivateEdge == nil ||
		state.Active.RuntimeID != hold.Source.RuntimeID || state.Active.Digest != hold.Source.Digest {
		return false
	}
	manifest := state.appliedPrivateEdge().Manifest
	observed, err := manifest.Observation()
	if err != nil || state.GitStagedRestoration == nil && observed != *state.PrivateEdge {
		return false
	}
	for _, route := range hold.Routes {
		if _, found := slices.BinarySearch(state.Applied.Desired.RouteIDs, route.RouteID); !found ||
			!slices.Contains(manifest.Publications, route.Binding) || !slices.Contains(state.Applied.Claims, Claim{
			Hostname: route.Binding.Origin.Host, EnvironmentID: hold.EnvironmentID,
		}) {
			return false
		}
	}
	active := ingressexecution.Receipt(*state.Active)
	if active != hold.Source {
		return state.Pending == nil && state.GitStagedRestoration == nil && active.Revision > hold.Source.Revision &&
			hold.matchesRefresh(nil, state.Applied, active)
	}
	if observed != hold.Manifest {
		return false
	}
	if staged := state.GitStagedRestoration; staged != nil {
		return staged.retainsObservedManifest(state, hold)
	}
	if state.Pending == nil {
		return true
	}
	return hold.matchesRefresh(state.transportPublication(), state.Pending, ingressexecution.Receipt{
		RuntimeID: active.RuntimeID, Revision: state.Pending.Revision, Digest: state.Pending.Digest,
	})
}

func (hold GitRefreshReservation) matchesRefresh(source, next *Publication, candidate ingressexecution.Receipt) bool {
	update := next.PrivateEdge
	if next.TaskID != hold.TaskID || next.Digest != hold.Source.Digest || update == nil ||
		update.PreviousGeneration != hold.Manifest.Generation || update.PreviousDigest != hold.Manifest.Digest ||
		update.ValidateFor(candidate, hold.Source) != nil {
		return false
	}
	if source != nil && !sameGitRefreshPresentation(source, next) {
		return false
	}
	return hold.matchesRefreshBindings(source, update.Manifest.Publications, candidate)
}

func (hold GitRefreshReservation) allowsTransition(before, after State) bool {
	if *before.Active != *after.Active {
		return before.Pending != nil && before.Pending.Authorized && after.Pending == nil &&
			before.LastIssued == after.LastIssued && sameGitRefreshPublication(before.Pending, after.Applied)
	}
	if !sameGitRefreshPublication(before.Applied, after.Applied) ||
		*before.PrivateEdge != *after.PrivateEdge {
		return false
	}
	if before.Pending == nil && after.Pending != nil {
		return after.LastIssued == before.LastIssued+1
	}
	if before.LastIssued != after.LastIssued {
		return false
	}
	if before.Pending == nil || after.Pending == nil {
		return before.Pending == nil || after.LastFailedTaskID == hold.TaskID
	}
	return (!before.Pending.Authorized || after.Pending.Authorized) &&
		sameGitRefreshPublication(before.Pending, after.Pending)
}

func sameGitRefreshPresentation(first, second *Publication) bool {
	return bytes.Equal(first.Configuration, second.Configuration) &&
		first.Desired.Enabled == second.Desired.Enabled &&
		slices.Equal(first.Desired.Addresses, second.Desired.Addresses) &&
		slices.Equal(first.Desired.RouteIDs, second.Desired.RouteIDs) && slices.Equal(first.Claims, second.Claims)
}

func sameGitRefreshPublication(first, second *Publication) bool {
	return first.TaskID == second.TaskID && first.Revision == second.Revision && first.Digest == second.Digest &&
		first.ReviewToken == second.ReviewToken && first.ReviewedRevision == second.ReviewedRevision &&
		sameGitRefreshPresentation(first, second) && equalAppliedPrivateEdge(first.PrivateEdge, second.PrivateEdge)
}

func (hold GitRefreshReservation) matchesRefreshBindings(source *Publication,
	publications []ingressexecution.PrivateEdgePublication, candidate ingressexecution.Receipt,
) bool {
	retained := make(map[string]ingressexecution.PrivateEdgePublication, len(publications)/2)
	next := make(map[string]ingressexecution.PrivateEdgePublication, len(publications)/2)
	for _, binding := range publications {
		if binding.Capture == hold.Source {
			retained[binding.RouteKey] = binding
		} else {
			next[binding.RouteKey] = binding
		}
	}
	if len(retained) != len(next) {
		return false
	}
	if source != nil {
		count := 0
		for _, binding := range source.PrivateEdge.Manifest.Publications {
			if binding.Capture == hold.Source {
				if retained[binding.RouteKey] != binding {
					return false
				}
				count++
			}
		}
		if count != len(retained) {
			return false
		}
	}
	selected := make(map[string]bool, len(hold.Routes))
	var releaseID string
	for _, route := range hold.Routes {
		key := route.Binding.RouteKey
		old, replacement := route.Binding.Origin, next[key].Origin
		if retained[key] != route.Binding || replacement.Host != old.Host || replacement.Path != old.Path ||
			replacement.Workload.Port() != old.Workload.Port() || replacement.ReleaseID == hold.SourceReleaseID ||
			releaseID != "" && replacement.ReleaseID != releaseID {
			return false
		}
		selected[key], releaseID = true, replacement.ReleaseID
	}
	for key, binding := range retained {
		if !selected[key] {
			binding.Capture = candidate
			if next[key] != binding {
				return false
			}
		}
	}
	return true
}

// PrepareReserveGitRefresh installs the hold with the original edge revision
// as part of the native Deploy graph publication. It does not stage an update.
func (repository *Repository) PrepareReserveGitRefresh(ctx context.Context, before State, hold GitRefreshReservation,
	guards []keyvalue.Condition,
) (workqueue.Change, error) {
	if err := keyvalue.ValidateContext(ctx); err != nil {
		return workqueue.Change{}, err
	}
	if before.Revision <= 0 || !before.valid() || before.GitRefresh != nil || !hold.MatchesSource(before) ||
		!slices.ContainsFunc(
			guards,
			func(guard keyvalue.Condition) bool { return !guard.Prefix && guard.ModRevision > 0 },
		) {
		return workqueue.Change{}, gitRefreshConflict()
	}
	next := before
	hold.Routes = slices.Clone(hold.Routes)
	next.GitRefresh = &hold
	return prepareIngressStateChange(before, next, guards, nil, nil)
}

// PrepareStageGitRefresh adds the owning Task's first pending publication.
// The existing hostname claims are preserved by the exact Host state CAS.
func (repository *Repository) PrepareStageGitRefresh(ctx context.Context, before, after State,
	guards []keyvalue.Condition,
) (workqueue.Change, error) {
	if before.GitRefresh == nil || before.Pending != nil || after.Pending == nil {
		return workqueue.Change{}, gitRefreshConflict()
	}
	return repository.PrepareReplace(ctx, before, after, guards)
}

// ReadGitRefreshSourceCondition binds Release Start to the exact held source
// at the same revision as other native forward authority.
func (repository *Repository) ReadGitRefreshSourceCondition(ctx context.Context, edgeHostID string,
	hold GitRefreshReservation, revision int64,
) (keyvalue.Condition, error) {
	state, err := repository.ReadAt(ctx, edgeHostID, revision)
	if err != nil {
		return keyvalue.Condition{}, err
	}
	if state.GitRefresh == nil || !state.GitRefresh.Equal(hold) || !hold.MatchesSource(state) {
		return keyvalue.Condition{}, gitRefreshConflict()
	}
	return keyvalue.Condition{Key: Key(edgeHostID), ModRevision: state.Revision}, nil
}

func gitRefreshConflict() error {
	return errs.New(
		errs.KindStateConflict,
		"public ingress does not have the exact Git Deploy reservation and serving edge",
	)
}
