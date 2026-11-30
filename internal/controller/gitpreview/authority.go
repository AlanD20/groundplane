// Package gitpreview owns durable admission and teardown authority for GitHub PR previews.
package gitpreview

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"regexp"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/githubconnection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const root = "/v1/git-previews/"

// Identity names the same PR and Project through credential rotations and
// reopenings. Only connections owned by that Project or Tenant can authorize it.
type Identity struct {
	TenantID       string                 `json:"tenant_id"`
	ProjectID      string                 `json:"project_id"`
	Connection     githubconnection.Scope `json:"connection"`
	ConnectionID   string                 `json:"connection_id"`
	InstallationID int64                  `json:"installation_id"`
	RepositoryID   int64                  `json:"repository_id"`
	Number         int64                  `json:"pull_request_number"`
}

func (identity Identity) valid() bool {
	ownerMatches := (identity.Connection.Kind == ids.KindTenant && identity.Connection.ID == identity.TenantID) ||
		(identity.Connection.Kind == ids.KindProject && identity.Connection.ID == identity.ProjectID)
	return ownerMatches && ids.Validate(ids.KindTenant, identity.TenantID) == nil &&
		ids.Validate(ids.KindProject, identity.ProjectID) == nil &&
		ids.Validate(githubconnection.IDKind, identity.ConnectionID) == nil &&
		identity.InstallationID > 0 && identity.RepositoryID > 0 && identity.Number > 0
}

// PreviewID is the stable digest of the scoped Project and PR identity.
func (identity Identity) PreviewID() string {
	value := fmt.Sprintf("%s/%s/%s/%s/%s/%d/%d/%d", identity.TenantID, identity.ProjectID,
		identity.Connection.Kind, identity.Connection.ID, identity.ConnectionID,
		identity.InstallationID, identity.RepositoryID, identity.Number)
	digest := sha256.Sum256([]byte(value))
	return hex.EncodeToString(digest[:])
}

type Phase string

const (
	PhaseOpen          Phase = "open"
	PhaseClosing       Phase = "closing"
	PhaseCleanupFailed Phase = "cleanup_failed"
	PhaseRetired       Phase = "retired"
)

type State struct {
	Identity               Identity `json:"identity"`
	ConnectionGeneration   uint64   `json:"connection_generation"`
	PolicyRevision         int64    `json:"policy_revision"`
	Generation             uint64   `json:"generation"`
	HeadRevision           uint64   `json:"head_revision"`
	HeadSHA                string   `json:"head_sha"`
	Phase                  Phase    `json:"phase"`
	EnvironmentID          string   `json:"environment_id,omitempty"`
	ZoneID                 string   `json:"zone_id,omitempty"`
	ServiceID              string   `json:"service_id,omitempty"`
	RouteID                string   `json:"route_id,omitempty"`
	Profile                Profile  `json:"profile"`
	CleanupAttempt         uint64   `json:"cleanup_attempt,omitempty"`
	RemovalAttempt         uint64   `json:"removal_attempt,omitempty"`
	CleanupFailureTaskID   string   `json:"cleanup_failure_task_id,omitempty"`
	CleanupFailureRevision int64    `json:"cleanup_failure_revision,omitempty"`
}

var commitPattern = regexp.MustCompile(`^[0-9a-f]{40}$`)

func (state State) valid() bool {
	invalidGeneration := state.ConnectionGeneration == 0 || state.Generation == 0 || state.HeadRevision == 0
	if !state.Identity.valid() || invalidGeneration || state.PolicyRevision <= 0 ||
		!validSHA(state.HeadSHA) ||
		(state.Profile != (Profile{}) && !state.Profile.valid()) ||
		(state.EnvironmentID != "" && ids.Validate(ids.KindEnvironment, state.EnvironmentID) != nil) ||
		(state.ZoneID != "" && (state.EnvironmentID == "" || ids.Validate(ids.KindNetwork, state.ZoneID) != nil)) ||
		(state.ServiceID != "" && (state.ZoneID == "" || ids.Validate(ids.KindService, state.ServiceID) != nil)) ||
		(state.RouteID != "" && (state.ServiceID == "" || ids.Validate(ids.KindRoute, state.RouteID) != nil)) {
		return false
	}
	hasFailure := state.CleanupFailureTaskID != "" || state.CleanupFailureRevision != 0
	if state.RemovalAttempt > 0 && state.RemovalAttempt >= state.CleanupAttempt {
		return false
	}
	if hasFailure && (state.Phase != PhaseCleanupFailed ||
		ids.Validate(ids.KindTask, state.CleanupFailureTaskID) != nil || state.CleanupFailureRevision <= 0) {
		return false
	}
	switch state.Phase {
	case PhaseOpen:
		return state.CleanupAttempt == 0
	case PhaseClosing, PhaseCleanupFailed, PhaseRetired:
		return state.CleanupAttempt > 0
	default:
		return false
	}
}

func validSHA(sha string) bool {
	return commitPattern.MatchString(sha) && sha != "0000000000000000000000000000000000000000"
}

// Observation is the authority returned by a live App-scoped PR lookup.
// Webhook payload fields must never be used as an Observation.
type Observation struct {
	BaseRepositoryID int64
	HeadRepositoryID int64
	Number           int64
	Open             bool
	HeadSHA          string
}

func (observation Observation) matches(identity Identity) bool {
	return observation.BaseRepositoryID == identity.RepositoryID &&
		observation.HeadRepositoryID == identity.RepositoryID && observation.Number == identity.Number &&
		(!observation.Open || validSHA(observation.HeadSHA))
}

const MaximumProjectLimit = 256

// Admission comes from the current Project policy and App connection. Guards
// must cover the revisions of both and their hierarchy ownership.
type Admission struct {
	ConnectionGeneration uint64
	PolicyRevision       int64
	ProjectLimit         int
	Guards               []keyvalue.Condition
}

type Snapshot struct {
	identity            Identity
	state               State
	stateRevision       int64
	observationRevision int64
	generationRevision  int64
	ownedRevision       int64
}

func (snapshot Snapshot) State() (State, bool) {
	return snapshot.state, snapshot.stateRevision > 0
}

func (snapshot Snapshot) stateKey() string { return root + "states/" + snapshot.identity.PreviewID() }
func (snapshot Snapshot) observationKey() string {
	return root + "observations/" + snapshot.identity.PreviewID()
}

func (snapshot Snapshot) generationKey() string {
	return root + "open-generations/" + snapshot.identity.PreviewID()
}

func (snapshot Snapshot) stateCondition() keyvalue.Condition {
	return keyvalue.Condition{Key: snapshot.stateKey(), ModRevision: snapshot.stateRevision}
}

// OpenCondition must join the native publication transaction, together with
// fresh connection and policy guards. Closure and changes to head invalidate it.
func (snapshot Snapshot) OpenCondition(generation, headRevision uint64) (keyvalue.Condition, error) {
	if snapshot.stateRevision == 0 || snapshot.state.Phase != PhaseOpen ||
		snapshot.state.Generation != generation || snapshot.state.HeadRevision != headRevision {
		return keyvalue.Condition{}, stateConflict()
	}
	return snapshot.stateCondition(), nil
}

// GenerationCondition authorizes setup shared across heads. A close or reopen
// invalidates it while a newer commit in the same open generation preserves it.
func (snapshot Snapshot) GenerationCondition(generation uint64) (keyvalue.Condition, error) {
	if snapshot.generationRevision <= 0 || snapshot.state.Phase != PhaseOpen ||
		snapshot.state.Generation != generation {
		return keyvalue.Condition{}, stateConflict()
	}
	return keyvalue.Condition{Key: snapshot.generationKey(), ModRevision: snapshot.generationRevision}, nil
}

// CleanupCondition fences withdrawal or deletion to the exact closing generation.
func (snapshot Snapshot) CleanupCondition(generation uint64) (keyvalue.Condition, error) {
	if snapshot.stateRevision == 0 || snapshot.state.Phase != PhaseClosing ||
		snapshot.state.Generation != generation {
		return keyvalue.Condition{}, stateConflict()
	}
	return snapshot.stateCondition(), nil
}

func stateConflict() error {
	return errs.New(errs.KindStateConflict, "PR preview authority changed")
}
