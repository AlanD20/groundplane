// Package gitpreviewoperator owns protected Project preview policy operations.
package gitpreviewoperator

import (
	"context"
	"net/netip"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/gitpreviewbuild"
	policy "github.com/AlanD20/groundplane/internal/common/gitpreviewpolicy"
	preset "github.com/AlanD20/groundplane/internal/common/gitpreviewpreset"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ipam"
	requestidempotency "github.com/AlanD20/groundplane/internal/controller/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/internal/infra/etcd/deletions"
	"github.com/AlanD20/groundplane/internal/infra/etcd/gitgroupauthority"
	"github.com/AlanD20/groundplane/internal/infra/etcd/githubconnection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/gitpreviewpolicy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/gitpreviewpreset"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/networkreservations"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// ReviewAuthority proves current GitHub access, the exact workflow revision,
// and an eligible scoped Runner before a policy can enable new effects.
type ReviewAuthority interface {
	VerifyPreviewPolicy(context.Context, policy.Policy) ([]keyvalue.Condition, error)
}

type Operator struct {
	store           keyvalue.Store
	connections     *githubconnection.Repository
	projects        *hierarchy.Reader
	policies        *gitpreviewpolicy.Repository
	presets         *gitpreviewpreset.Repository
	pools           *networkreservations.Planner
	environmentPool netip.Prefix
	verify          ReviewAuthority
	replays         *etcd.IdempotencyRepository
	coordinator     *requestidempotency.Coordinator
}

func New(
	store keyvalue.Store, connections *githubconnection.Repository, replays *etcd.IdempotencyRepository,
	coordinator *requestidempotency.Coordinator, environmentPool netip.Prefix, source ReviewAuthority,
) (*Operator, error) {
	if store == nil || connections == nil || replays == nil || coordinator == nil || source == nil ||
		!environmentPool.IsValid() || !environmentPool.Addr().Is4() || environmentPool != environmentPool.Masked() {
		return nil, errs.New(errs.KindInternal, "Project preview policy dependencies are incomplete")
	}
	policies, err := gitpreviewpolicy.NewRepository(store, connections)
	if err != nil {
		return nil, err
	}
	presets, err := gitpreviewpreset.NewRepository(store)
	if err != nil {
		return nil, err
	}
	return &Operator{
		store: store, connections: connections, projects: hierarchy.NewReader(store), policies: policies, presets: presets,
		pools: networkreservations.NewPlanner(store), environmentPool: environmentPool, verify: source,
		replays: replays, coordinator: coordinator,
	}, nil
}

type ownedProject struct {
	tenantID     string
	projectID    string
	readRevision int64
	guards       []keyvalue.Condition
}

func (operator *Operator) project(ctx context.Context, projectID string) (ownedProject, error) {
	project, err := operator.projects.GetProject(ctx, projectID)
	if err != nil {
		return ownedProject{}, err
	}
	tenant := project.Record.TenantID
	if project.Record.Kind != hierarchy.ProjectKindTenant || ids.Validate(ids.KindTenant, tenant) != nil {
		return ownedProject{}, errs.New(errs.KindScopeUnauthorized, "Pull-request previews require a tenant Project")
	}
	keys := []string{
		hierarchy.TenantKey(tenant),
		deletions.TombstoneKey(string(deletions.DeletionTargetTenant), tenant),
		deletions.TombstoneKey(string(deletions.DeletionTargetProject), projectID),
	}
	rows, err := operator.store.GetMany(ctx, keyvalue.GetManyRequest{Keys: keys, Revision: project.ReadRevision})
	if err != nil {
		return ownedProject{}, err
	}
	if rows == nil {
		return ownedProject{}, errs.New(errs.KindInternal, "Preview Project authority is unavailable")
	}
	defer keyvalue.ClearValues(rows.Values)
	if rows.ReadRevision != project.ReadRevision || len(rows.Values) != len(keys) {
		return ownedProject{}, errs.New(errs.KindInternal, "Preview Project authority is incomplete")
	}
	tenantRow := rows.Values[0]
	if tenantRow == nil || rows.Values[1] != nil || rows.Values[2] != nil || project.Record.DeletionTaskID != "" {
		return ownedProject{}, errs.New(errs.KindStateConflict, "Preview Tenant or Project is being removed")
	}
	record, err := hierarchy.DecodeTenant(tenantRow.Value)
	if err != nil || record.ID != tenant || tenantRow.Key != keys[0] || tenantRow.ModRevision <= 0 ||
		tenantRow.ModRevision > rows.ReadRevision {
		return ownedProject{}, errs.New(errs.KindInternal, "Preview Tenant authority is invalid")
	}
	if record.DeletionTaskID != "" {
		return ownedProject{}, errs.New(errs.KindStateConflict, "Preview Tenant is being removed")
	}
	return ownedProject{
		tenantID: tenant, projectID: projectID, readRevision: rows.ReadRevision,
		guards: []keyvalue.Condition{
			{Key: hierarchy.ProjectKey(projectID), ModRevision: project.Revision},
			{Key: keys[0], ModRevision: tenantRow.ModRevision}, {Key: keys[1]}, {Key: keys[2]},
		},
	}, nil
}

func (operator *Operator) ProjectPreviewPolicy(ctx context.Context, id string) (api.ProjectPreviewPolicyState, error) {
	owner, err := operator.project(ctx, id)
	if err != nil {
		return api.ProjectPreviewPolicyState{}, err
	}
	current, err := operator.policies.Lookup(ctx, id, owner.readRevision)
	if err != nil || !current.Found() {
		return api.ProjectPreviewPolicyState{}, err
	}
	if current.Policy.TenantID != owner.tenantID {
		return api.ProjectPreviewPolicyState{}, policyChanged()
	}
	stored, err := operator.presets.Lookup(ctx, owner.tenantID, id, current.Policy.PresetID, owner.readRevision)
	if err != nil {
		return api.ProjectPreviewPolicyState{}, err
	}
	public := publicPolicy(current.Policy, publicPreset(stored.Preset))
	return api.ProjectPreviewPolicyState{Policy: &public, Revision: current.Revision}, nil
}

type policyPlan struct {
	decision policy.Policy
	public   api.ProjectPreviewPolicy
	preset   preset.Preset
	change   workqueue.Change
}

func (operator *Operator) prepareSave(
	ctx context.Context, projectID string, revision int64, draft api.ProjectPreviewPolicyDraft,
) (policyPlan, error) {
	owner, err := operator.project(ctx, projectID)
	if err != nil {
		return policyPlan{}, err
	}
	decision, err := operator.normalizePolicy(ctx, owner, draft)
	if err != nil {
		return policyPlan{}, err
	}
	template, id, catalog, err := operator.preparePreset(ctx, owner, draft)
	if err != nil {
		return policyPlan{}, err
	}
	defer keyvalue.ClearMutationValues(catalog.Mutations)
	decision.PresetID = id
	saved, err := operator.policies.PrepareSaveAt(ctx, decision, revision, owner.readRevision)
	if err != nil {
		return policyPlan{}, err
	}
	defer keyvalue.ClearMutationValues(saved.Mutations)
	pool, err := operator.pools.PreparePreviewPool(
		ctx,
		operator.environmentPool,
		networkreservations.PreviewPoolReservation{
			TenantID: owner.tenantID, ProjectID: owner.projectID, CIDR: decision.CIDRPool, Quota: decision.Quota,
		},
		owner.readRevision,
	)
	if err != nil {
		return policyPlan{}, err
	}
	defer keyvalue.ClearMutationValues(pool.Mutations)
	source, err := operator.verify.VerifyPreviewPolicy(ctx, decision)
	if err != nil {
		return policyPlan{}, err
	}
	if len(source) == 0 {
		return policyPlan{}, errs.New(errs.KindScopeUnauthorized, "Preview has no verified scoped Runner authority")
	}
	if err := operator.checkAuthorityRevision(ctx, owner.readRevision, source); err != nil {
		return policyPlan{}, err
	}
	tenantVersion, err := gitgroupauthority.ReadAt(
		ctx, operator.store, owner.readRevision, gitgroupauthority.Tenant(owner.tenantID),
	)
	if err != nil {
		return policyPlan{}, err
	}
	combined, err := workqueue.JoinChanges(
		workqueue.Change{Conditions: owner.guards},
		workqueue.Change{Conditions: saved.Conditions, Mutations: saved.Mutations},
		catalog, pool, workqueue.Change{Conditions: source}, workqueue.Change{Conditions: tenantVersion},
	)
	if err != nil {
		return policyPlan{}, err
	}
	combined.Mutations = keyvalue.CloneMutations(combined.Mutations)
	var inline *api.ProjectPreviewPreset
	if draft.Preset != nil {
		inline = publicPreset(template)
	}
	return policyPlan{
		decision: decision,
		preset:   template,
		public:   publicPolicy(decision, inline),
		change:   combined,
	}, nil
}

func (operator *Operator) normalizePolicy(
	ctx context.Context, owner ownedProject, draft api.ProjectPreviewPolicyDraft,
) (policy.Policy, error) {
	var scope githubconnection.Scope
	switch draft.ConnectionScopeKind {
	case "tenant":
		scope = githubconnection.Scope{Kind: ids.KindTenant, ID: owner.tenantID}
	case "project":
		scope = githubconnection.Scope{Kind: ids.KindProject, ID: owner.projectID}
	default:
		return policy.Policy{}, errs.New(
			errs.KindValidationFailed,
			"Preview GitHub connection must be scoped to this Tenant or Project",
		)
	}
	connection, err := operator.connections.Get(ctx, scope, draft.ConnectionID)
	if err != nil {
		return policy.Policy{}, err
	}
	if connection.Record.RevokedAt != nil {
		return policy.Policy{}, policyChanged()
	}
	pool, err := ipam.ParseIPv4Prefix(strings.TrimSpace(draft.CIDRPool))
	if err != nil {
		return policy.Policy{}, err
	}
	var names []string
	if raw := strings.TrimSpace(draft.RuntimeSecretNames); raw != "" {
		names = strings.Split(raw, "\n")
	}
	runtimeSecrets, err := policy.NormalizeRuntimeSecretNames(names)
	if err != nil {
		return policy.Policy{}, err
	}
	return policy.Policy{
		RuntimeSecretNames: runtimeSecrets,
		TenantID:           owner.tenantID, ProjectID: owner.projectID,
		Source: policy.Source{
			ScopeKind: scope.Kind, ScopeID: scope.ID, ConnectionID: connection.Record.ID,
			Generation: connection.Record.Generation, InstallationID: connection.Record.InstallationID,
			RepositoryID: draft.RepositoryID,
		},
		BaseRef: strings.TrimSpace(
			draft.BaseRef,
		), HostnameSuffix: strings.ToLower(strings.TrimSpace(draft.HostnameSuffix)),
		Quota: draft.Quota, CIDRPool: pool.String(), Delivery: previewDelivery(draft.ProjectPreviewPolicyRules),
	}, nil
}

func (operator *Operator) preparePreset(
	ctx context.Context, owner ownedProject, draft api.ProjectPreviewPolicyDraft,
) (preset.Preset, string, workqueue.Change, error) {
	if draft.Preset == nil {
		stored, err := operator.presets.Lookup(ctx, owner.tenantID, owner.projectID, draft.PresetID, owner.readRevision)
		return stored.Preset, draft.PresetID, workqueue.Change{Conditions: []keyvalue.Condition{stored.Condition}}, err
	}
	value, err := typedPreset(*draft.Preset)
	if err != nil {
		return preset.Preset{}, "", workqueue.Change{}, err
	}
	prepared, err := operator.presets.PrepareReview(ctx, owner.tenantID, owner.projectID, value, owner.readRevision)
	if err != nil {
		return preset.Preset{}, "", workqueue.Change{}, err
	}
	if draft.PresetID != "" && prepared.ID != draft.PresetID {
		keyvalue.ClearMutationValues(prepared.Mutations)
		return preset.Preset{}, "", workqueue.Change{}, policyChanged()
	}
	return value, prepared.ID, workqueue.Change{Conditions: prepared.Conditions, Mutations: prepared.Mutations}, nil
}

func typedPreset(input api.ProjectPreviewPreset) (preset.Preset, error) {
	if input.Port < 1 || input.Port > 65535 || input.CPUMillicore < 1 || input.CPUMillicore > 2000 ||
		input.MemoryMiB < 16 || input.MemoryMiB > 2048 {
		return preset.Preset{}, errs.New(errs.KindValidationFailed, "Preview preset runtime limits are invalid")
	}
	return preset.Preset{
		Image: input.Image, Port: uint16(input.Port), HealthPath: input.HealthPath,
		CPUMillicore: uint16(input.CPUMillicore), MemoryMiB: uint16(input.MemoryMiB),
	}, nil
}

func publicPreset(value preset.Preset) *api.ProjectPreviewPreset {
	return &api.ProjectPreviewPreset{
		Image: value.Image, Port: int(value.Port), HealthPath: value.HealthPath,
		CPUMillicore: int(value.CPUMillicore), MemoryMiB: int(value.MemoryMiB),
	}
}

func publicPolicy(decision policy.Policy, preset *api.ProjectPreviewPreset) api.ProjectPreviewPolicy {
	return api.ProjectPreviewPolicy{
		ProjectPreviewPolicyRules: publicRules(decision),
		PresetID:                  decision.PresetID, Preset: preset, InstallationID: decision.Source.InstallationID,
		ConnectionGeneration: decision.Source.Generation,
	}
}

func previewDelivery(rules api.ProjectPreviewPolicyRules) gitpreviewbuild.Config {
	return gitpreviewbuild.Config{
		WorkflowID: rules.WorkflowID, WorkflowRef: rules.WorkflowRef, WorkflowCommit: rules.WorkflowCommit,
		Dockerfile: rules.Dockerfile, BuildContext: rules.BuildContext,
		RunnerLabel: rules.RunnerLabel, RunnerGroup: rules.RunnerGroup, RunnerGroupID: rules.RunnerGroupID,
	}
}

func publicRules(decision policy.Policy) api.ProjectPreviewPolicyRules {
	delivery := decision.Delivery
	scope := "project"
	if decision.Source.ScopeKind == ids.KindTenant {
		scope = "tenant"
	}
	return api.ProjectPreviewPolicyRules{
		RuntimeSecretNames:  decision.RuntimeSecretNames,
		ConnectionScopeKind: scope, ConnectionID: decision.Source.ConnectionID,
		RepositoryID: decision.Source.RepositoryID, BaseRef: decision.BaseRef, HostnameSuffix: decision.HostnameSuffix,
		CIDRPool: decision.CIDRPool, Quota: decision.Quota, WorkflowID: delivery.WorkflowID,
		WorkflowRef: delivery.WorkflowRef, WorkflowCommit: delivery.WorkflowCommit,
		Dockerfile: delivery.Dockerfile, BuildContext: delivery.BuildContext,
		RunnerLabel: delivery.RunnerLabel, RunnerGroup: delivery.RunnerGroup, RunnerGroupID: delivery.RunnerGroupID,
	}
}

func (operator *Operator) checkAuthorityRevision(
	ctx context.Context,
	revision int64,
	conditions []keyvalue.Condition,
) error {
	keys := make([]string, len(conditions))
	positive := false
	for index, condition := range conditions {
		if condition.Key == "" || condition.Prefix || condition.ModRevision < 0 {
			return policyChanged()
		}
		keys[index] = condition.Key
		positive = positive || condition.ModRevision > 0
	}
	if !positive {
		return policyChanged()
	}
	rows, err := operator.store.GetMany(ctx, keyvalue.GetManyRequest{Keys: keys, Revision: revision})
	if err != nil {
		return err
	}
	if rows == nil {
		return policyChanged()
	}
	defer keyvalue.ClearValues(rows.Values)
	if rows.ReadRevision != revision || len(rows.Values) != len(keys) {
		return policyChanged()
	}
	for index, row := range rows.Values {
		if keyvalue.RevisionOf(row) != conditions[index].ModRevision || (row != nil && row.Key != keys[index]) {
			return policyChanged()
		}
	}
	return nil
}

func policyChanged() error {
	return errs.New(errs.KindStateConflict, "Preview policy or reviewed authority changed. Review the policy again.")
}
