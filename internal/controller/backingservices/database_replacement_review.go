package backingservices

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"path/filepath"
	"slices"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/backingcatalog"
	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupplanning"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type databaseReplacementSelectionReader interface {
	PrepareDatabaseReplacementSelection(
		context.Context,
		backupplanning.DatabaseReplacementSelectionInput,
	) (backupplanning.DatabaseReplacementSelection, error)
}

type DatabaseReplacementReviewService struct {
	selections databaseReplacementSelectionReader
	runtimes   InstanceRestoreRuntimeReviewer
	databases  backupplanning.BackupDatabaseIdentityResolver
	inventory  backupplanning.DatabaseReplacementInventoryResolver
	managed    ManagedInstanceRestoreReviewer
}

func NewDatabaseReplacementReviewService(
	selections databaseReplacementSelectionReader,
	runtimes InstanceRestoreRuntimeReviewer,
	databases backupplanning.BackupDatabaseIdentityResolver,
	inventory backupplanning.DatabaseReplacementInventoryResolver,
) (*DatabaseReplacementReviewService, error) {
	if selections == nil || runtimes == nil || databases == nil || inventory == nil {
		return nil, errs.New(
			errs.KindInternal,
			"Backing Service database replacement review dependencies are incomplete",
		)
	}
	return &DatabaseReplacementReviewService{
		selections: selections,
		runtimes:   runtimes,
		databases:  databases,
		inventory:  inventory,
	}, nil
}

type DatabaseReplacementReviewRequest struct {
	BackingProjectID    string
	SourceEnvironmentID string
	SourceID            string
	RecoveryPointID     string
	ReviewID            string
	UsesOldIdentity     bool
}

type DatabaseReplacementApproval struct {
	Plan       workexecution.Input
	Exclusions workexecution.Input
}

type PreparedDatabaseReplacementReview struct {
	Selection           backupplanning.DatabaseReplacementSelection
	Artifact            *agentpb.BackupInstanceRestoreArtifact
	Origin              workexecution.Scope
	Impact              change.RecoveryScope
	AffectedConsumers   []InstanceRestoreAffectedConsumer
	Plan                change.Plan
	Approval            DatabaseReplacementApproval
	Runtime             []byte
	PriorRuntime        []byte
	ManagedPreparation  *executionplan.ManagedPostgresPreparation
	ManagedPlanApproval workexecution.Input
	ConsumerScopes      []workexecution.Scope
	Claims              []workexecution.Claim
	Conditions          []keyvalue.Condition
}

func (review *PreparedDatabaseReplacementReview) ClearRuntimeInputs() {
	clear(review.Runtime)
	clear(review.PriorRuntime)
	if review.ManagedPreparation != nil {
		clear(review.ManagedPreparation.RuntimeInput)
	}
}

// Review compiles the Backing owner's destructive replacement from one
// Environment Point and a fixed inventory of all current consumers.
func (service *DatabaseReplacementReviewService) Review(ctx context.Context, request DatabaseReplacementReviewRequest) (
	PreparedDatabaseReplacementReview, error,
) {
	var zero PreparedDatabaseReplacementReview
	if service == nil || service.selections == nil || service.runtimes == nil || ctx == nil {
		return zero, invalidDatabaseReplacementReview()
	}
	reviewID := request.ReviewID
	if reviewID == "" {
		reviewID = ids.New(ids.KindPlan)
	}
	at, err := ids.Timestamp(ids.KindPlan, reviewID)
	if err != nil {
		return zero, err
	}
	selected, err := service.selections.PrepareDatabaseReplacementSelection(
		ctx,
		backupplanning.DatabaseReplacementSelectionInput{
			BackingProjectID: request.BackingProjectID, EnvironmentID: request.SourceEnvironmentID, SourceID: request.SourceID,
			RecoveryPointID: request.RecoveryPointID, UsesOldIdentity: request.UsesOldIdentity,
			ResolveDatabase: service.databases, ReadInventory: service.inventory,
		},
	)
	if err != nil {
		return zero, err
	}
	owner := selected.Backing
	if owner.ProjectID != request.BackingProjectID || selected.Origin.EnvironmentID != request.SourceEnvironmentID ||
		selected.Point.Record.SourceID != request.SourceID || selected.Point.Record.ID != request.RecoveryPointID {
		return zero, invalidDatabaseReplacementReview()
	}
	if owner.Adapter != "postgres" || owner.AdapterVersion != "16" || selected.Postgres == nil {
		return zero, errs.New(
			errs.KindStrategyNotImplemented,
			"Database replacement review requires a verified PostgreSQL 16 inventory",
		)
	}
	affected, scopes, claims, err := databaseReplacementConsumerScopes(selected)
	if err != nil {
		return zero, err
	}
	consumers, err := selected.Reference(ids.DeriveAt(ids.KindPlan, at, reviewID, "database-replacement-selection"))
	if err != nil {
		return zero, err
	}
	exclusions, err := selected.Impact.Reference(
		ids.DeriveAt(ids.KindPlan, at, reviewID, "database-replacement-exclusions"),
	)
	if err != nil {
		return zero, err
	}
	candidateVolume := ids.DeriveAt(ids.KindVolume, at, reviewID, "database-replacement-volume")
	candidateArtifact := ids.DeriveAt(ids.KindConfig, at, reviewID, "database-replacement-compose")
	artifact, err := selected.PostgresLogicalArtifact(candidateVolume, consumers, exclusions)
	if err != nil {
		return zero, err
	}
	sealedArtifact, artifactReference, err := executionplan.CaptureBackupInstanceRestoreArtifact(
		ids.DeriveAt(ids.KindPlan, at, reviewID, "database-replacement-artifact"), artifact,
	)
	clear(sealedArtifact)
	if err != nil {
		return zero, err
	}
	if selected.Postgres.Target.Managed.InstallationRevision != 0 {
		return service.reviewManagedDatabaseReplacement(
			ctx,
			selected,
			reviewID,
			candidateVolume,
			artifact,
			artifactReference,
			consumers,
			exclusions,
			affected,
			scopes,
			claims,
		)
	}
	runtime, err := service.runtimes(ctx, InstanceRestoreRuntimeRequest{Owner: owner, ReviewID: reviewID,
		CandidateVolumeID: candidateVolume, CandidateArtifactID: candidateArtifact})
	if err != nil {
		return zero, err
	}
	predecessor := selected.Postgres.Target.Predecessor
	applied := runtime.Predecessor
	if runtime.ProjectID != owner.ProjectID || runtime.ReadRevision != owner.ReadRevision ||
		runtime.Mode != change.Direct ||
		!runtime.Maintenance ||
		runtime.EndpointEpoch != 0 ||
		runtime.Compose.GetCompose().GetArtifactId() != candidateArtifact ||
		!backingcatalog.ValidImage(owner.Adapter, owner.AdapterVersion, runtime.Compose.GetImageReference()) ||
		runtime.Compose.GetCompose().GetAuthorizedVolumeDir() != owner.Environment.VolumeDir ||
		len(runtime.Conditions) == 0 ||
		applied.Runtime == nil ||
		applied.Runtime.SHA256 != selected.Postgres.Target.PriorReference.SHA256 ||
		applied.HostID != predecessor.HostID ||
		applied.Volume != predecessor.Target.DataVolumeID ||
		applied.Absence != nil {
		return zero, invalidDatabaseReplacementReview()
	}
	plan := change.Plan{
		ID:              reviewID,
		BackingProject:  owner.ProjectID,
		Environment:     owner.EnvironmentID,
		Service:         owner.ServiceID,
		Operation:       change.ReplaceWithDatabase,
		Mode:            runtime.Mode,
		Maintenance:     runtime.Maintenance,
		RecoveryPoint:   request.RecoveryPointID,
		RestoreArtifact: &artifactReference,
		Database:        selected.Database.Database,
		Consumers:       consumers,
		CandidateVolume: candidateVolume,
		PriorRuntime:    cloneInstanceRestoreReference(applied.Runtime),
		PriorVolume:     applied.Volume,
	}
	volumeRoot := filepath.Dir(filepath.Dir(filepath.Dir(owner.Environment.VolumeDir)))
	priorDigest := sha256.Sum256(applied.RuntimeBytes)
	if selected.Postgres.Target.Validate(volumeRoot) != nil ||
		applied.Runtime.SHA256 != hex.EncodeToString(priorDigest[:]) ||
		len(applied.AbsenceBytes) != 0 ||
		predecessor.AuthorizedVolumeDirectory != owner.Environment.VolumeDir ||
		slices.ContainsFunc(runtime.Compose.GetCompose().GetVolumes(), func(volume *agentpb.ComposeVolume) bool {
			return volume.GetComposeName() == predecessor.Target.DataVolumeKey
		}) {
		return zero, invalidDatabaseReplacementReview()
	}
	encoded, ref, err := executionplan.CaptureBackingInstanceRuntime(
		ids.DeriveAt(ids.KindPlan, at, reviewID, "database-replacement-runtime"),
		plan,
		runtime.Compose,
	)
	if err != nil {
		return zero, err
	}
	plan.CandidateInput = ref
	approved, err := plan.Reference()
	if err != nil {
		clear(encoded)
		return zero, err
	}
	guards, err := keyvalue.MergeExactGuards(slices.Clone(selected.Conditions), runtime.Conditions)
	if err != nil {
		clear(encoded)
		return zero, err
	}
	return PreparedDatabaseReplacementReview{
		Selection:         selected,
		Artifact:          artifact,
		Origin:            selected.Origin,
		Impact:            selected.Impact,
		AffectedConsumers: affected,
		Plan:              plan,
		Approval:          DatabaseReplacementApproval{Plan: approved, Exclusions: exclusions},
		Runtime:           encoded,
		PriorRuntime: slices.Clone(
			applied.RuntimeBytes,
		),
		ConsumerScopes: scopes,
		Claims:         claims,
		Conditions:     guards,
	}, nil
}

// Confirm requires explicit approval of the destructive impact and recompiles
// under fresh authority. The publisher must acquire all Claims, isolate all
// listed ConsumerScopes, and compare Conditions in one acceptance commit.
func (service *DatabaseReplacementReviewService) Confirm(ctx context.Context, request DatabaseReplacementReviewRequest,
	approved DatabaseReplacementApproval,
) (PreparedDatabaseReplacementReview, error) {
	if approved.Plan.Validate() != nil || approved.Exclusions.Validate() != nil ||
		request.ReviewID != approved.Plan.ID {
		return PreparedDatabaseReplacementReview{}, invalidDatabaseReplacementReview()
	}
	prepared, err := service.Review(ctx, request)
	if err != nil {
		return PreparedDatabaseReplacementReview{}, err
	}
	if prepared.Approval != approved {
		prepared.ClearRuntimeInputs()
		return PreparedDatabaseReplacementReview{}, invalidDatabaseReplacementReview()
	}
	return prepared, nil
}

func databaseReplacementConsumerScopes(selected backupplanning.DatabaseReplacementSelection) (
	[]InstanceRestoreAffectedConsumer, []workexecution.Scope, []workexecution.Claim, error,
) {
	owner := selected.Backing
	if selected.Origin.Validate() != nil || selected.Origin.TenantID == "" ||
		selected.Origin.EnvironmentID == owner.EnvironmentID {
		return nil, nil, nil, invalidDatabaseReplacementReview()
	}
	byEnvironment := make(map[string]workexecution.Scope, len(selected.Consumers))
	covered := make(map[string]bool, len(selected.Consumers))
	affected := make([]InstanceRestoreAffectedConsumer, 0, len(selected.Consumers))
	for _, consumer := range selected.Consumers {
		scope := workexecution.Scope{
			TenantID:      consumer.TenantID,
			ProjectID:     consumer.ProjectID,
			EnvironmentID: consumer.EnvironmentID,
		}
		prior, exists := byEnvironment[scope.EnvironmentID]
		if scope.Validate() != nil || scope.TenantID == "" || scope.EnvironmentID == "" ||
			scope.EnvironmentID == owner.EnvironmentID ||
			exists && prior != scope ||
			ids.Validate(ids.KindAttach, consumer.AttachID) != nil ||
			ids.Validate(ids.KindService, consumer.ServiceID) != nil ||
			covered[consumer.AttachID] {
			return nil, nil, nil, invalidDatabaseReplacementReview()
		}
		byEnvironment[scope.EnvironmentID] = scope
		covered[consumer.AttachID] = true
		affected = append(
			affected,
			InstanceRestoreAffectedConsumer{AttachID: consumer.AttachID, ServiceID: consumer.ServiceID,
				EnvironmentID: scope.EnvironmentID, ProjectID: scope.ProjectID, TenantID: scope.TenantID},
		)
	}
	if byEnvironment[selected.Origin.EnvironmentID] != selected.Origin ||
		len(byEnvironment)+2 > workexecution.MaximumClaims ||
		!exactDatabaseReplacementImpact(selected, covered) {
		return nil, nil, nil, invalidDatabaseReplacementReview()
	}
	scopes := make([]workexecution.Scope, 0, len(byEnvironment))
	claims := []workexecution.Claim{{ScopeID: owner.EnvironmentID}, {ScopeID: owner.ServiceID}}
	for _, scope := range byEnvironment {
		scopes = append(scopes, scope)
		claims = append(claims, workexecution.Claim{ScopeID: scope.EnvironmentID})
	}
	slices.SortFunc(scopes, func(left, right workexecution.Scope) int {
		return strings.Compare(left.EnvironmentID, right.EnvironmentID)
	})
	slices.SortFunc(
		claims,
		func(left, right workexecution.Claim) int { return strings.Compare(left.ScopeID, right.ScopeID) },
	)
	return affected, scopes, claims, nil
}

func exactDatabaseReplacementImpact(selected backupplanning.DatabaseReplacementSelection, known map[string]bool) bool {
	impact := selected.Impact
	if impact.Operation != change.ReplaceWithDatabase || impact.SelectedDatabase != selected.Database.Database {
		return false
	}
	previous := ""
	foundTarget := false
	covered := make(map[string]bool, len(known))
	for _, row := range impact.Databases {
		if row.Database <= previous || !row.InCurrentInventory {
			return false
		}
		previous = row.Database
		members := row.ExcludedConsumerAttachIDs
		if row.Database == impact.SelectedDatabase {
			foundTarget = row.Change == change.RestoreFromPoint && len(members) == 0 &&
				slices.Contains(row.RetainedConsumerAttachIDs, selected.Database.SourceAttachID)
			members = row.RetainedConsumerAttachIDs
		} else if row.Change != change.Remove || len(row.RetainedConsumerAttachIDs) != 0 {
			return false
		}
		lastAttach := ""
		for _, attach := range members {
			if !known[attach] || attach <= lastAttach {
				return false
			}
			lastAttach, covered[attach] = attach, true
		}
	}
	return foundTarget && len(covered) == len(known)
}

func invalidDatabaseReplacementReview() error {
	return errs.New(
		errs.KindStateConflict,
		"Database replacement differs from the approved Backing Service, Recovery Point or exclusions",
	)
}
