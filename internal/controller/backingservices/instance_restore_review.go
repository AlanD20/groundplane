package backingservices

import (
	"context"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/backingcatalog"
	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/imagefence"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/backup"
	changeledger "github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	backingrecords "github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupplanning"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type instanceRestoreSelectionReader interface {
	PrepareInstanceRestoreSelection(
		context.Context,
		backupplanning.InstanceRestoreSelectionInput,
	) (backupplanning.InstanceRestoreSelection, error)
}

// InstanceRestoreRuntimeRequest gives the runtime reviewer only the selected
// owner and deterministic candidate identities. It carries no object access
// information. The reviewer must read runtime authority at Owner.ReadRevision.
type InstanceRestoreRuntimeRequest struct {
	Owner               backingrecords.BackupOwner
	ReviewID            string
	CandidateVolumeID   string
	CandidateArtifactID string
	Settings            *PostgresRuntimeChangeSettings
}

// InstanceRestorePredecessor is reported by the runtime review port. A missing
// primary requires positive absence evidence. The later write-fence step
// observes absence again before the candidate can be enabled.
type InstanceRestorePredecessor struct {
	Runtime      *workexecution.Input
	RuntimeBytes []byte
	HostID       string
	Absence      *workexecution.Input
	AbsenceBytes []byte
	Volume       string
	Conditions   []keyvalue.Condition
}

type InstanceRestoreRuntimeReview struct {
	ProjectID     string
	ReadRevision  int64
	Mode          change.ConnectionMode
	Maintenance   bool
	EndpointEpoch uint64
	Predecessor   InstanceRestorePredecessor
	Compose       *agentpb.BackingInstanceRuntime
	Conditions    []keyvalue.Condition
	Config        *PostgresRuntimeChangeConfigDiff
}

// InstanceRestoreRuntimeReviewer reads the exact predecessor and renders the
// candidate. It must not create host resources or run candidate effects.
type InstanceRestoreRuntimeReviewer func(context.Context, InstanceRestoreRuntimeRequest) (InstanceRestoreRuntimeReview, error)

type InstanceRestoreReviewRequest struct {
	BackingProjectID string
	RecoveryPointID  string
	// An empty ReviewID allocates a new review. Apply supplies the original ID
	// and recompiles from fresh authority before comparing the approval.
	ReviewID        string
	UsesOldIdentity bool
	Settings        *PostgresRuntimeChangeSettings
}

type InstanceRestoreReviewService struct {
	selections instanceRestoreSelectionReader
	runtimes   InstanceRestoreRuntimeReviewer
	mysqlTools backup.MySQLInstanceRestoreToolSelector
	mysqlRoot  MySQLServingRootReviewer
	managed    ManagedInstanceRestoreReviewer
}

func NewInstanceRestoreReviewService(selections instanceRestoreSelectionReader, runtimes InstanceRestoreRuntimeReviewer,
	mysqlTools backup.MySQLInstanceRestoreToolSelector,
) (*InstanceRestoreReviewService, error) {
	if selections == nil || runtimes == nil {
		return nil, errs.New(errs.KindInternal, "Backing Service restore review dependencies are incomplete")
	}
	return &InstanceRestoreReviewService{selections: selections, runtimes: runtimes, mysqlTools: mysqlTools}, nil
}

type InstanceRestoreAffectedConsumer struct {
	AttachID      string
	ServiceID     string
	EnvironmentID string
	ProjectID     string
	TenantID      string
}

// InstanceRestoreReviewSummary is safe for the operator. Every current consumer
// is affected by replacement. Access is independently reconciled on the staged
// instance before write authority can change.
type InstanceRestoreReviewSummary struct {
	ReviewID            string
	ApprovalSHA256      string
	BackingProjectID    string
	BackingServiceID    string
	RecoveryPointID     string
	RecoveryFormat      string
	SourceServerVersion string
	CandidateImage      string
	CandidateVolumeID   string
	PriorVolumeID       string
	PrimaryAbsent       bool
	Mode                change.ConnectionMode
	Maintenance         bool
	AffectedConsumers   []InstanceRestoreAffectedConsumer
	Config              *PostgresRuntimeChangeConfigDiff
}

// PreparedInstanceRestoreReview is Controller-internal. The publication owner
// receives exact captured payloads and revision guards after approval.
// For Managed restores, Approval binds both native references for operator
// confirmation. The native publication takes ManagedPlanApproval and the
// endpoint reference in ManagedPreparation after confirmation succeeds.
type PreparedInstanceRestoreReview struct {
	Summary             InstanceRestoreReviewSummary
	Plan                change.Plan
	Approval            workexecution.Input
	Runtime             []byte
	PriorRuntime        []byte
	PriorAbsence        []byte
	ManagedPreparation  *executionplan.ManagedPostgresPreparation
	ManagedPlanApproval workexecution.Input
	Conditions          []keyvalue.Condition
}

// ClearRuntimeInputs releases the captured execution payloads after review or publication.
func (review *PreparedInstanceRestoreReview) ClearRuntimeInputs() {
	clear(review.Runtime)
	clear(review.PriorRuntime)
	clear(review.PriorAbsence)
	if review.ManagedPreparation != nil {
		clear(review.ManagedPreparation.RuntimeInput)
	}
}

func (service *InstanceRestoreReviewService) Review(
	ctx context.Context,
	request InstanceRestoreReviewRequest,
) (PreparedInstanceRestoreReview, error) {
	var zero PreparedInstanceRestoreReview
	if service == nil || service.selections == nil || service.runtimes == nil || ctx == nil {
		return zero, errs.New(errs.KindInternal, "Backing Service restore review is not configured")
	}
	if ids.Validate(ids.KindProject, request.BackingProjectID) != nil ||
		ids.Validate(ids.KindRecoveryPoint, request.RecoveryPointID) != nil {
		return zero, errs.New(
			errs.KindValidationFailed,
			"Backing Service restore review requires an exact project and recovery point",
		)
	}
	if request.Settings != nil {
		settings := clonePostgresRuntimeChangeSettings(*request.Settings)
		if err := validatePostgresRuntimeChangeInput(settings); err != nil {
			return zero, err
		}
		request.Settings = &settings
	}
	reviewID := request.ReviewID
	if reviewID == "" {
		reviewID = ids.New(ids.KindPlan)
	}
	at, err := ids.Timestamp(ids.KindPlan, reviewID)
	if err != nil {
		return zero, err
	}
	selected, err := service.selections.PrepareInstanceRestoreSelection(
		ctx,
		backupplanning.InstanceRestoreSelectionInput{
			BackingProjectID: request.BackingProjectID, RecoveryPointID: request.RecoveryPointID, UsesOldIdentity: request.UsesOldIdentity,
		},
	)
	if err != nil {
		return zero, err
	}
	if !matchesInstanceRestoreReviewSelection(request, selected) {
		return zero, invalidInstanceRestoreReview()
	}
	if request.Settings != nil && (selected.Owner.Adapter != "postgres" || selected.Owner.AdapterVersion != "16") {
		return zero, errs.New(
			errs.KindValidationFailed,
			"replacement runtime settings require a PostgreSQL 16 recovery point",
		)
	}
	runtimeInputID, err := instanceRestoreRuntimeInputID(at, reviewID, request.Settings)
	if err != nil {
		return zero, err
	}
	candidateVolume := ids.DeriveAt(ids.KindVolume, at, reviewID, "instance-restore-volume")
	candidateArtifact := ids.DeriveAt(ids.KindConfig, at, reviewID, "instance-restore-compose")
	encoded, artifact, err := executionplan.CaptureBackupInstanceRestoreArtifact(
		ids.DeriveAt(ids.KindPlan, at, reviewID, "instance-restore-artifact"), selected.Artifact)
	clear(encoded)
	if err != nil {
		return zero, err
	}
	consumers, err := changeledger.InstanceConsumerReference(
		ids.DeriveAt(ids.KindPlan, at, reviewID, "instance-restore-consumers"), selected.Consumers)
	if err != nil {
		return zero, err
	}
	plan := change.Plan{
		ID:              reviewID,
		BackingProject:  selected.Owner.ProjectID,
		Environment:     selected.Owner.EnvironmentID,
		Service:         selected.Owner.ServiceID,
		Operation:       change.RestoreInstance,
		RecoveryPoint:   request.RecoveryPointID,
		RestoreArtifact: &artifact,
		Consumers:       consumers,
		CandidateVolume: candidateVolume,
	}
	inspectManaged := service.managed != nil && selected.Owner.Adapter == "postgres" &&
		selected.Owner.AdapterVersion == "16"
	if inspectManaged {
		prepared, managed, err := service.reviewManagedInstanceRestore(
			ctx,
			selected,
			plan,
			candidateArtifact,
			runtimeInputID,
			request.Settings,
		)
		if managed || err != nil {
			return prepared, err
		}
	}
	if selected.Owner.Adapter == "mysql" {
		ctx = imagefence.WithScope(ctx)
	}
	runtime, err := service.runtimes(ctx, InstanceRestoreRuntimeRequest{
		Owner: selected.Owner, ReviewID: reviewID, CandidateVolumeID: candidateVolume, CandidateArtifactID: candidateArtifact,
		Settings: request.Settings,
	})
	if err != nil {
		return zero, err
	}
	if runtime.ProjectID != selected.Owner.ProjectID || runtime.ReadRevision != selected.Owner.ReadRevision ||
		runtime.Compose.GetCompose().GetArtifactId() != candidateArtifact || len(runtime.Conditions) == 0 ||
		!backingcatalog.ValidImage(
			selected.Owner.Adapter,
			selected.Owner.AdapterVersion,
			runtime.Compose.GetImageReference(),
		) {
		return zero, invalidInstanceRestoreReview()
	}
	if selected.Owner.Adapter == "mysql" {
		runtime, err = service.sealMySQLRestoreTool(ctx, runtime)
		if err != nil {
			return zero, err
		}
	}
	plan.Mode, plan.Maintenance, plan.EndpointEpoch = runtime.Mode, runtime.Maintenance, runtime.EndpointEpoch
	plan.PriorRuntime, plan.PriorAbsence = cloneInstanceRestoreReference(
		runtime.Predecessor.Runtime,
	), cloneInstanceRestoreReference(
		runtime.Predecessor.Absence,
	)
	plan.PriorVolume = runtime.Predecessor.Volume
	sealed, planInput, err := executionplan.CaptureBackingInstanceRuntime(runtimeInputID, plan, runtime.Compose)
	if err != nil {
		return zero, err
	}
	plan.CandidateInput = planInput
	approval, err := plan.Reference()
	if err != nil {
		return zero, err
	}
	guards, err := keyvalue.MergeExactGuards(slices.Clone(selected.Conditions), runtime.Conditions)
	if err != nil {
		return zero, err
	}
	if inspectManaged {
		guards, err = keyvalue.MergeExactGuards(guards, []keyvalue.Condition{
			{Key: backingrecords.ManagedPostgresInstallationKey(selected.Owner.ProjectID)},
		})
		if err != nil {
			return zero, err
		}
	}
	prior, err := executionplan.OpenBackingInstancePriorForRuntime(
		runtime.Predecessor.RuntimeBytes,
		runtime.Predecessor.AbsenceBytes,
		plan,
		runtime.Predecessor.HostID,
		runtime.Compose.GetCompose(),
	)
	if err != nil {
		return zero, err
	}
	if prior.Runtime != nil && (prior.Runtime.ConsumerNetworkID != selected.Owner.BackingNetworkID ||
		string(prior.Runtime.Target.Engine) != selected.Owner.Adapter || prior.Runtime.ServingRevision > selected.Owner.ReadRevision) ||
		prior.Absence != nil && (prior.Absence.ConsumerNetworkID != selected.Owner.BackingNetworkID ||
			prior.Absence.RetainedVolume != nil && !selected.Owner.OwnsRetainedVolume(prior.Absence.RetainedVolume.ID, prior.Absence.RetainedVolume.Key)) ||
		runtime.Compose.GetCompose().GetAuthorizedVolumeDir() != selected.Owner.Environment.VolumeDir {
		return zero, invalidInstanceRestoreReview()
	}
	summary := instanceRestoreReviewSummary(plan, approval, runtime.Compose.GetImageReference(), selected)
	summary.Config = runtime.Config
	return PreparedInstanceRestoreReview{
		Summary: summary,
		Plan:    plan, Approval: approval, Runtime: sealed, PriorRuntime: slices.Clone(runtime.Predecessor.RuntimeBytes),
		PriorAbsence: slices.Clone(runtime.Predecessor.AbsenceBytes), Conditions: guards,
	}, nil
}

// Confirm recompiles at the current revision with the original identity. Any
// changed point, prepared runtime, predecessor evidence, or consumer closure
// requires a new review. Publication must use the returned current guards.
func (service *InstanceRestoreReviewService) Confirm(ctx context.Context, request InstanceRestoreReviewRequest,
	approved workexecution.Input,
) (PreparedInstanceRestoreReview, error) {
	if approved.Validate() != nil || request.ReviewID != approved.ID {
		return PreparedInstanceRestoreReview{}, invalidInstanceRestoreReview()
	}
	prepared, err := service.Review(ctx, request)
	if err != nil {
		return PreparedInstanceRestoreReview{}, err
	}
	if prepared.Approval != approved {
		prepared.ClearRuntimeInputs()
		return PreparedInstanceRestoreReview{}, invalidInstanceRestoreReview()
	}
	return prepared, nil
}

func matchesInstanceRestoreReviewSelection(
	request InstanceRestoreReviewRequest,
	selected backupplanning.InstanceRestoreSelection,
) bool {
	object := selected.Artifact
	return selected.Owner.ProjectID == request.BackingProjectID && selected.Owner.ReadRevision > 0 &&
		len(selected.Conditions) != 0 &&
		selected.Point.ReadRevision == selected.Owner.ReadRevision &&
		selected.Point.Revision > 0 &&
		selected.Point.Revision == object.GetPointModRevision() &&
		selected.Point.Record.ID == request.RecoveryPointID &&
		object.GetPointId() == request.RecoveryPointID &&
		object.GetBackingProjectId() == request.BackingProjectID &&
		object.GetEnvironmentId() == selected.Owner.EnvironmentID &&
		object.GetBackingServiceId() == selected.Owner.ServiceID
}

func instanceRestoreReviewSummary(
	plan change.Plan,
	approval workexecution.Input,
	image string,
	selected backupplanning.InstanceRestoreSelection,
) InstanceRestoreReviewSummary {
	summary := InstanceRestoreReviewSummary{ReviewID: plan.ID, ApprovalSHA256: approval.SHA256,
		BackingProjectID: plan.BackingProject, BackingServiceID: plan.Service, RecoveryPointID: plan.RecoveryPoint,
		RecoveryFormat: string(
			selected.Point.Record.SourceFormat,
		), SourceServerVersion: selected.Artifact.GetArchive().GetSourceServerVersion(),
		CandidateImage: image, CandidateVolumeID: plan.CandidateVolume, PriorVolumeID: plan.PriorVolume,
		PrimaryAbsent: plan.PriorRuntime == nil, Mode: plan.Mode, Maintenance: plan.Maintenance,
		AffectedConsumers: make([]InstanceRestoreAffectedConsumer, 0, len(selected.Consumers))}
	for _, consumer := range selected.Consumers {
		summary.AffectedConsumers = append(summary.AffectedConsumers, InstanceRestoreAffectedConsumer{
			AttachID: consumer.AttachID, ServiceID: consumer.ServiceID, EnvironmentID: consumer.EnvironmentID,
			ProjectID: consumer.ProjectID, TenantID: consumer.TenantID,
		})
	}
	return summary
}

func cloneInstanceRestoreReference(ref *workexecution.Input) *workexecution.Input {
	if ref == nil {
		return nil
	}
	cloned := *ref
	return &cloned
}

func invalidInstanceRestoreReview() error {
	return errs.New(
		errs.KindStateConflict,
		"Backing Service restore review inputs no longer match their selected authority",
	)
}
