package releasequeries

import (
	"context"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/core/release"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releases"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// ExactRollbackSource identifies the durable records authorizing a retained
// historical image. Rechecking it never searches releases by tag.
type ExactRollbackSource struct {
	ReleaseID           string `json:"release_id"`
	PublicationID       string `json:"publication_id"`
	IndexRevision       int64  `json:"index_revision"`
	IntentRevision      int64  `json:"intent_revision"`
	CheckpointRevision  int64  `json:"checkpoint_revision"`
	PublicationRevision int64  `json:"publication_revision"`
	TerminalRevision    int64  `json:"terminal_revision"`
	RetentionRevision   int64  `json:"retention_revision"`
}

func (source ExactRollbackSource) Conditions(environmentID, serviceID string) ([]keyvalue.Condition, error) {
	if ids.Validate(ids.KindEnvironment, environmentID) != nil || ids.Validate(ids.KindService, serviceID) != nil ||
		ids.Validate(
			ids.KindDeployment,
			source.ReleaseID,
		) != nil || releases.ValidatePublicationID(source.PublicationID) != nil ||
		source.IndexRevision <= 0 || source.IntentRevision <= 0 || source.CheckpointRevision <= 0 ||
		source.PublicationRevision <= 0 || source.TerminalRevision <= 0 || source.RetentionRevision <= 0 {
		return nil, errs.New(errs.KindValidationFailed, "Reviewed Rollback source snapshot is invalid")
	}
	return []keyvalue.Condition{
		{
			Key:         releases.ReleaseServiceIndexKey(environmentID, serviceID, source.ReleaseID),
			ModRevision: source.IndexRevision,
		},
		{
			Key:         releases.ReleaseIntentStagingKey(source.PublicationID, source.ReleaseID),
			ModRevision: source.IntentRevision,
		},
		{
			Key:         releases.ReleaseCheckpointStagingKey(source.PublicationID, source.ReleaseID),
			ModRevision: source.CheckpointRevision,
		},
		{Key: releases.ReleasePublicationKey(source.PublicationID), ModRevision: source.PublicationRevision},
		{Key: releases.ReleaseTerminalKey(source.ReleaseID), ModRevision: source.TerminalRevision},
		{Key: releases.ReleaseRetentionKey(source.ReleaseID), ModRevision: source.RetentionRevision},
	}, nil
}

// SelectRollbackByID validates one published historical Release against the
// Service's serving snapshot and captures its exact retention authority.
func (ledger *Reader) SelectRollbackByID(
	ctx context.Context,
	scope ReleasePlanningScope,
	planning ReleasePlanningService,
	id string,
) (release.Intent, ExactRollbackSource, error) {
	environmentID, serviceID := scope.Environment.Record.ID, planning.Service.Record.Desired.ID
	if ctx == nil || ledger == nil || scope.ReadRevision <= 0 ||
		ids.Validate(ids.KindEnvironment, environmentID) != nil || ids.Validate(ids.KindService, serviceID) != nil ||
		ids.Validate(ids.KindDeployment, id) != nil || planning.Service.Record.EnvironmentID != environmentID {
		return release.Intent{}, ExactRollbackSource{}, errs.New(
			errs.KindValidationFailed,
			"Exact Rollback target is invalid",
		)
	}
	serving, found, err := ledger.GetPlanningServingIntent(ctx, scope, planning)
	if err != nil {
		return release.Intent{}, ExactRollbackSource{}, err
	}
	if !found || serving.ID == id {
		return release.Intent{}, ExactRollbackSource{}, ineligibleRollbackSource()
	}
	if serving.EnvironmentID != environmentID || serving.ServiceID != serviceID {
		return release.Intent{}, ExactRollbackSource{}, releases.CorruptReleaseRecord()
	}
	indexKey := releases.ReleaseServiceIndexKey(environmentID, serviceID, id)
	index, err := ledger.store.GetMany(
		ctx,
		keyvalue.GetManyRequest{Keys: []string{indexKey}, Revision: scope.ReadRevision},
	)
	if err != nil {
		return release.Intent{}, ExactRollbackSource{}, err
	}
	if index == nil || index.ReadRevision != scope.ReadRevision || len(index.Values) != 1 {
		return release.Intent{}, ExactRollbackSource{}, releases.CorruptReleaseRecord()
	}
	if index.Values[0] == nil {
		return release.Intent{}, ExactRollbackSource{}, errs.New(
			errs.KindReleaseNotFound,
			"Rollback source was not found on this Service",
		)
	}
	publication, err := DecodeReleaseIndex(index.Values[0].Value, serviceID)
	if err != nil {
		return release.Intent{}, ExactRollbackSource{}, err
	}
	view, err := ledger.ReadViewAt(ctx, publication, id, scope.ReadRevision)
	if err != nil {
		return release.Intent{}, ExactRollbackSource{}, err
	}
	if view.Revision != scope.ReadRevision || !rollbackIntentMatches(view, environmentID, serviceID) ||
		view.Intent.Workspace != serving.Workspace {
		return release.Intent{}, ExactRollbackSource{}, releases.CorruptReleaseRecord()
	}
	if err := verifyExactRollbackSource(view, serving.Tag); err != nil {
		return release.Intent{}, ExactRollbackSource{}, err
	}
	keys := []string{
		releases.ReleaseIntentStagingKey(publication, id),
		releases.ReleaseCheckpointStagingKey(publication, id),
		releases.ReleasePublicationKey(publication),
		releases.ReleaseTerminalKey(id),
		releases.ReleaseRetentionKey(id),
	}
	records, err := ledger.store.GetMany(ctx, keyvalue.GetManyRequest{Keys: keys, Revision: scope.ReadRevision})
	if err != nil {
		return release.Intent{}, ExactRollbackSource{}, err
	}
	if records == nil || records.ReadRevision != scope.ReadRevision || len(records.Values) != len(keys) {
		return release.Intent{}, ExactRollbackSource{}, releases.CorruptReleaseRecord()
	}
	for i, entry := range records.Values {
		if entry == nil || entry.Key != keys[i] || entry.ModRevision <= 0 || entry.ModRevision > scope.ReadRevision {
			return release.Intent{}, ExactRollbackSource{}, releases.CorruptReleaseRecord()
		}
	}
	if index.Values[0].Key != indexKey || index.Values[0].ModRevision <= 0 ||
		index.Values[0].ModRevision > scope.ReadRevision {
		return release.Intent{}, ExactRollbackSource{}, releases.CorruptReleaseRecord()
	}
	return view.Intent, ExactRollbackSource{
		ReleaseID: id, PublicationID: publication, IndexRevision: index.Values[0].ModRevision,
		IntentRevision: records.Values[0].ModRevision, CheckpointRevision: records.Values[1].ModRevision,
		PublicationRevision: records.Values[2].ModRevision, TerminalRevision: records.Values[3].ModRevision,
		RetentionRevision: records.Values[4].ModRevision,
	}, nil
}

func verifyExactRollbackSource(view ReleaseView, servingTag string) error {
	if view.Intent.Tag == servingTag || view.Checkpoint.State != release.StateCompleted ||
		view.Terminal == nil || view.Terminal.Outcome != release.StateCompleted ||
		view.Terminal.FinalServingReleaseID != view.Intent.ID {
		return ineligibleRollbackSource()
	}
	if view.Retention == nil || view.Retention.Status != release.RetentionAvailable {
		return errs.New(errs.KindRollbackSourceExpired, "Rollback source material is expired")
	}
	if !slices.Contains(view.Retention.References, view.Intent.CandidateWorkload.LocalImageID) {
		return releases.CorruptReleaseRecord()
	}
	return nil
}

func ineligibleRollbackSource() error {
	return errs.New(
		errs.KindRollbackNoPreviousRelease,
		"Rollback source must be a successful previous serving Release with a different tag",
	)
}
