package gitpreviewpreset

import (
	"context"

	preset "github.com/AlanD20/groundplane/internal/common/gitpreviewpreset"
	"github.com/AlanD20/groundplane/internal/infra/etcd/deletions"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type PreparedReview struct {
	ID           string
	ReadRevision int64
	Conditions   []keyvalue.Condition
	Mutations    []keyvalue.Mutation
}

// PrepareReview adds the exact operator-reviewed preset to its Project
// catalog. The caller has authorized the review and must commit the catalog
// change with the corresponding policy. Git events cannot create presets.
func (repository *Repository) PrepareReview(ctx context.Context, tenantID, projectID string, value preset.Preset,
	revision int64,
) (PreparedReview, error) {
	id, err := value.ID()
	if err != nil {
		return PreparedReview{}, err
	}
	if err := validateLookup(tenantID, projectID, id); err != nil {
		return PreparedReview{}, err
	}
	keys := []string{
		presetKey(tenantID, projectID, id),
		hierarchy.TenantKey(tenantID),
		hierarchy.ProjectKey(projectID),
		deletions.TombstoneKey(string(deletions.DeletionTargetTenant), tenantID),
		deletions.TombstoneKey(string(deletions.DeletionTargetProject), projectID),
	}
	read, err := repository.read(ctx, revision, keys...)
	if err != nil {
		return PreparedReview{}, err
	}
	defer keyvalue.ClearValues(read.Values)
	rows := read.Values
	if err := checkOwner(rows, tenantID, projectID); err != nil {
		return PreparedReview{}, err
	}
	review := PreparedReview{ID: id, ReadRevision: read.ReadRevision}
	for i, key := range keys {
		review.Conditions = append(
			review.Conditions,
			keyvalue.Condition{Key: key, ModRevision: keyvalue.RevisionOf(rows[i])},
		)
	}
	if rows[0] != nil {
		current, err := decode(rows[0].Value, tenantID, projectID, id)
		if err != nil || current.Preset != value {
			return PreparedReview{}, corrupt()
		}
		return review, nil
	}
	raw, err := recordcodec.Encode(recordKind, catalogEntry{
		TenantID: tenantID, ProjectID: projectID, PresetID: id, Preset: value,
	})
	if err != nil {
		return PreparedReview{}, err
	}
	review.Mutations = []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: keys[0], Value: raw}}
	return review, nil
}

func checkOwner(rows []*keyvalue.KeyValue, tenantID, projectID string) error {
	if rows[1] == nil || rows[2] == nil || rows[3] != nil || rows[4] != nil {
		return ownerChanged()
	}
	tenant, err := hierarchy.DecodeTenant(rows[1].Value)
	if err != nil || tenant.ID != tenantID {
		return corrupt()
	}
	project, err := hierarchy.DecodeProject(rows[2].Value)
	if err != nil || project.ID != projectID {
		return corrupt()
	}
	if tenant.DeletionTaskID != "" || project.DeletionTaskID != "" ||
		project.Kind != hierarchy.ProjectKindTenant || project.TenantID != tenant.ID {
		return ownerChanged()
	}
	return nil
}

func ownerChanged() error {
	return errs.New(errs.KindStateConflict, "The Preview preset's Project owner changed")
}
