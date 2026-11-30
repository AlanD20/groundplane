// Package gitpreviewpreset stores reviewed Preview templates by exact
// tenant, project and immutable content digest.
package gitpreviewpreset

import (
	"context"

	preset "github.com/AlanD20/groundplane/internal/common/gitpreviewpreset"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const (
	recordKind         = "git-preview-reviewed-preset"
	maximumRecordBytes = 2048
)

type Reader interface {
	GetMany(context.Context, keyvalue.GetManyRequest) (*keyvalue.GetManyResult, error)
}

type Repository struct{ store Reader }

func NewRepository(store Reader) (*Repository, error) {
	if store == nil {
		return nil, errs.New(errs.KindInternal, "Preview preset storage is required")
	}
	return &Repository{store: store}, nil
}

type catalogEntry struct {
	TenantID  string        `json:"tenant_id"`
	ProjectID string        `json:"project_id"`
	PresetID  string        `json:"preset_id"`
	Preset    preset.Preset `json:"preset"`
}

type Snapshot struct {
	Preset       preset.Preset
	Condition    keyvalue.Condition
	ReadRevision int64
}

func presetKey(tenantID, projectID, id string) string {
	return "/v1/records/git-preview-presets/" + tenantID + "/" + projectID + "/" + id
}

// Lookup captures the positive exact template comparison. Policy admission
// joins this with currently authorized Project and GitHub App evidence.
func (repository *Repository) Lookup(ctx context.Context, tenantID, projectID, id string,
	revision int64,
) (Snapshot, error) {
	if err := validateLookup(tenantID, projectID, id); err != nil {
		return Snapshot{}, err
	}
	key := presetKey(tenantID, projectID, id)
	read, err := repository.read(ctx, revision, key)
	if err != nil {
		return Snapshot{}, err
	}
	defer keyvalue.ClearValues(read.Values)
	row := read.Values[0]
	if row == nil {
		return Snapshot{}, errs.New(errs.KindRequestNotFound, "The Project has no matching reviewed Preview preset")
	}
	value, err := decode(row.Value, tenantID, projectID, id)
	if err != nil {
		return Snapshot{}, err
	}
	return Snapshot{Preset: value.Preset, ReadRevision: read.ReadRevision,
		Condition: keyvalue.Condition{Key: key, ModRevision: row.ModRevision}}, nil
}

// ReadReviewedPreset is the guarded native provisioning port.
func (repository *Repository) ReadReviewedPreset(ctx context.Context, tenantID, projectID, id string,
) (preset.Preset, []keyvalue.Condition, error) {
	snapshot, err := repository.Lookup(ctx, tenantID, projectID, id, 0)
	if err != nil {
		return preset.Preset{}, nil, err
	}
	return snapshot.Preset, []keyvalue.Condition{snapshot.Condition}, nil
}

func decode(value []byte, tenantID, projectID, id string) (catalogEntry, error) {
	if len(value) > maximumRecordBytes {
		return catalogEntry{}, corrupt()
	}
	record, err := recordcodec.Decode[catalogEntry](value, recordKind)
	if err != nil || record.TenantID != tenantID || record.ProjectID != projectID || record.PresetID != id {
		return catalogEntry{}, corrupt()
	}
	digest, err := record.Preset.ID()
	if err != nil || digest != id {
		return catalogEntry{}, corrupt()
	}
	return record, nil
}

func validateLookup(tenantID, projectID, id string) error {
	if ids.Validate(ids.KindTenant, tenantID) != nil || ids.Validate(ids.KindProject, projectID) != nil ||
		!preset.ValidID(id) {
		return errs.New(errs.KindValidationFailed, "Preview preset identity is invalid")
	}
	return nil
}

func (repository *Repository) read(
	ctx context.Context,
	revision int64,
	keys ...string,
) (*keyvalue.GetManyResult, error) {
	if err := keyvalue.ValidateContext(ctx); err != nil {
		return nil, err
	}
	if revision < 0 {
		return nil, errs.New(errs.KindValidationFailed, "Preview preset revision is invalid")
	}
	read, err := repository.store.GetMany(ctx, keyvalue.GetManyRequest{Keys: keys, Revision: revision})
	if err != nil {
		return nil, err
	}
	if read == nil {
		return nil, corrupt()
	}
	if read.ReadRevision <= 0 || revision != 0 && revision != read.ReadRevision || len(read.Values) != len(keys) {
		keyvalue.ClearValues(read.Values)
		return nil, corrupt()
	}
	for index, row := range read.Values {
		if row != nil && (row.Key != keys[index] || row.ModRevision <= 0 || row.ModRevision > read.ReadRevision) {
			keyvalue.ClearValues(read.Values)
			return nil, corrupt()
		}
	}
	return read, nil
}

func corrupt() error { return errs.New(errs.KindInternal, "Reviewed Preview preset record is invalid") }
