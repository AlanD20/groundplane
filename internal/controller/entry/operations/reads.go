package operations

import (
	"context"
	"unicode/utf8"

	"github.com/AlanD20/groundplane/internal/core"
	entryrecord "github.com/AlanD20/groundplane/internal/infra/etcd/entries"
	entryvalues "github.com/AlanD20/groundplane/internal/infra/etcd/entryvalues"
	projectionrecord "github.com/AlanD20/groundplane/internal/infra/etcd/environmentqueries"
	hierarchyrecord "github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	etcdstore "github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/controller/secretvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type entryReadRepository interface {
	GetEnvironment(context.Context, string) (etcdstore.Versioned[hierarchyrecord.EnvironmentRecord], error)
	GetEntry(context.Context, string) (etcdstore.Versioned[entryrecord.Record], error)
	ListEntries(context.Context, string, etcdstore.PageRequest) (etcdstore.Page[entryrecord.Record], error)
	GetEnvironmentEntryDeclarations(
		context.Context,
		string,
	) (etcdstore.Versioned[projectionrecord.EntryDeclarations], bool, error)
	GetEnvironmentEntryDeclarationsRevision(
		context.Context,
		string,
		string,
	) (etcdstore.Versioned[projectionrecord.EntryDeclarations], bool, error)
	GetSecretEntryValue(
		context.Context,
		string,
		string,
	) (entryvalues.SecretGeneration, bool, error)
	GetPlainEntryValue(
		context.Context,
		string,
		string,
	) (entryvalues.PlainGeneration, bool, error)
}

type entryReadService struct {
	repository entryReadRepository
	protector  *secretvalue.Protector
}

func NewReadService(
	repository entryReadRepository,
	protector *secretvalue.Protector,
) (*entryReadService, error) {
	if repository == nil || protector == nil {
		return nil, errs.New(errs.KindInternal, "Entry read dependencies are not configured")
	}
	return &entryReadService{repository: repository, protector: protector}, nil
}

func (service *entryReadService) ListEntries(
	ctx context.Context,
	environmentID string,
	request etcdstore.PageRequest,
) (etcdstore.Page[entryrecord.Record], error) {
	if ctx == nil {
		return etcdstore.Page[entryrecord.Record]{}, errs.New(errs.KindInternal, "Entry list context is required")
	}
	if ids.Validate(ids.KindEnvironment, environmentID) != nil {
		return etcdstore.Page[entryrecord.Record]{}, errs.New(
			errs.KindValidationFailed,
			"Entry list requires a stable Environment id",
		)
	}
	if request.Limit < 0 {
		return etcdstore.Page[entryrecord.Record]{}, errs.New(
			errs.KindValidationFailed,
			"Entry list limit must be a positive integer",
		)
	}
	if _, err := service.repository.GetEnvironment(ctx, environmentID); err != nil {
		return etcdstore.Page[entryrecord.Record]{}, err
	}
	if page, found, err := service.listProjectedEntries(ctx, environmentID, request); err != nil || found {
		return page, err
	}
	return service.repository.ListEntries(ctx, environmentID, request)
}

func (service *entryReadService) GetEntry(
	ctx context.Context,
	entryID string,
) (etcdstore.Versioned[entryrecord.Record], error) {
	if ctx == nil {
		return etcdstore.Versioned[entryrecord.Record]{}, errs.New(errs.KindInternal, "Entry read context is required")
	}
	if ids.Validate(ids.KindEnvEntry, entryID) != nil {
		return etcdstore.Versioned[entryrecord.Record]{}, errs.New(
			errs.KindValidationFailed,
			"Entry read requires a stable Entry id",
		)
	}
	return service.repository.GetEntry(ctx, entryID)
}

func (service *entryReadService) RevealEntry(ctx context.Context, entryID string) (string, error) {
	current, err := service.GetEntry(ctx, entryID)
	if err != nil {
		return "", err
	}
	switch current.Record.Entry.Kind {
	case core.EntryKindEnv, core.EntryKindFile:
	default:
		return "", errs.New(errs.KindValidationFailed, "Entry value read requires a valid Entry kind")
	}
	var revealed string
	available, err := service.openSelectedValue(ctx, current.Record, func(plaintext []byte) error {
		if !utf8.Valid(plaintext) {
			return errs.New(errs.KindInternal, "Entry plaintext is not valid UTF-8")
		}
		revealed = string(plaintext)
		return nil
	})
	if err != nil {
		return "", err
	}
	if !available {
		return "", errs.New(
			errs.KindStateConflict,
			"Entry value is not available; check its Blueprint Apply or creation Task",
		)
	}
	return revealed, nil
}

// SecretValueEmpty reports only whether the selected protected generation is empty.
// It never retains or returns the opened bytes.
func (service *entryReadService) SecretValueEmpty(
	ctx context.Context,
	record entryrecord.Record,
) (bool, error) {
	if !record.Entry.Secret {
		return false, errs.New(errs.KindValidationFailed, "Entry empty-value status requires a secret Entry")
	}
	empty := false
	_, err := service.openSelectedValue(ctx, record, func(plaintext []byte) error {
		empty = len(plaintext) == 0
		return nil
	})
	return empty, err
}

func (service *entryReadService) openSelectedValue(
	ctx context.Context,
	record entryrecord.Record,
	consume secretvalue.PlaintextConsumer,
) (bool, error) {
	if record.Entry.Source.Kind == core.SourceEntryRef {
		resolved, found, err := service.selectedAliasValueRecord(ctx, record)
		if err != nil || !found {
			return false, err
		}
		record = resolved
	}
	if !record.Entry.Encrypted() {
		stored, found, err := service.repository.GetPlainEntryValue(
			ctx,
			record.Entry.ID,
			record.CurrentValueGenerationID,
		)
		if err != nil || !found {
			return found, err
		}
		defer clear(stored.Content)
		if stored.EnvironmentID != record.EnvironmentID || stored.EntryID != record.Entry.ID ||
			stored.GenerationID != record.CurrentValueGenerationID {
			return false, errs.New(errs.KindInternal, "Entry selected plain value generation is missing or mismatched")
		}
		return true, consume(stored.Content)
	}
	stored, found, err := service.repository.GetSecretEntryValue(
		ctx,
		record.Entry.ID,
		record.CurrentValueGenerationID,
	)
	if err != nil {
		return false, err
	}
	defer clear(stored.Ciphertext)
	// Declared Entries precede value settlement (including Attach-derived values).
	// Missing bytes do not hide metadata or justify an empty-value badge. Reveal
	// remains unavailable; execution and recovery retain their strict value checks.
	if !found {
		return false, nil
	}
	if stored.EnvironmentID != record.EnvironmentID ||
		stored.EntryID != record.Entry.ID ||
		stored.GenerationID != record.CurrentValueGenerationID {
		return false, errs.New(errs.KindInternal, "Entry selected secret value generation is missing or mismatched")
	}
	envelope, err := secretvalue.Restore(secretvalue.Metadata{
		Version: secretvalue.EnvelopeVersion(stored.EnvelopeVersion),
		Cipher:  secretvalue.CipherSuite(stored.Cipher),
		Digest: secretvalue.Digest{
			Algorithm: secretvalue.DigestAlgorithm(stored.DigestAlgorithm),
			Value:     stored.CiphertextSHA256,
		},
	}, stored.Ciphertext)
	if err != nil {
		return false, err
	}
	defer envelope.Clear()
	return true, service.protector.Open(ctx, envelope, consume)
}

func (service *entryReadService) selectedAliasValueRecord(
	ctx context.Context,
	alias entryrecord.Record,
) (entryrecord.Record, bool, error) {
	projection, found, err := service.repository.GetEnvironmentEntryDeclarations(ctx, alias.EnvironmentID)
	if err != nil || !found {
		return entryrecord.Record{}, false, err
	}
	for _, record := range projection.Record.Entries {
		if entryrecord.EqualRecord(record, alias) {
			resolved, err := entryrecord.IndexValueRecords(projection.Record.Entries).Resolve(record)
			return resolved, err == nil, err
		}
	}
	return entryrecord.Record{}, false, nil
}

type durableEntryReadRepository struct {
	hierarchy *etcd.HierarchyRepository
	entries   *etcd.EntryRepository
	values    *entryvalues.Repository
}

func NewReadRepository(
	hierarchy *etcd.HierarchyRepository,
	entries *etcd.EntryRepository,
	values *entryvalues.Repository,
) (*durableEntryReadRepository, error) {
	if hierarchy == nil || entries == nil || values == nil {
		return nil, errs.New(errs.KindInternal, "Entry read repositories are not configured")
	}
	return &durableEntryReadRepository{hierarchy: hierarchy, entries: entries, values: values}, nil
}

func (repository *durableEntryReadRepository) GetEnvironment(
	ctx context.Context,
	id string,
) (etcdstore.Versioned[hierarchyrecord.EnvironmentRecord], error) {
	return repository.hierarchy.GetEnvironment(ctx, id)
}

func (repository *durableEntryReadRepository) GetEntry(
	ctx context.Context,
	id string,
) (etcdstore.Versioned[entryrecord.Record], error) {
	environmentID, found, err := repository.entries.ResolveBlueprintEntryEnvironment(ctx, id)
	if err != nil {
		return etcdstore.Versioned[entryrecord.Record]{}, err
	}
	if !found {
		declared, exists, err := repository.hierarchy.FindDeclaredEntry(ctx, id)
		if err != nil || exists {
			return declared, err
		}
		return repository.entries.GetEntry(ctx, id)
	}
	projection, found, err := repository.hierarchy.GetEnvironmentEntryDeclarations(ctx, environmentID)
	if err != nil {
		return etcdstore.Versioned[entryrecord.Record]{}, err
	}
	if found {
		for _, record := range projection.Record.Entries {
			if record.Entry.ID == id {
				return etcdstore.Versioned[entryrecord.Record]{
					Record: record, Revision: projection.Revision, ReadRevision: projection.ReadRevision,
				}, nil
			}
		}
	}
	return etcdstore.Versioned[entryrecord.Record]{}, errs.New(errs.KindEntryNotFound, "Entry was not found")
}

func (repository *durableEntryReadRepository) GetEnvironmentEntryDeclarations(
	ctx context.Context,
	environmentID string,
) (etcdstore.Versioned[projectionrecord.EntryDeclarations], bool, error) {
	return repository.hierarchy.GetEnvironmentEntryDeclarations(ctx, environmentID)
}

func (repository *durableEntryReadRepository) GetEnvironmentEntryDeclarationsRevision(
	ctx context.Context,
	environmentID string,
	revisionID string,
) (etcdstore.Versioned[projectionrecord.EntryDeclarations], bool, error) {
	return repository.hierarchy.GetEnvironmentEntryDeclarationsRevision(ctx, environmentID, revisionID)
}

func (repository *durableEntryReadRepository) ListEntries(
	ctx context.Context,
	environmentID string,
	request etcdstore.PageRequest,
) (etcdstore.Page[entryrecord.Record], error) {
	return repository.entries.ListEntries(ctx, environmentID, request)
}

func (repository *durableEntryReadRepository) GetSecretEntryValue(
	ctx context.Context,
	entryID string,
	generationID string,
) (entryvalues.SecretGeneration, bool, error) {
	return repository.values.GetSecret(ctx, entryID, generationID)
}

func (repository *durableEntryReadRepository) GetPlainEntryValue(
	ctx context.Context,
	entryID string,
	generationID string,
) (entryvalues.PlainGeneration, bool, error) {
	return repository.values.GetPlain(ctx, entryID, generationID)
}
