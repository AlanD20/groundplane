package githubconnection

import (
	"context"
	"crypto/sha256"
	"slices"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const registrationKind = "github-app-registration"
const registrationPrefix = "/v1/github-app-registrations/"
const maximumRegistrationBytes = 256 << 10

type RegistrationPublication func(Registration) ([]keyvalue.Condition, []keyvalue.Mutation, error)

func registrationKey(id string) string { return registrationPrefix + "records/" + id }

func (repository *Repository) CreateRegistration(
	ctx context.Context, input RegistrationBegin, guards []keyvalue.Condition, publications ...RegistrationPublication,
) (keyvalue.Versioned[Registration], error) {
	if err := keyvalue.ValidateContext(ctx); err != nil {
		return keyvalue.Versioned[Registration]{}, err
	}
	record, err := BeginRegistration(input)
	if err != nil {
		return keyvalue.Versioned[Registration]{}, err
	}
	owners, err := repository.ownerGuard(ctx, record.Identity.Scope, 0)
	if err != nil {
		clearRegistrationCiphertext(record)
		return keyvalue.Versioned[Registration]{}, err
	}
	return repository.writeRegistration(
		ctx,
		keyvalue.Versioned[Registration]{},
		record,
		slices.Concat(guards, owners),
		publications...)
}

// GetRegistration returns storage state for an exact live owner. Callers must
// project only public metadata. Ciphertext in the returned record is owned by
// the caller and can be cleared after use.
func (repository *Repository) GetRegistration(
	ctx context.Context, identity RegistrationIdentity,
) (keyvalue.Versioned[Registration], error) {
	record, err := repository.readRegistration(ctx, identity, 0)
	if err != nil {
		return keyvalue.Versioned[Registration]{}, err
	}
	if _, err := repository.ownerGuard(ctx, identity.Scope, record.ReadRevision); err != nil {
		clearRegistrationCiphertext(record.Record)
		return keyvalue.Versioned[Registration]{}, err
	}
	return record, nil
}

func (repository *Repository) ClaimRegistrationExchange(
	ctx context.Context, expectedRevision int64, callback RegistrationCallback,
) (keyvalue.Versioned[Registration], error) {
	return repository.applyRegistration(
		ctx,
		callback.Identity,
		expectedRevision,
		true,
		func(record Registration) (Registration, error) {
			return record.ClaimExchange(callback)
		},
	)
}

func (repository *Repository) StageRegistrationApp(
	ctx context.Context, identity RegistrationIdentity, expectedRevision int64,
	credentials ProtectedRegistrationCredentials, at time.Time,
) (keyvalue.Versioned[Registration], error) {
	return repository.applyRegistration(
		ctx,
		identity,
		expectedRevision,
		true,
		func(record Registration) (Registration, error) {
			return record.StageApp(identity, credentials, at)
		},
	)
}

func (repository *Repository) MarkRegistrationExchangeUnknown(
	ctx context.Context, identity RegistrationIdentity, expectedRevision int64, attemptID string, at time.Time,
) (keyvalue.Versioned[Registration], error) {
	return repository.applyRegistration(
		ctx,
		identity,
		expectedRevision,
		false,
		func(record Registration) (Registration, error) {
			return record.MarkExchangeUnknown(identity, attemptID, at)
		},
	)
}

func (repository *Repository) CancelRegistration(
	ctx context.Context, identity RegistrationIdentity, expectedRevision int64, at time.Time,
	publications ...RegistrationPublication,
) (keyvalue.Versioned[Registration], error) {
	return repository.applyRegistration(
		ctx,
		identity,
		expectedRevision,
		true,
		func(record Registration) (Registration, error) {
			return record.Cancel(identity, at)
		},
		publications...,
	)
}

func (repository *Repository) RedeemRegistrationLaunch(
	ctx context.Context, identity RegistrationIdentity, expectedRevision int64, digest [sha256.Size]byte,
	proof RegistrationProof, at time.Time,
) (keyvalue.Versioned[Registration], error) {
	return repository.applyRegistration(
		ctx,
		identity,
		expectedRevision,
		true,
		func(record Registration) (Registration, error) {
			return record.redeemLaunch(identity, digest, proof, at)
		},
	)
}

// ExpireRegistration also recovers abandoned exchange leases. A removed owner
// must not prevent cleanup of its pending protected material.
func (repository *Repository) ExpireRegistration(
	ctx context.Context, identity RegistrationIdentity, expectedRevision int64, at time.Time,
) (keyvalue.Versioned[Registration], error) {
	return repository.applyRegistration(
		ctx,
		identity,
		expectedRevision,
		false,
		func(record Registration) (Registration, error) {
			return record.Expire(identity, at)
		},
	)
}

type RegistrationConnectInput struct {
	Identity         RegistrationIdentity
	ExpectedRevision int64
	Installation     VerifiedRegistrationInstallation
	Receipt          RegistrationReceipt
	ProtectedBinding RegistrationCredentialBinding
	// Credentials were opened and checked in the Controller. The existing
	// connection writer only seals them into their final connection identity.
	Credentials Credentials
	Guards      []keyvalue.Condition
	At          time.Time
}

func (repository *Repository) ConnectRegistration(
	ctx context.Context, input RegistrationConnectInput, publications ...Publication,
) (keyvalue.Versioned[Connection], error) {
	current, err := repository.exactRegistration(ctx, input.Identity, input.ExpectedRevision)
	if err != nil {
		return keyvalue.Versioned[Connection]{}, err
	}
	defer clearRegistrationCiphertext(current.Record)
	next, err := current.Record.Connect(input.Identity, input.Installation, input.Receipt, input.At)
	if err != nil {
		return keyvalue.Versioned[Connection]{}, err
	}
	if input.ProtectedBinding != current.Record.Credentials.Binding {
		return keyvalue.Versioned[Connection]{}, registrationConflict()
	}
	conditions, mutations, err := prepareRegistrationWrite(current, next)
	if err != nil {
		return keyvalue.Versioned[Connection]{}, err
	}
	defer keyvalue.ClearMutationValues(mutations)
	return repository.Create(ctx, CreateInput{
		ID: input.Receipt.ConnectionID, Scope: input.Identity.Scope, Name: current.Record.Name,
		AppID: input.ProtectedBinding.App.ID, InstallationID: input.Receipt.Intent.InstallationID,
		PrivateKeyPEM: input.Credentials.PrivateKeyPEM, WebhookSecret: input.Credentials.WebhookSecret,
		CreatedAt: input.At,
	}, slices.Concat(input.Guards, conditions), append(slices.Clone(publications), func(Connection) ([]keyvalue.Condition, []keyvalue.Mutation, error) {
		return nil, mutations, nil
	})...)
}

func (repository *Repository) applyRegistration(
	ctx context.Context, identity RegistrationIdentity, expectedRevision int64, requiresLiveOwner bool,
	step func(Registration) (Registration, error),
	publications ...RegistrationPublication,
) (keyvalue.Versioned[Registration], error) {
	current, err := repository.exactRegistration(ctx, identity, expectedRevision)
	if err != nil {
		return keyvalue.Versioned[Registration]{}, err
	}
	defer clearRegistrationCiphertext(current.Record)
	next, err := step(current.Record)
	if err != nil {
		return keyvalue.Versioned[Registration]{}, err
	}
	var guards []keyvalue.Condition
	if requiresLiveOwner {
		guards, err = repository.ownerGuard(ctx, identity.Scope, current.ReadRevision)
		if err != nil {
			clearRegistrationCiphertext(next)
			return keyvalue.Versioned[Registration]{}, err
		}
	}
	return repository.writeRegistration(ctx, current, next, guards, publications...)
}

func (repository *Repository) exactRegistration(
	ctx context.Context, identity RegistrationIdentity, expectedRevision int64,
) (keyvalue.Versioned[Registration], error) {
	if expectedRevision <= 0 {
		return keyvalue.Versioned[Registration]{}, errs.New(
			errs.KindValidationFailed,
			"registration revision is required",
		)
	}
	current, err := repository.readRegistration(ctx, identity, 0)
	if err != nil {
		return keyvalue.Versioned[Registration]{}, err
	}
	if current.Revision != expectedRevision {
		clearRegistrationCiphertext(current.Record)
		return keyvalue.Versioned[Registration]{}, registrationConflict()
	}
	return current, nil
}

func (repository *Repository) readRegistration(
	ctx context.Context, identity RegistrationIdentity, at int64,
) (keyvalue.Versioned[Registration], error) {
	if err := keyvalue.ValidateContext(ctx); err != nil {
		return keyvalue.Versioned[Registration]{}, err
	}
	if !validRegistrationIdentity(identity) {
		return keyvalue.Versioned[Registration]{}, errs.New(
			errs.KindValidationFailed,
			"registration identity is invalid",
		)
	}
	key := registrationKey(identity.ID)
	read, err := repository.store.GetMany(ctx, keyvalue.GetManyRequest{Keys: []string{key}, Revision: at})
	if err != nil {
		return keyvalue.Versioned[Registration]{}, err
	}
	if !registrationPointRead(read, key, at) {
		return keyvalue.Versioned[Registration]{}, corruption()
	}
	defer keyvalue.ClearValues(read.Values)
	entry := read.Values[0]
	if entry == nil {
		return keyvalue.Versioned[Registration]{}, registrationNotFound()
	}
	if len(entry.Value) > maximumRegistrationBytes {
		return keyvalue.Versioned[Registration]{}, corruption()
	}
	record, err := recordcodec.Decode[Registration](entry.Value, registrationKind)
	if err != nil || record.Validate() != nil || record.Identity.ID != identity.ID {
		clearRegistrationCiphertext(record)
		return keyvalue.Versioned[Registration]{}, corruption()
	}
	if record.Identity != identity {
		clearRegistrationCiphertext(record)
		return keyvalue.Versioned[Registration]{}, registrationNotFound()
	}
	return keyvalue.Versioned[Registration]{
		Record:       record,
		Revision:     entry.ModRevision,
		ReadRevision: read.ReadRevision,
	}, nil
}

func (repository *Repository) writeRegistration(
	ctx context.Context, current keyvalue.Versioned[Registration], next Registration, guards []keyvalue.Condition,
	publications ...RegistrationPublication,
) (written keyvalue.Versioned[Registration], err error) {
	defer func() {
		if err != nil {
			clearRegistrationCiphertext(next)
		}
	}()
	conditions, mutations, err := prepareRegistrationWrite(current, next)
	if err != nil {
		return written, err
	}
	defer func() { keyvalue.ClearMutationValues(mutations) }()
	for _, publish := range publications {
		fences, writes, err := publish(next)
		conditions = append(conditions, fences...)
		mutations = append(mutations, writes...)
		if err != nil {
			return written, err
		}
	}
	result, err := repository.store.Transact(ctx, slices.Concat(conditions, guards), mutations)
	defer keyvalue.ClearValues(result.FailureReads)
	if err != nil {
		return written, err
	}
	if !result.Succeeded {
		return written, registrationConflict()
	}
	if result.Revision <= current.Revision || result.Revision <= 0 {
		return written, corruption()
	}
	return keyvalue.Versioned[Registration]{Record: next, Revision: result.Revision, ReadRevision: result.Revision}, nil
}

func prepareRegistrationWrite(
	current keyvalue.Versioned[Registration], next Registration,
) ([]keyvalue.Condition, []keyvalue.Mutation, error) {
	if err := next.Validate(); err != nil {
		return nil, nil, err
	}
	key := registrationKey(next.Identity.ID)
	value, err := recordcodec.Encode(registrationKind, next)
	if err != nil {
		return nil, nil, err
	}
	conditions := []keyvalue.Condition{{Key: key, ModRevision: current.Revision}}
	mutations := []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: value}}
	conditions, mutations, err = prepareRegistrationIndexes(current, next, conditions, mutations)
	if err != nil {
		keyvalue.ClearMutationValues(mutations)
		return nil, nil, err
	}
	return conditions, mutations, nil
}

func validRegistrationIdentity(identity RegistrationIdentity) bool {
	return ids.Validate(RegistrationIDKind, identity.ID) == nil && identity.Scope.validate() == nil
}

func registrationPointRead(read *keyvalue.GetManyResult, key string, at int64) bool {
	return read != nil && read.ReadRevision > 0 && (at == 0 || read.ReadRevision == at) &&
		len(read.Values) == 1 && registrationEntryAt(read.Values[0], key, read.ReadRevision)
}

func registrationEntryAt(entry *keyvalue.KeyValue, key string, at int64) bool {
	return entry == nil || entry.Key == key && entry.ModRevision > 0 && entry.ModRevision <= at
}

func registrationNotFound() error {
	return errs.New(errs.KindRequestNotFound, "GitHub App registration was not found")
}

func clearRegistrationCiphertext(record Registration) {
	if record.Launch != nil {
		clear(record.Launch.Ciphertext)
	}
	if record.Credentials != nil {
		clear(record.Credentials.Ciphertext)
	}
}
