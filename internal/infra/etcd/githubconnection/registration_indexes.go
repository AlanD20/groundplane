package githubconnection

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"time"

	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const (
	registrationStateKind       = "github-app-registration-state"
	registrationDeadlineKind    = "github-app-registration-deadline"
	registrationDeadlinesPrefix = registrationPrefix + "deadlines/"
	registrationDeadlineFormat  = "20060102T150405.000000000Z"
	// A sweep reads one ordered page and never loads the protected payloads.
	MaximumRegistrationSweep = 64
)

type registrationDeadline struct {
	Identity RegistrationIdentity `json:"identity"`
	At       time.Time            `json:"at"`
}

type DueRegistration struct {
	Identity RegistrationIdentity
	Revision int64
	Deadline time.Time
}

func registrationStateKey(digest [sha256.Size]byte) string {
	return registrationPrefix + "states/" + hex.EncodeToString(digest[:])
}

func registrationDeadlineKey(id string, at time.Time) string {
	return registrationDeadlinesPrefix + at.Format(registrationDeadlineFormat) + "/" + id
}

func pendingDeadline(record Registration) time.Time {
	switch record.Phase {
	case RegistrationAwaitingGitHub, RegistrationAwaitingInstallation:
		return record.ExpiresAt
	case RegistrationExchanging:
		return record.Exchange.Until
	case RegistrationExchangeUnknown:
		if record.Proof != nil {
			return record.ExpiresAt
		}
		return time.Time{}
	default:
		return time.Time{}
	}
}

func prepareRegistrationIndexes(
	current keyvalue.Versioned[Registration], next Registration,
	conditions []keyvalue.Condition, mutations []keyvalue.Mutation,
) ([]keyvalue.Condition, []keyvalue.Mutation, error) {
	if previous := current.Record.Proof; previous != nil {
		key := registrationStateKey(previous.State)
		conditions = append(conditions, keyvalue.Condition{Key: key, ModRevision: current.Revision})
		if next.Proof == nil {
			mutations = append(mutations, keyvalue.Mutation{Type: keyvalue.MutationDelete, Key: key})
		} else if *previous != *next.Proof {
			return conditions, mutations, corruption()
		}
	}
	if next.Proof != nil {
		state, err := recordcodec.Encode(registrationStateKind, next.Identity)
		if err != nil {
			return conditions, mutations, err
		}
		key := registrationStateKey(next.Proof.State)
		if current.Record.Proof == nil {
			conditions = append(conditions, keyvalue.Condition{Key: key})
		}
		mutations = append(mutations, keyvalue.Mutation{Type: keyvalue.MutationPut, Key: key, Value: state})
	}
	before, after := pendingDeadline(current.Record), pendingDeadline(next)
	if !before.IsZero() {
		key := registrationDeadlineKey(next.Identity.ID, before)
		conditions = append(conditions, keyvalue.Condition{Key: key, ModRevision: current.Revision})
		if !before.Equal(after) {
			mutations = append(mutations, keyvalue.Mutation{Type: keyvalue.MutationDelete, Key: key})
		}
	}
	if !after.IsZero() {
		value, err := recordcodec.Encode(
			registrationDeadlineKind,
			registrationDeadline{Identity: next.Identity, At: after},
		)
		if err != nil {
			return conditions, mutations, err
		}
		key := registrationDeadlineKey(next.Identity.ID, after)
		if !before.Equal(after) {
			conditions = append(conditions, keyvalue.Condition{Key: key})
		}
		mutations = append(mutations, keyvalue.Mutation{Type: keyvalue.MutationPut, Key: key, Value: value})
	}
	return conditions, mutations, nil
}

// LookupRegistrationCallback locates the exact record from the opaque state
// digest. Callers must authenticate the browser before using the identity.
// Only ClaimRegistrationExchange can grant conversion.
func (repository *Repository) LookupRegistrationCallback(
	ctx context.Context, digest [sha256.Size]byte,
) (RegistrationIdentity, error) {
	if err := keyvalue.ValidateContext(ctx); err != nil {
		return RegistrationIdentity{}, err
	}
	if !nonzeroDigest(digest) {
		return RegistrationIdentity{}, registrationNotFound()
	}
	key := registrationStateKey(digest)
	read, err := repository.store.GetMany(ctx, keyvalue.GetManyRequest{Keys: []string{key}})
	if err != nil {
		return RegistrationIdentity{}, err
	}
	if !registrationPointRead(read, key, 0) {
		return RegistrationIdentity{}, corruption()
	}
	defer keyvalue.ClearValues(read.Values)
	entry := read.Values[0]
	if entry == nil {
		return RegistrationIdentity{}, registrationNotFound()
	}
	identity, err := recordcodec.Decode[RegistrationIdentity](entry.Value, registrationStateKind)
	if err != nil || !validRegistrationIdentity(identity) {
		return RegistrationIdentity{}, corruption()
	}
	current, err := repository.readRegistration(ctx, identity, read.ReadRevision)
	if err != nil {
		return RegistrationIdentity{}, err
	}
	defer clearRegistrationCiphertext(current.Record)
	if current.Revision != entry.ModRevision || current.Record.Proof == nil || current.Record.Proof.State != digest {
		return RegistrationIdentity{}, corruption()
	}
	return identity, nil
}

// DueRegistrations returns the oldest due states. The lease row and exact
// registration revision advance together, so a stale sweep cannot expire a
// newly staged result. Each successful expiry removes its entry from the scan.
func (repository *Repository) DueRegistrations(
	ctx context.Context,
	at time.Time,
	limit int64,
) ([]DueRegistration, error) {
	if err := keyvalue.ValidateContext(ctx); err != nil {
		return nil, err
	}
	if !recordcodec.IsCanonicalUTC(at) || limit < 1 || limit > MaximumRegistrationSweep {
		return nil, errs.New(errs.KindValidationFailed, "registration sweep time or bound is invalid")
	}
	page, err := repository.store.Range(ctx, keyvalue.RangeRequest{Prefix: registrationDeadlinesPrefix, Limit: limit})
	if err != nil {
		return nil, err
	}
	if page == nil || page.ReadRevision <= 0 || int64(len(page.Values)) > limit || page.More && len(page.Values) == 0 {
		return nil, corruption()
	}
	defer keyvalue.ClearRangeValues(page.Values)
	result := make([]DueRegistration, 0, len(page.Values))
	last := ""
	for _, entry := range page.Values {
		deadline, err := recordcodec.Decode[registrationDeadline](entry.Value, registrationDeadlineKind)
		if err != nil || !validRegistrationIdentity(deadline.Identity) || !recordcodec.IsCanonicalUTC(deadline.At) ||
			entry.Key <= last || !registrationEntryAt(&entry, registrationDeadlineKey(deadline.Identity.ID, deadline.At), page.ReadRevision) {
			return nil, corruption()
		}
		if deadline.At.After(at) {
			break
		}
		last = entry.Key
		result = append(
			result,
			DueRegistration{Identity: deadline.Identity, Revision: entry.ModRevision, Deadline: deadline.At},
		)
	}
	return result, nil
}
