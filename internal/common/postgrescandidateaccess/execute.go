package postgrescandidateaccess

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"slices"

	"github.com/AlanD20/groundplane/pkg/errs"
)

// Candidate exposes closed actions on the exact locally attested candidate
// socket only. InstallCredential may set LOGIN and change the approved role's
// password. VerifyCredential must independently verify it without logging any
// password or verifier. Grant may add the exact managed privilege profile on an
// already present database after verifying its owner. No action may create a
// database, change ownership, or select a general-purpose command or endpoint.
type Candidate interface {
	Observe(context.Context, Scope) (Catalog, error)
	InstallCredential(context.Context, Scope, string, []byte) error
	VerifyCredential(context.Context, Scope, string, []byte) error
	Grant(context.Context, Scope, Grant) error
}

// UseCredential opens the exact encrypted generation only within consume and
// clears it before returning. It must invoke consume synchronously exactly once.
type UseCredential func(ctx context.Context, generation Generation, consume func([]byte) error) error

// Proof contains no role credential or secret-derived verifier.
type Proof struct {
	Scope               Scope
	CatalogSHA256       string
	ConsumerCount       int
	CredentialsVerified int
}

// Reconcile refuses unknown historical access before obtaining credentials.
// It applies the reviewed current passwords and only approved missing grants,
// then checks the exact effective access again. If a candidate changes or a
// command fails, the isolated runtime does not produce promotion proof.
func (plan Plan) Reconcile(ctx context.Context, candidate Candidate, use UseCredential) (Proof, error) {
	if ctx == nil || candidate == nil || len(plan.review.Credentials) != 0 && use == nil ||
		plan.scope.GrantRevision <= 0 {
		return Proof{}, conflict("PostgreSQL candidate access execution is incomplete")
	}
	baseline, err := candidate.Observe(ctx, plan.scope)
	if err != nil {
		return Proof{}, err
	}
	missing, err := plan.classify(baseline, false)
	if err != nil {
		return Proof{}, err
	}
	for _, credential := range plan.review.Credentials {
		if err := reconcileCredential(ctx, candidate, plan.scope, credential, use); err != nil {
			return Proof{}, err
		}
	}
	for _, grant := range missing {
		if err := candidate.Grant(ctx, plan.scope, grant); err != nil {
			return Proof{}, err
		}
	}
	final, err := candidate.Observe(ctx, plan.scope)
	if err != nil {
		return Proof{}, err
	}
	if _, err := plan.classify(final, true); err != nil {
		return Proof{}, err
	}
	digest, err := canonicalCatalogDigest(final)
	if err != nil {
		return Proof{}, err
	}
	return Proof{Scope: plan.scope, CatalogSHA256: digest,
		ConsumerCount: len(plan.review.Consumers), CredentialsVerified: len(plan.review.Credentials)}, nil
}

func reconcileCredential(
	ctx context.Context,
	candidate Candidate,
	scope Scope,
	credential Credential,
	use UseCredential,
) error {
	calls := 0
	verified := false
	err := use(ctx, credential.Generation, func(password []byte) error {
		calls++
		if calls != 1 || !ValidGeneratedPassword(password) {
			return unreconciledCredential()
		}
		if err := candidate.InstallCredential(ctx, scope, credential.Role, password); err != nil {
			return unreconciledCredential()
		}
		if err := candidate.VerifyCredential(ctx, scope, credential.Role, password); err != nil {
			return unreconciledCredential()
		}
		verified = true
		return nil
	})
	if err != nil || calls != 1 || !verified {
		return unreconciledCredential()
	}
	return nil
}

// ValidGeneratedPassword checks the exact Groundplane password encoding.
func ValidGeneratedPassword(password []byte) bool {
	var random [32]byte
	if len(password) != base64.RawURLEncoding.EncodedLen(len(random)) {
		return false
	}
	count, err := base64.RawURLEncoding.Strict().Decode(random[:], password)
	clear(random[:])
	return err == nil && count == len(random)
}

func unreconciledCredential() error {
	return conflict("PostgreSQL candidate could not verify the exact current credential generation")
}

func canonicalCatalogDigest(catalog Catalog) (string, error) {
	catalog.Roles = slices.SortedFunc(slices.Values(catalog.Roles), func(left, right Role) int {
		return cmp.Compare(left.Name, right.Name)
	})
	catalog.Databases = slices.SortedFunc(slices.Values(catalog.Databases), func(left, right Database) int {
		return cmp.Compare(left.Name, right.Name)
	})
	catalog.Memberships = slices.SortedFunc(slices.Values(catalog.Memberships), func(left, right Membership) int {
		return cmp.Or(cmp.Compare(left.Member, right.Member), cmp.Compare(left.Role, right.Role))
	})
	catalog.Access = slices.SortedFunc(slices.Values(catalog.Access), func(left, right EffectiveAccess) int {
		return cmp.Or(cmp.Compare(left.Role, right.Role), cmp.Compare(left.Database, right.Database))
	})
	encoded, err := json.Marshal(catalog)
	if err != nil {
		return "", errs.Wrap(errs.KindInternal, err)
	}
	digest := sha256.Sum256(encoded)
	return hex.EncodeToString(digest[:]), nil
}
