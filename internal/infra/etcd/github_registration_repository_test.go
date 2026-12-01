package etcd

import (
	"context"
	"crypto/sha256"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/deletions"
	"github.com/AlanD20/groundplane/internal/infra/etcd/githubconnection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func TestGitHubRegistrationConnectPublishesOrLosesCancellationAtomically(t *testing.T) {
	for _, cancelWins := range []bool{false, true} {
		name := "connection wins"
		if cancelWins {
			name = "cancellation wins"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			fixture := newGitHubRegistrationFixture(t)
			ctx := t.Context()
			begun := fixture.create(t)
			exchanging := fixture.claim(t, begun)
			staged := fixture.stage(t, exchanging)
			proof := staged.Record.Credentials.Binding
			at := staged.Record.UpdatedAt.Add(time.Second)
			intent := githubconnection.RegistrationConnectIntent{
				InstallationID: 91, RequestDigest: sha256.Sum256([]byte("exact Connect request")),
			}
			receipt := githubconnection.RegistrationReceipt{
				Intent:       intent,
				ConnectionID: ids.New(githubconnection.IDKind),
			}
			input := githubconnection.RegistrationConnectInput{
				Identity: staged.Record.Identity, ExpectedRevision: staged.Revision, At: at,
				Installation: githubconnection.VerifiedRegistrationInstallation{
					AppID: proof.App.ID, InstallationID: intent.InstallationID, Account: proof.App.Owner, VerifiedAt: at,
				},
				Receipt: receipt, ProtectedBinding: proof,
				Credentials: githubconnection.Credentials{PrivateKeyPEM: []byte("synthetic test key")},
			}
			if cancelWins {
				fixture.cipher.beforeSeal = func() {
					if _, err := fixture.repository.CancelRegistration(ctx, input.Identity, staged.Revision, at); err != nil {
						t.Fatalf("cancel staged registration: %v", err)
					}
				}
			}
			connected, err := fixture.repository.ConnectRegistration(ctx, input)
			if cancelWins {
				if !isKind(err, errs.KindStateConflict) {
					t.Fatalf("connection ignored winning cancellation: %v", err)
				}
			} else if err != nil || connected.Record.ID != receipt.ConnectionID || connected.Record.Scope != input.Identity.Scope {
				t.Fatalf("did not publish exact connection: %+v / %v", connected, err)
			}
			final, err := fixture.repository.GetRegistration(ctx, input.Identity)
			if err != nil || final.Record.Credentials != nil || final.Record.Proof != nil {
				t.Fatalf("terminal registration retained sensitive state, error %v", err)
			}
			if _, err := fixture.repository.LookupRegistrationCallback(ctx, begun.Record.Proof.State); !isKind(
				err,
				errs.KindRequestNotFound,
			) {
				t.Fatalf("terminal state retained the callback index: %v", err)
			}
			if cancelWins {
				if final.Record.Phase != githubconnection.RegistrationCancelled {
					t.Fatalf("cancellation phase = %s", final.Record.Phase)
				}
				if _, err := fixture.repository.Get(ctx, input.Identity.Scope, receipt.ConnectionID); !isKind(
					err,
					errs.KindRequestNotFound,
				) {
					t.Fatalf("losing Connect left a connection: %v", err)
				}
				return
			}
			if connected.Revision != final.Revision {
				t.Fatal("connection and pending-material retirement committed at different revisions")
			}
			got, replay, err := final.Record.ReplayConnection(input.Identity, intent)
			if err != nil || !replay || got != receipt {
				t.Fatalf("terminal exact replay = %+v / %t / %v", got, replay, err)
			}
			if _, err := fixture.repository.CancelRegistration(ctx, input.Identity, staged.Revision, at); !isKind(
				err,
				errs.KindStateConflict,
			) {
				t.Fatalf("stale cancellation survived connection publication: %v", err)
			}
		})
	}
}

func TestGitHubRegistrationSweepsUnknownExchangeAndRemovedOwner(t *testing.T) {
	t.Parallel()
	fixture := newGitHubRegistrationFixture(t)
	ctx := t.Context()
	begun := fixture.create(t)
	identity := begun.Record.Identity
	state := begun.Record.Proof.State
	if got, err := fixture.repository.LookupRegistrationCallback(ctx, state); err != nil || got != identity {
		t.Fatalf("callback lookup = %+v / %v", got, err)
	}
	wrong := identity
	wrong.Scope.ID = ids.New(ids.KindEnvironment)
	if _, err := fixture.repository.GetRegistration(ctx, wrong); !isKind(err, errs.KindRequestNotFound) {
		t.Fatalf("foreign scope acquired registration row: %v", err)
	}
	exchanging := fixture.claim(t, begun)
	if got, err := fixture.repository.LookupRegistrationCallback(ctx, state); err != nil || got != identity {
		t.Fatalf("claim did not retain exact callback continuation: %+v / %v", got, err)
	}
	if _, err := fixture.repository.ClaimRegistrationExchange(ctx, exchanging.Revision, githubconnection.RegistrationCallback{
		Identity: identity, ManifestDigest: begun.Record.ManifestDigest, Proof: *begun.Record.Proof,
		AttemptID: ids.New(ids.KindOperation), At: exchanging.Record.UpdatedAt,
	}); !isKind(
		err,
		errs.KindStateConflict,
	) {
		t.Fatalf("continued callback received a second exchange lease: %v", err)
	}
	at := exchanging.Record.Exchange.Until
	due, err := fixture.repository.DueRegistrations(ctx, at, 1)
	if err != nil || len(due) != 1 || due[0].Identity != identity || due[0].Revision != exchanging.Revision {
		t.Fatalf("exchange did not surface in bounded sweep: %+v / %v", due, err)
	}
	unknown, err := fixture.repository.ExpireRegistration(ctx, identity, due[0].Revision, at)
	if err != nil || unknown.Record.Phase != githubconnection.RegistrationExchangeUnknown {
		t.Fatalf("abandoned exchange outcome = %s / %v", unknown.Record.Phase, err)
	}
	if got, err := fixture.repository.LookupRegistrationCallback(ctx, state); err != nil || got != identity ||
		!unknown.Record.MatchesBrowserReturn(*begun.Record.Proof, at) {
		t.Fatalf("unknown exchange did not preserve browser recovery: %+v / %v", got, err)
	}
	due, err = fixture.repository.DueRegistrations(ctx, unknown.Record.ExpiresAt, 1)
	if err != nil || len(due) != 1 || due[0].Identity != identity || due[0].Revision != unknown.Revision {
		t.Fatalf("unknown continuation did not surface at registration expiry: %+v / %v", due, err)
	}
	cleared, err := fixture.repository.ExpireRegistration(ctx, identity, due[0].Revision, unknown.Record.ExpiresAt)
	if err != nil || cleared.Record.Phase != githubconnection.RegistrationExchangeUnknown ||
		cleared.Record.Proof != nil {
		t.Fatalf("browser expiry lost the unknown result or kept its proof: %s / %v", cleared.Record.Phase, err)
	}
	if _, err := fixture.repository.LookupRegistrationCallback(ctx, state); !isKind(err, errs.KindRequestNotFound) {
		t.Fatalf("expired unknown exchange retained the callback index: %v", err)
	}
	newlyStaged := fixture.stage(t, fixture.claim(t, fixture.create(t)))
	if got, err := fixture.repository.LookupRegistrationCallback(ctx, newlyStaged.Record.Proof.State); err != nil ||
		got != newlyStaged.Record.Identity {
		t.Fatalf("staging did not retain exact callback continuation: %+v / %v", got, err)
	}
	tombstone := deletions.TombstoneKey(string(deletions.DeletionTargetEnvironment), identity.Scope.ID)
	if result, err := fixture.store.Transact(ctx, nil, []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: tombstone, Value: []byte("deleted"),
	}}); err != nil || !result.Succeeded {
		t.Fatalf("begin fixture hierarchy deletion: %+v/%v", result, err)
	}
	due, err = fixture.repository.DueRegistrations(ctx, newlyStaged.Record.ExpiresAt, 1)
	if err != nil || len(due) != 1 || due[0].Identity != newlyStaged.Record.Identity {
		t.Fatalf("removed owner staging expiry absent: %+v / %v", due, err)
	}
	expired, err := fixture.repository.ExpireRegistration(
		ctx,
		due[0].Identity,
		due[0].Revision,
		newlyStaged.Record.ExpiresAt,
	)
	if err != nil || expired.Record.Phase != githubconnection.RegistrationExpired || expired.Record.Credentials != nil {
		t.Fatalf("removed owner prevented pending material cleanup: %s / %v", expired.Record.Phase, err)
	}
	if due, err := fixture.repository.DueRegistrations(ctx, newlyStaged.Record.ExpiresAt, 1); err != nil ||
		len(due) != 0 {
		t.Fatalf("terminal state occupies the bounded sweep: %+v / %v", due, err)
	}
}

func TestGitHubRegistrationBrowserLaunchCanBeRedeemedOnce(t *testing.T) {
	t.Parallel()
	fixture := newGitHubRegistrationFixture(t)
	ctx := t.Context()
	identity := githubconnection.RegistrationIdentity{
		ID:    ids.New(githubconnection.RegistrationIDKind),
		Scope: fixture.scope,
	}
	launch := githubconnection.RegistrationLaunchProof{
		Digest: sha256.Sum256([]byte("browser launch")), Ciphertext: []byte("protected browser launch"),
	}
	created, err := fixture.repository.CreateRegistration(ctx, githubconnection.RegistrationBegin{
		Identity: identity, Name: "Example", Account: githubconnection.RegistrationAccount{Kind: githubconnection.GitHubUser},
		ManifestDigest: sha256.Sum256([]byte("manifest")), Launch: &launch,
		At: fixture.at, ExpiresAt: fixture.at.Add(time.Minute),
	}, nil)
	if err != nil || created.Record.Proof != nil {
		t.Fatalf("begin launch: %v", err)
	}
	proof := githubconnection.RegistrationProof{
		State:   sha256.Sum256([]byte("state")),
		Browser: sha256.Sum256([]byte("browser")),
	}
	wrong := sha256.Sum256([]byte("other browser launch"))
	at := fixture.at.Add(time.Second)
	if _, err := fixture.repository.RedeemRegistrationLaunch(ctx, identity, created.Revision, wrong, proof, at); !isKind(
		err,
		errs.KindStateConflict,
	) {
		t.Fatalf("different launch token redeemed: %v", err)
	}
	redeemed, err := fixture.repository.RedeemRegistrationLaunch(
		ctx,
		identity,
		created.Revision,
		launch.Digest,
		proof,
		at,
	)
	if err != nil || redeemed.Record.Launch != nil {
		t.Fatalf("redeem launch and retire its ciphertext: %v", err)
	}
	if _, err := fixture.repository.RedeemRegistrationLaunch(ctx, identity, redeemed.Revision, launch.Digest, proof, at); !isKind(
		err,
		errs.KindStateConflict,
	) {
		t.Fatalf("launch token could be replayed: %v", err)
	}
	if got, err := fixture.repository.LookupRegistrationCallback(ctx, proof.State); err != nil || got != identity {
		t.Fatalf("redeemed launch did not establish callback: %v", err)
	}
}

type githubRegistrationFixture struct {
	repository *githubconnection.Repository
	store      *memoryHierarchyStore
	cipher     *registrationSealFixture
	scope      githubconnection.Scope
	at         time.Time
}

func newGitHubRegistrationFixture(t *testing.T) githubRegistrationFixture {
	t.Helper()
	store := newMemoryHierarchyStore()
	hierarchy, err := newHierarchyRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	_, environment := createEnvironmentBlueprintOwners(t, hierarchy)
	cipher := &registrationSealFixture{test: t}
	repository, err := githubconnection.NewRepository(store, cipher)
	if err != nil {
		t.Fatal(err)
	}
	return githubRegistrationFixture{repository: repository, store: store, cipher: cipher,
		scope: githubconnection.Scope{Kind: ids.KindEnvironment, ID: environment.Record.ID},
		at:    environment.Record.CreatedAt,
	}
}

func (fixture githubRegistrationFixture) create(t *testing.T) keyvalue.Versioned[githubconnection.Registration] {
	t.Helper()
	id := ids.New(githubconnection.RegistrationIDKind)
	output, err := fixture.repository.CreateRegistration(t.Context(), githubconnection.RegistrationBegin{
		Identity: githubconnection.RegistrationIdentity{ID: id, Scope: fixture.scope},
		Name:     "Example App", Account: githubconnection.RegistrationAccount{Kind: githubconnection.GitHubUser},
		ManifestDigest: sha256.Sum256(
			[]byte("approved manifest"),
		), At: fixture.at, ExpiresAt: fixture.at.Add(10 * time.Minute),
		Proof: githubconnection.RegistrationProof{
			State: sha256.Sum256([]byte("state-" + id)), Browser: sha256.Sum256([]byte("browser-" + id)),
		},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	return output
}

func (fixture githubRegistrationFixture) claim(
	t *testing.T,
	previous keyvalue.Versioned[githubconnection.Registration],
) keyvalue.Versioned[githubconnection.Registration] {
	t.Helper()
	output, err := fixture.repository.ClaimRegistrationExchange(
		t.Context(),
		previous.Revision,
		githubconnection.RegistrationCallback{
			Identity: previous.Record.Identity, ManifestDigest: previous.Record.ManifestDigest,
			Proof: *previous.Record.Proof, AttemptID: ids.New(ids.KindOperation), At: fixture.at.Add(time.Second),
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	return output
}

func (fixture githubRegistrationFixture) stage(
	t *testing.T,
	previous keyvalue.Versioned[githubconnection.Registration],
) keyvalue.Versioned[githubconnection.Registration] {
	t.Helper()
	protected := githubconnection.ProtectedRegistrationCredentials{
		Binding: githubconnection.RegistrationCredentialBinding{
			Registration: previous.Record.Identity, AttemptID: previous.Record.Exchange.AttemptID,
			App: githubconnection.RegisteredApp{
				ID:   31,
				Slug: "example-app",
				Owner: githubconnection.RegistrationGitHubAccount{
					ID: 333, Kind: githubconnection.GitHubUser, Login: "registered-owner",
				},
			},
		},
		Ciphertext: []byte("synthetic protected payload"),
	}
	output, err := fixture.repository.StageRegistrationApp(t.Context(), previous.Record.Identity,
		previous.Revision, protected, fixture.at.Add(2*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	return output
}

type registrationSealFixture struct {
	test       *testing.T
	beforeSeal func()
}

func (cipher *registrationSealFixture) Seal(_ context.Context, value []byte) ([]byte, error) {
	if cipher.beforeSeal != nil {
		cipher.beforeSeal()
	}
	sum := sha256.Sum256(value)
	return sum[:], nil
}

func (cipher *registrationSealFixture) Open(context.Context, []byte) ([]byte, error) {
	cipher.test.Fatal("registration repository tried to decrypt a protected payload")
	return nil, nil
}
