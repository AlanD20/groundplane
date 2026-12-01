package githubconnection

import (
	"crypto/sha256"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func TestRegistrationClaimExcludesOtherBrowserAndAbandonedAttempts(t *testing.T) {
	t.Parallel()
	record, callback := registrationFixture(t)
	wrong := callback
	wrong.Identity.Scope = Scope{Kind: ids.KindProject, ID: ids.New(ids.KindProject)}
	_, err := record.ClaimExchange(wrong)
	requireRegistrationError(t, err, errs.KindRequestForbidden)
	wrong = callback
	wrong.Proof.Browser = sha256.Sum256([]byte("another browser"))
	wrongBrowser := wrong.Proof
	_, err = record.ClaimExchange(wrong)
	requireRegistrationError(t, err, errs.KindRequestForbidden)
	wrong = callback
	wrong.ManifestDigest = sha256.Sum256([]byte("another manifest"))
	_, err = record.ClaimExchange(wrong)
	requireRegistrationError(t, err, errs.KindRequestForbidden)

	exchanging, err := record.ClaimExchange(callback)
	if err != nil || exchanging.Phase != RegistrationExchanging ||
		!exchanging.MatchesBrowserReturn(callback.Proof, callback.At) ||
		exchanging.MatchesBrowserReturn(wrongBrowser, callback.At) {
		t.Fatalf("claim did not retain exact browser continuation: phase %q, error %v", exchanging.Phase, err)
	}
	_, err = exchanging.ClaimExchange(callback)
	requireRegistrationError(t, err, errs.KindStateConflict)
	_, err = exchanging.Cancel(record.Identity, callback.At.Add(time.Second))
	requireRegistrationError(t, err, errs.KindStateConflict)
	_, err = exchanging.MarkExchangeUnknown(record.Identity, ids.New(ids.KindOperation), callback.At.Add(time.Second))
	requireRegistrationError(t, err, errs.KindStateConflict)

	protected := registrationCredentials(record, callback.AttemptID)
	_, err = exchanging.StageApp(record.Identity, protected, exchanging.Exchange.Until)
	requireRegistrationError(t, err, errs.KindStateConflict)
	recovered, err := exchanging.Expire(record.Identity, exchanging.Exchange.Until)
	if err != nil || recovered.Phase != RegistrationExchangeUnknown || recovered.Exchange != nil {
		t.Fatalf("dead exchange did not retain uncertain outcome: phase %q, error %v", recovered.Phase, err)
	}
	callback.At = exchanging.Exchange.Until.Add(time.Second)
	if !recovered.MatchesBrowserReturn(callback.Proof, callback.At) ||
		recovered.MatchesBrowserReturn(callback.Proof, recovered.ExpiresAt) {
		t.Fatal("unknown exchange did not enforce the original browser continuation deadline")
	}
	_, err = recovered.ClaimExchange(callback)
	requireRegistrationError(t, err, errs.KindStateConflict)
	_, err = recovered.StageApp(record.Identity, protected, callback.At)
	requireRegistrationError(t, err, errs.KindStateConflict)
}

func TestRegistrationConnectUsesExactLiveInstallationAndSealsReplay(t *testing.T) {
	t.Parallel()
	record, callback := registrationFixture(t)
	exchanging, err := record.ClaimExchange(callback)
	if err != nil {
		t.Fatal(err)
	}
	protected := registrationCredentials(record, callback.AttemptID)
	other := protected
	other.Binding.App.Owner.Login = "other-organization"
	at := callback.At.Add(time.Second)
	_, err = exchanging.StageApp(record.Identity, other, at)
	requireRegistrationError(t, err, errs.KindStateConflict)
	staged, err := exchanging.StageApp(record.Identity, protected, at)
	if err != nil || staged.Phase != RegistrationAwaitingInstallation || staged.Exchange != nil {
		t.Fatalf("could not stage exact exchange: phase %q, error %v", staged.Phase, err)
	}
	clear(protected.Ciphertext)
	if staged.Credentials.Ciphertext[0] != 1 {
		t.Fatal("clearing the caller's ciphertext destroyed the staged result")
	}
	receipt := RegistrationReceipt{
		Intent: RegistrationConnectIntent{
			InstallationID: 123, RequestDigest: sha256.Sum256([]byte("request fingerprint")),
		}, ConnectionID: ids.New(IDKind),
	}
	app := staged.Credentials.Binding.App
	installation := VerifiedRegistrationInstallation{
		AppID: app.ID, InstallationID: receipt.Intent.InstallationID, Account: app.Owner, VerifiedAt: at.Add(time.Second),
	}
	at = installation.VerifiedAt
	wrong := installation
	wrong.Account.ID++
	_, err = staged.Connect(record.Identity, wrong, receipt, at)
	requireRegistrationError(t, err, errs.KindStateConflict)
	wrong = installation
	wrong.Suspended = true
	_, err = staged.Connect(record.Identity, wrong, receipt, at)
	requireRegistrationError(t, err, errs.KindStateConflict)

	cancelled, err := staged.Cancel(record.Identity, at)
	if err != nil || cancelled.Credentials != nil || cancelled.Phase != RegistrationCancelled {
		t.Fatalf("cancel retained pending credentials: phase %q, error %v", cancelled.Phase, err)
	}
	_, err = cancelled.Connect(record.Identity, installation, receipt, at)
	requireRegistrationError(t, err, errs.KindStateConflict)
	expired, err := staged.Expire(record.Identity, record.ExpiresAt)
	if err != nil || expired.Credentials != nil || expired.Phase != RegistrationExpired {
		t.Fatalf("expiry retained pending credentials: phase %q, error %v", expired.Phase, err)
	}
	connected, err := staged.Connect(record.Identity, installation, receipt, at)
	if err != nil || connected.Phase != RegistrationConnected || connected.Credentials != nil {
		t.Fatalf("connection did not retire credentials: phase %q, error %v", connected.Phase, err)
	}
	replayed, found, err := connected.ReplayConnection(record.Identity, receipt.Intent)
	if err != nil || !found || replayed != receipt {
		t.Fatalf("connection did not replay its exact receipt: %#v, %t, %v", replayed, found, err)
	}
	request := receipt.Intent
	request.InstallationID++
	_, _, err = connected.ReplayConnection(record.Identity, request)
	requireRegistrationError(t, err, errs.KindStateConflict)
	_, err = connected.Cancel(record.Identity, at)
	requireRegistrationError(t, err, errs.KindStateConflict)
}

func registrationFixture(t *testing.T) (Registration, RegistrationCallback) {
	t.Helper()
	now := time.Date(2026, 11, 30, 7, 0, 0, 0, time.UTC)
	identity := RegistrationIdentity{
		ID: ids.New(RegistrationIDKind), Scope: Scope{Kind: ids.KindEnvironment, ID: ids.New(ids.KindEnvironment)},
	}
	callback := RegistrationCallback{
		Identity: identity, ManifestDigest: sha256.Sum256([]byte("reviewed manifest")),
		Proof: RegistrationProof{
			State:   sha256.Sum256([]byte("state")),
			Browser: sha256.Sum256([]byte("browser cookie")),
		},
		AttemptID: ids.New(ids.KindOperation), At: now.Add(time.Second),
	}
	record, err := BeginRegistration(RegistrationBegin{
		Identity: identity, Account: RegistrationAccount{Kind: GitHubOrganization, Organization: "example-org"},
		Name: "Example App", Proof: callback.Proof, ManifestDigest: callback.ManifestDigest,
		At: now, ExpiresAt: now.Add(15 * time.Minute),
	})
	if err != nil {
		t.Fatal(err)
	}
	return record, callback
}

func registrationCredentials(registration Registration, attemptID string) ProtectedRegistrationCredentials {
	return ProtectedRegistrationCredentials{
		Binding: RegistrationCredentialBinding{
			Registration: registration.Identity, AttemptID: attemptID,
			App: RegisteredApp{ID: 42, Slug: "example-app", Owner: RegistrationGitHubAccount{
				ID: 123, Kind: GitHubOrganization, Login: "Example-Org",
			}},
		},
		Ciphertext: []byte{1, 2, 3},
	}
}

func requireRegistrationError(t *testing.T, err error, want errs.Kind) {
	t.Helper()
	if kind, known := errs.KindOf(err); !known || kind != want {
		t.Fatalf("wanted error kind %v, got %v", want, err)
	}
}
