package gitdeliveryoperator

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/githubconnection"
	"github.com/AlanD20/groundplane/internal/infra/githubapp"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// BrowserReturn handles GitHub's private top-level browser navigation. It
// redirects without GitHub's code, state or request metadata in the destination.
func (operator *RegistrationOperator) BrowserReturn(w http.ResponseWriter, request *http.Request) {
	setRegistrationReturnHeaders(w.Header())
	origin := operator.originByHost[request.Host]
	if origin == "" {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	if request.URL.RawQuery == "" {
		http.Error(
			w,
			"Groundplane could not resume this GitHub App setup. Return to GitHub connections and use Connect GitHub App if GitHub already created the App, or start a new setup.",
			http.StatusBadRequest,
		)
		return
	}
	input, err := readRegistrationBrowserReturn(request, origin)
	if err != nil {
		http.Redirect(w, request, githubapp.RegistrationCallbackPath, http.StatusSeeOther)
		return
	}
	identity, _ := operator.exchangeBrowserReturn(request.Context(), input)
	destination := githubapp.RegistrationCallbackPath
	if identity.ID != "" {
		if candidate, err := operator.registrationSettingsURL(request.Context(), identity); err == nil {
			destination = candidate
		}
	}
	http.Redirect(w, request, destination, http.StatusSeeOther)
}

func (operator *RegistrationOperator) registrationSettingsURL(
	ctx context.Context, identity githubconnection.RegistrationIdentity,
) (string, error) {
	return operator.registrationWorkspaceURL(ctx, identity, url.Values{"githubRegistration": {identity.ID}})
}

func (operator *RegistrationOperator) registrationBackURL(
	ctx context.Context, identity githubconnection.RegistrationIdentity,
) string {
	path, err := operator.registrationWorkspaceURL(ctx, identity, url.Values{})
	if err != nil {
		return "/"
	}
	return path
}

func (operator *RegistrationOperator) registrationWorkspaceURL(
	ctx context.Context, identity githubconnection.RegistrationIdentity, query url.Values,
) (string, error) {
	owner, _, err := operator.delivery.resolveOwner(ctx, identity.Scope)
	if err != nil {
		return "", err
	}
	hierarchy := operator.delivery.hierarchy
	tenant, err := hierarchy.GetTenant(ctx, owner.TenantID)
	if err != nil {
		return "", err
	}
	parts := []string{"", "t", url.PathEscape(tenant.Record.Slug)}
	if owner.ProjectID != "" {
		project, err := hierarchy.GetProject(ctx, owner.ProjectID)
		if err != nil {
			return "", err
		}
		parts = append(parts, url.PathEscape(project.Record.Slug))
	}
	if owner.EnvironmentID == "" {
		parts = append(parts, "settings")
	} else {
		environment, err := hierarchy.GetEnvironment(ctx, owner.EnvironmentID)
		if err != nil {
			return "", err
		}
		parts = append(parts, url.PathEscape(environment.Record.Name))
		query.Set("view", "integrations")
	}
	path := strings.Join(parts, "/")
	if len(query) != 0 {
		path += "?" + query.Encode()
	}
	return path, nil
}

func (operator *RegistrationOperator) exchangeBrowserReturn(
	ctx context.Context, input registrationBrowserReturn,
) (githubconnection.RegistrationIdentity, error) {
	connections := operator.delivery.connections
	identity, err := connections.LookupRegistrationCallback(ctx, input.stateHash)
	if err != nil {
		return githubconnection.RegistrationIdentity{}, err
	}
	current, err := connections.GetRegistration(ctx, identity)
	if err != nil {
		return githubconnection.RegistrationIdentity{}, err
	}
	defer wipeRegistration(current.Record)
	proof := githubconnection.RegistrationProof{State: input.stateHash, Browser: input.browserHash}
	now := time.Now().UTC()
	if !current.Record.MatchesBrowserReturn(proof, now) {
		return githubconnection.RegistrationIdentity{}, errs.New(
			errs.KindRequestForbidden, "GitHub App registration callback is invalid",
		)
	}
	if current.Record.Phase != githubconnection.RegistrationAwaitingGitHub {
		return identity, nil
	}
	attemptID := ids.New(ids.KindOperation)
	claimed, err := connections.ClaimRegistrationExchange(ctx, current.Revision, githubconnection.RegistrationCallback{
		Identity: identity, ManifestDigest: current.Record.ManifestDigest, AttemptID: attemptID, At: now, Proof: proof,
	})
	if err != nil {
		// A concurrent callback may have acquired the single-flight grant.
		// An authenticated replay can resume its status without using the code.
		latest, readErr := connections.GetRegistration(ctx, identity)
		if readErr == nil {
			defer wipeRegistration(latest.Record)
			if latest.Record.Phase != githubconnection.RegistrationAwaitingGitHub &&
				latest.Record.MatchesBrowserReturn(proof, time.Now().UTC()) {
				return identity, nil
			}
		}
		return githubconnection.RegistrationIdentity{}, err
	}
	// Complete or record the outcome even if the browser navigates away during
	// the one-use exchange. The persisted deadline also fences staging.
	exchangeCtx, cancel := context.WithDeadline(context.WithoutCancel(ctx), claimed.Record.Exchange.Until)
	defer cancel()
	app, credentials, err := githubapp.ConvertManifest(exchangeCtx, input.code)
	defer credentials.Clear()
	if err == nil {
		err = operator.stageBrowserApp(exchangeCtx, identity, claimed.Revision, attemptID, app, credentials)
	}
	if err == nil {
		return identity, nil
	}
	settleCtx, stop := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer stop()
	_, settleErr := connections.MarkRegistrationExchangeUnknown(
		settleCtx,
		identity,
		claimed.Revision,
		attemptID,
		time.Now().UTC(),
	)
	return identity, errors.Join(err, settleErr)
}

func (operator *RegistrationOperator) stageBrowserApp(
	ctx context.Context, identity githubconnection.RegistrationIdentity, revision int64, attemptID string,
	app githubapp.AppIdentity, credentials githubapp.ManifestCredentials,
) error {
	protected, err := sealRegistrationCredentials(ctx, operator.cipher, githubconnection.RegistrationCredentialBinding{
		Registration: identity, AttemptID: attemptID,
		App: githubconnection.RegisteredApp{ID: app.ID, Slug: app.Slug, Owner: registrationAccount(app.Owner)},
	}, credentials)
	if err != nil {
		return err
	}
	defer clear(protected.Ciphertext)
	staged, err := operator.delivery.connections.StageRegistrationApp(
		ctx,
		identity,
		revision,
		protected,
		time.Now().UTC(),
	)
	wipeRegistration(staged.Record)
	return err
}

func registrationAccount(account githubapp.AppAccount) githubconnection.RegistrationGitHubAccount {
	return githubconnection.RegistrationGitHubAccount{
		ID: account.ID, Login: account.Login, Kind: githubconnection.GitHubAccountKind(account.Type),
	}
}
