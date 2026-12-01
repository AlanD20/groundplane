package githubapp

import (
	"context"
	"maps"
	"net/http"
	"time"

	"github.com/AlanD20/groundplane/pkg/errs"
)

// AppInstallation is provider evidence for an installation visible to the App
// JWT. The registration owner chooses an installation and verifies repository access.
type AppInstallation struct {
	ID                  int64
	Account             AppAccount
	RepositorySelection string
	SuspendedAt         *time.Time
	permissions         map[string]string
}

// RegistrationEligibility checks the installation against the reviewed manifest
// and the owner returned when GitHub converted it. Callers must also verify
// that GitHub returns at least one selected repository before connecting.
func (installation AppInstallation) RegistrationEligibility(app AppIdentity, previews bool) string {
	switch {
	case installation.SuspendedAt != nil:
		return "suspended"
	case installation.Account.ID != app.Owner.ID || installation.Account.Type != app.Owner.Type:
		return "wrong_account"
	case installation.RepositorySelection != "selected":
		return "all_repositories"
	case !maps.Equal(installation.permissions, registrationPermissions(previews)):
		return "permissions_changed"
	default:
		return "eligible"
	}
}

type appInstallationRecord struct {
	ID                  int64             `json:"id"`
	AppID               int64             `json:"app_id"`
	AppSlug             string            `json:"app_slug"`
	Account             AppAccount        `json:"account"`
	TargetID            int64             `json:"target_id"`
	TargetType          string            `json:"target_type"`
	RepositorySelection string            `json:"repository_selection"`
	SuspendedAt         *time.Time        `json:"suspended_at"`
	Permissions         map[string]string `json:"permissions"`
}

// AppInstallations reads one bounded page as the App. A full page permits a
// subsequent page, which can be empty. No URL from GitHub is followed.
func (client *Client) AppInstallations(
	ctx context.Context,
	app AppIdentity,
	page, limit int,
) ([]AppInstallation, bool, error) {
	if !client.matchesApp(app) || page < 1 || page > 10000 || limit < 1 || limit > pageSize {
		return nil, false, errs.New(errs.KindValidationFailed, "GitHub App and installation page are required")
	}
	var records []appInstallationRecord
	path := "/app/installations?per_page=" + id(int64(limit)) + "&page=" + id(int64(page))
	if err := client.requestAppInstallations(ctx, path, &records); err != nil {
		return nil, false, err
	}
	if records == nil || len(records) > limit {
		return nil, false, errs.New(errs.KindStateConflict, "GitHub returned an invalid App installation page")
	}
	installations := make([]AppInstallation, 0, len(records))
	seen := make(map[int64]struct{}, len(records))
	for _, record := range records {
		installation, err := record.installation(app)
		if err != nil {
			return nil, false, err
		}
		if _, duplicate := seen[installation.ID]; duplicate {
			return nil, false, errs.New(errs.KindStateConflict, "GitHub returned duplicate App installation IDs")
		}
		seen[installation.ID] = struct{}{}
		installations = append(installations, installation)
	}
	return installations, len(records) == limit, nil
}

// AppInstallation refreshes one explicit selection with the App JWT before
// the caller checks the owning account and verifies the selected repositories.
func (client *Client) AppInstallation(
	ctx context.Context,
	app AppIdentity,
	installationID int64,
) (AppInstallation, error) {
	if !client.matchesApp(app) || installationID <= 0 {
		return AppInstallation{}, errs.New(errs.KindValidationFailed, "GitHub App and installation ID are required")
	}
	var record appInstallationRecord
	if err := client.requestAppInstallations(ctx, "/app/installations/"+id(installationID), &record); err != nil {
		return AppInstallation{}, err
	}
	if record.ID != installationID {
		return AppInstallation{}, errs.New(errs.KindStateConflict, "GitHub returned an unexpected App installation")
	}
	return record.installation(app)
}

func (client *Client) matchesApp(app AppIdentity) bool {
	return app.valid() && id(app.ID) == client.appID
}

func (client *Client) requestAppInstallations(ctx context.Context, path string, target any) error {
	credential, err := client.appJWT(time.Now())
	if err != nil {
		return err
	}
	return client.requestJSON(ctx, http.MethodGet, path, credential, nil, http.StatusOK, target)
}

func (record appInstallationRecord) installation(app AppIdentity) (AppInstallation, error) {
	account := AppAccount{ID: record.TargetID, Login: record.Account.Login, Type: record.TargetType}
	if record.ID <= 0 || record.AppID != app.ID || record.AppSlug != app.Slug ||
		!account.valid() || record.Account.ID != account.ID ||
		(record.RepositorySelection != "all" && record.RepositorySelection != "selected") ||
		(record.SuspendedAt != nil && record.SuspendedAt.IsZero()) {
		return AppInstallation{}, errs.New(errs.KindStateConflict, "GitHub returned invalid App installation metadata")
	}
	return AppInstallation{
		ID: record.ID, Account: account, RepositorySelection: record.RepositorySelection, SuspendedAt: record.SuspendedAt,
		permissions: record.Permissions,
	}, nil
}
