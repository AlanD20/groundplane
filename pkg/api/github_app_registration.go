package api

import "time"

type GitHubAppRegistrationBeginRequest struct {
	Scope        GitHubConnectionScope `json:"scope"`
	Name         string                `json:"name" minLength:"1" maxLength:"34"`
	Account      string                `json:"account" enum:"personal,organization"`
	Organization string                `json:"organization,omitempty" maxLength:"39"`
	Previews     bool                  `json:"previews"`
}

type GitHubAppRegistrationLaunch struct {
	Registration GitHubAppRegistration `json:"registration"`
	BrowserURL   string                `json:"browser_url,omitempty"`
}

type GitHubAppRegistration struct {
	ID           string                `json:"id"`
	Scope        GitHubConnectionScope `json:"scope"`
	Phase        string                `json:"phase" enum:"awaiting_github,exchanging,awaiting_installation,exchange_unknown,connected,cancelled,expired"`
	ExpiresAt    time.Time             `json:"expires_at"`
	AppSlug      string                `json:"app_slug,omitempty"`
	InstallURL   string                `json:"install_url,omitempty"`
	ConnectionID string                `json:"connection_id,omitempty"`
}

type GitHubAppInstallationChoice struct {
	ID                  int64              `json:"id" minimum:"1"`
	Account             string             `json:"account"`
	AccountType         string             `json:"account_type" enum:"User,Organization"`
	RepositorySelection string             `json:"repository_selection" enum:"selected,all"`
	Eligibility         string             `json:"eligibility" enum:"eligible,wrong_account,suspended,all_repositories,permissions_changed,no_repositories"`
	Repositories        []GitHubRepository `json:"repositories,omitempty"`
	HasMoreRepositories bool               `json:"has_more_repositories,omitempty"`
}

type GitHubAppRegistrationInstallations struct {
	Installations []GitHubAppInstallationChoice `json:"installations"`
	NextCursor    string                        `json:"next_cursor,omitempty"`
}

type GitHubAppRegistrationConnectRequest struct {
	InstallationID int64 `json:"installation_id" minimum:"1"`
}
