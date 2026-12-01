package cli

import (
	"github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/spf13/cobra"
)

func newGitHubAppRegistrationCmd(scopeKind *string) *cobra.Command {
	command := &cobra.Command{
		Use: "registration", Short: "Create and connect a GitHub App through browser approval",
	}
	command.AddCommand(
		newGitHubAppRegistrationBeginCmd(scopeKind),
		newGitHubAppRegistrationShowCmd(scopeKind),
		newGitHubAppRegistrationInstallationsCmd(scopeKind),
		newGitHubAppRegistrationConnectCmd(scopeKind),
		newGitHubAppRegistrationCancelCmd(scopeKind),
	)
	return command
}

func newGitHubAppRegistrationBeginCmd(scopeKind *string) *cobra.Command {
	var organization, key string
	var previews bool
	command := &cobra.Command{
		Use: "begin <app-name>", Short: "Create a private browser approval link", Args: cobra.ExactArgs(1),
		Long: "Create a private browser approval link for a GitHub App in the selected Groundplane scope. " +
			"Open the one-use browser URL to approve the App on GitHub and install it on selected repositories. " +
			"Keep the registration ID to check its status and connect the installation.",
		RunE: func(cmd *cobra.Command, args []string) error {
			scope, err := resolveGitHubConnectionScope(cmd, *scopeKind)
			if err != nil {
				return err
			}
			account := "personal"
			if organization != "" {
				account = "organization"
			}
			launch, err := fromContext(
				cmd,
			).Client.BeginGitHubAppRegistration(
				cmd.Context(),
				api.GitHubAppRegistrationBeginRequest{
					Scope: scope, Name: args[0], Account: account, Organization: organization, Previews: previews,
				},
				key,
			)
			if err != nil {
				return err
			}
			// Only begin prints the one-use browser link. Project the response
			// explicitly so no other launch fields can enter CLI output.
			item := struct {
				Registration api.GitHubAppRegistration `json:"registration" yaml:"registration"`
				BrowserURL   string                    `json:"browser_url,omitempty" yaml:"browser_url,omitempty"`
			}{Registration: launch.Registration, BrowserURL: launch.BrowserURL}
			fields := githubAppRegistrationFields(launch.Registration)
			if launch.BrowserURL != "" {
				fields["browser_url"] = launch.BrowserURL
			}
			return renderGitItem(cmd, item, fields)
		},
	}
	command.Flags().
		StringVar(&organization, "organization", "", "GitHub organization login (uses your personal account when omitted)")
	command.Flags().BoolVar(&previews, "previews", false, "Allow read access to pull requests for preview builds")
	gitMutationFlags(command, nil, &key)
	return command
}

func newGitHubAppRegistrationShowCmd(scopeKind *string) *cobra.Command {
	return &cobra.Command{
		Use: "show <registration-id>", Short: "Show GitHub App registration status", Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			scope, err := resolveGitHubConnectionScope(cmd, *scopeKind)
			if err != nil {
				return err
			}
			registration, err := fromContext(cmd).Client.ShowGitHubAppRegistration(cmd.Context(), scope, args[0])
			if err != nil {
				return err
			}
			return renderGitItem(cmd, registration, githubAppRegistrationFields(registration))
		},
	}
}

func newGitHubAppRegistrationInstallationsCmd(scopeKind *string) *cobra.Command {
	var limit int
	var cursor string
	command := &cobra.Command{
		Use: "installations <registration-id>", Short: "List checked GitHub App installations", Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			scope, err := resolveGitHubConnectionScope(cmd, *scopeKind)
			if err != nil {
				return err
			}
			result, err := fromContext(
				cmd,
			).Client.ListGitHubAppRegistrationInstallations(
				cmd.Context(),
				scope,
				args[0],
				limit,
				cursor,
			)
			if err != nil {
				return err
			}
			page := api.Page[api.GitHubAppInstallationChoice]{
				Items:      result.Installations,
				NextCursor: result.NextCursor,
			}
			return renderGitPage(cmd, page, func(item api.GitHubAppInstallationChoice) map[string]any {
				return map[string]any{
					"id": item.ID, "account": item.Account, "account_type": item.AccountType,
					"repository_selection": item.RepositorySelection, "eligibility": item.Eligibility,
				}
			}, "id", "account", "account_type", "repository_selection", "eligibility")
		},
	}
	gitPageFlags(command, &limit, &cursor)
	return command
}

func newGitHubAppRegistrationConnectCmd(scopeKind *string) *cobra.Command {
	var installationID int64
	var key string
	command := &cobra.Command{
		Use: "connect <registration-id>", Short: "Connect the verified GitHub installation", Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if installationID <= 0 {
				return errs.New(
					errs.KindValidationFailed,
					"--installation-id must be a positive GitHub installation ID",
				)
			}
			scope, err := resolveGitHubConnectionScope(cmd, *scopeKind)
			if err != nil {
				return err
			}
			connection, err := fromContext(
				cmd,
			).Client.ConnectGitHubAppRegistration(
				cmd.Context(),
				scope,
				args[0],
				installationID,
				key,
			)
			if err != nil {
				return err
			}
			return renderGitItem(cmd, connection, githubConnectionFields(connection))
		},
	}
	command.Flags().Int64Var(&installationID, "installation-id", 0, "GitHub installation ID from the checked list")
	_ = command.MarkFlagRequired("installation-id")
	gitMutationFlags(command, nil, &key)
	return command
}

func newGitHubAppRegistrationCancelCmd(scopeKind *string) *cobra.Command {
	var key string
	command := &cobra.Command{
		Use: "cancel <registration-id>", Short: "Cancel a pending registration in Groundplane", Args: cobra.ExactArgs(1),
		Long: "Cancel a pending registration in Groundplane. Any App or installation already created on GitHub remains there.",
		RunE: func(cmd *cobra.Command, args []string) error {
			scope, err := resolveGitHubConnectionScope(cmd, *scopeKind)
			if err != nil {
				return err
			}
			id := args[0]
			if err := fromContext(cmd).Client.CancelGitHubAppRegistration(cmd.Context(), scope, id, key); err != nil {
				return err
			}
			return renderGitItem(
				cmd,
				map[string]string{"id": id, "phase": "cancelled"},
				map[string]any{"id": id, "phase": "cancelled"},
			)
		},
	}
	gitMutationFlags(command, nil, &key)
	return command
}

func githubAppRegistrationFields(registration api.GitHubAppRegistration) map[string]any {
	fields := map[string]any{
		"id": registration.ID, "scope": registration.Scope.Kind, "scope_id": registration.Scope.ID,
		"phase": registration.Phase, "expires_at": registration.ExpiresAt,
	}
	if registration.AppSlug != "" {
		fields["app_slug"] = registration.AppSlug
	}
	if registration.InstallURL != "" {
		fields["install_url"] = registration.InstallURL
	}
	if registration.ConnectionID != "" {
		fields["connection_id"] = registration.ConnectionID
	}
	return fields
}
