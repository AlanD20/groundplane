package cli

import (
	"github.com/AlanD20/groundplane/pkg/api"
	"github.com/spf13/cobra"
)

func newRemoteHostIssueRegistrationCmd() *cobra.Command {
	var generation uint64
	var key string
	command := &cobra.Command{
		Use: "issue-registration <host>", Short: "Issue an Agent install command and registration secret",
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			id, err := resolveRemoteHost(cmd, args[0])
			if err != nil {
				return err
			}
			issue, err := fromContext(cmd).Client.IssueRemoteHostRegistration(cmd.Context(), id, generation, key)
			if err != nil {
				return err
			}
			return renderRemoteHostRegistration(cmd, issue)
		},
	}
	command.Flags().Uint64Var(&generation, "generation", 0, "exact current Host generation")
	_ = command.MarkFlagRequired("generation")
	remoteHostKeyFlag(command, &key)
	return command
}

func newRemoteHostRevealRegistrationCmd() *cobra.Command {
	var registrationID string
	command := &cobra.Command{
		Use: "reveal-registration <host>", Short: "Show the install command and secret for a pending Agent registration",
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			id, err := resolveRemoteHost(cmd, args[0])
			if err != nil {
				return err
			}
			issue, err := fromContext(cmd).Client.RevealRemoteHostRegistration(cmd.Context(), id, registrationID)
			if err != nil {
				return err
			}
			return renderRemoteHostRegistration(cmd, issue)
		},
	}
	command.Flags().StringVar(&registrationID, "registration-id", "", "exact pending registration ID")
	_ = command.MarkFlagRequired("registration-id")
	return command
}

func renderRemoteHostRegistration(cmd *cobra.Command, issue api.RemoteHostRegistration) error {
	fields, values := fieldsOfVia(map[string]any{
		"registration_id": issue.RegistrationID, "install_command": issue.InstallCommand,
		"secret": issue.Secret, "expires_at": issue.ExpiresAt,
	})
	return fromContext(cmd).Out.RenderOne(fields, values, issue)
}

func newRemoteHostCancelRegistrationCmd() *cobra.Command {
	var registrationID, key string
	command := &cobra.Command{
		Use: "cancel-registration <host>", Short: "Cancel a pending Agent registration",
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			id, err := resolveRemoteHost(cmd, args[0])
			if err != nil {
				return err
			}
			return fromContext(cmd).Client.CancelRemoteHostRegistration(cmd.Context(), id, registrationID, key)
		},
	}
	command.Flags().StringVar(&registrationID, "registration-id", "", "exact registration ID to cancel")
	_ = command.MarkFlagRequired("registration-id")
	remoteHostKeyFlag(command, &key)
	return command
}
