package cli

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/operatorchatadmin"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/spf13/cobra"
)

func newOperatorChatCmd(deps Dependencies) *cobra.Command {
	root := &cobra.Command{Use: "operator-chat", Short: "Manage authenticated AI operator chat"}
	var input operatorchatadmin.InviteRequest
	var grantResources bool
	invite := &cobra.Command{
		Use: "invite <operator-name>", Short: "Issue a single-use AI Chat invitation on the Controller",
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if !grantResources {
				return errs.New(
					errs.KindMalformedRequest,
					"explicitly grant Groundplane resource access with --allow-resources",
				)
			}
			if deps.IssueOperatorChatInvite == nil {
				return errs.New(errs.KindRequestUnavailable, "local operator chat administration is unavailable")
			}
			input.Label = args[0]
			issued, err := deps.IssueOperatorChatInvite(cmd.Context(), input)
			if err != nil {
				return err
			}
			setupURL := issued.Origin + "/#ai-chat-invite=" + issued.Secret
			return fromContext(cmd).Out.RenderOne(
				[]string{"OPERATOR ID", "SETUP LINK", "EXPIRES"},
				[]string{issued.OperatorID, setupURL, issued.ExpiresAt.Format(time.RFC3339)},
				struct {
					ID        string    `json:"operator_id"`
					Secret    string    `json:"invitation"`
					Origin    string    `json:"console"`
					SetupURL  string    `json:"setup_url"`
					ExpiresAt time.Time `json:"expires_at"`
				}{issued.OperatorID, issued.Secret, issued.Origin, setupURL, issued.ExpiresAt},
			)
		},
	}
	invite.Flags().BoolVar(&grantResources, "allow-resources", false, "Grant access to Groundplane resources")
	invite.Flags().
		StringArrayVar(&input.TenantSlugs, "tenant", nil, "Limit resource access to this Tenant slug (repeatable)")
	invite.Flags().BoolVar(&input.AllowWrite, "allow-write", false, "Allow the operator to authorize writes in a chat")
	invite.Flags().BoolVar(&input.Controller, "controller", false, "Permit Controller diagnostics")
	invite.Flags().
		BoolVar(&input.AllHosts, "all-hosts", false, "Permit the Controller and currently enrolled Agent hosts")
	invite.Flags().StringSliceVar(&input.AgentIDs, "agent-host", nil, "Permit an enrolled Agent host ID (repeatable)")
	revoke := &cobra.Command{
		Use: "revoke-operator <operator-id>", Short: "Revoke an operator and their active chat access",
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if deps.RevokeOperatorChatOperator == nil {
				return errs.New(errs.KindRequestUnavailable, "local operator chat administration is unavailable")
			}
			return deps.RevokeOperatorChatOperator(cmd.Context(), args[0])
		},
	}
	root.AddCommand(
		withExecutionClass(invite, executionLocal),
		withExecutionClass(revoke, executionLocal),
		newOperatorChatConnectCmd(),
		newOperatorChatDesktopCmd(),
	)
	addOperatorChatSessionCommands(root)
	return root
}
