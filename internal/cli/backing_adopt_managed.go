package cli

import (
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	apiTypes "github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/spf13/cobra"
)

func newBackingAdoptManagedCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "adopt-managed",
		Short: "Adopt a Managed endpoint for an existing Direct PostgreSQL Backing Service",
	}
	cmd.AddCommand(newBackingAdoptManagedReviewCmd(), newBackingAdoptManagedApplyCmd())
	return cmd
}

func newBackingAdoptManagedReviewCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "review <backing-service>",
		Short: "Review the stable endpoint and application reconnect window",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			projectID, err := resolveBackingProjectTarget(cmd, args[0])
			if err != nil {
				return err
			}
			app := fromContext(cmd)
			review, err := app.Client.ReviewBackingPostgresManagedAdoption(cmd.Context(), projectID)
			if err != nil {
				return err
			}
			fields, values := fieldsOfVia(map[string]any{
				"backing_project_id": review.BackingProjectID, "review_id": review.ReviewID, "approval_sha256": review.ApprovalSHA256,
				"expires_at": review.ExpiresAt, "stable_alias": review.StableAlias, "consumer_count": review.ConsumerCount,
				"upstream_subnet": review.UpstreamSubnet, "proxy_image": review.ProxyImage,
				"connections_reconnect_at_cutover": review.ConnectionsReconnectAtCutover, "apply_available": review.ApplyAvailable,
			})
			return app.Out.RenderOne(fields, values, review)
		},
	}
}

func newBackingAdoptManagedApplyCmd() *cobra.Command {
	var reviewID, approvalSHA256, key string
	var taskAfter []string
	cmd := &cobra.Command{
		Use:   "apply <backing-service>",
		Short: "Submit the exact reviewed adoption when Apply is available",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			approval := workexecution.Input{ID: reviewID, SHA256: approvalSHA256}
			if err := approval.Validate(); err != nil {
				return errs.New(
					errs.KindValidationFailed,
					"copy --review-id and --approval-sha256 from the Managed adoption review",
				)
			}
			after, err := validatedTaskAfter(taskAfter)
			if err != nil {
				return err
			}
			projectID, err := resolveBackingProjectTarget(cmd, args[0])
			if err != nil {
				return err
			}
			input := apiTypes.BackingPostgresManagedAdoptionApplyRequest{
				ReviewID: approval.ID, ApprovalSHA256: approval.SHA256,
				TaskRunAfterRequest: apiTypes.TaskRunAfterRequest{After: after},
			}
			accepted, err := fromContext(
				cmd,
			).Client.ApplyBackingPostgresManagedAdoption(
				cmd.Context(),
				projectID,
				key,
				input,
			)
			if err != nil {
				return err
			}
			return renderDispatchedTask(cmd, accepted)
		},
	}
	cmd.Flags().StringVar(&reviewID, "review-id", "", "plan ID returned by the Managed adoption review")
	cmd.Flags().
		StringVar(&approvalSHA256, "approval-sha256", "", "approval hash returned by the Managed adoption review")
	cmd.Flags().StringVar(&key, "idempotency-key", "", "reuse with identical inputs after an uncertain response")
	_ = cmd.MarkFlagRequired("review-id")
	_ = cmd.MarkFlagRequired("approval-sha256")
	addTaskAfterFlag(cmd, &taskAfter)
	return cmd
}
