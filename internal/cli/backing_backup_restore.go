package cli

import (
	"fmt"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	apiTypes "github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/spf13/cobra"
)

func newBackingBackupRestoreCmd() *cobra.Command {
	cmd := &cobra.Command{Use: "restore", Short: "Review and apply a Backing Service restore"}
	cmd.AddCommand(newBackingBackupRestoreReviewCmd(), newBackingBackupRestoreApplyCmd(), newBackingBackupRollbackCmd(),
		newBackingDatabaseReplacementCmd())
	return cmd
}

func newBackingBackupRestoreReviewCmd() *cobra.Command {
	var point string
	var flags backingRuntimeChangeFlags
	cmd := &cobra.Command{
		Use:   "review <backing-service>",
		Short: "Review the selected Recovery Point, replacement, and affected consumers",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			input, err := backingRestoreInput(cmd, point, &flags)
			if err != nil {
				return err
			}
			projectID, err := resolveBackingProjectTarget(cmd, args[0])
			if err != nil {
				return err
			}
			review, err := fromContext(cmd).Client.ReviewBackingInstanceRestore(cmd.Context(), projectID, input)
			if err != nil {
				return err
			}
			return renderBackingRestoreReview(cmd, review)
		},
	}
	cmd.Flags().StringVar(&point, "point", "", "Recovery Point ID to review")
	flags.bindSettings(cmd)
	_ = cmd.MarkFlagRequired("point")
	return cmd
}

func newBackingBackupRestoreApplyCmd() *cobra.Command {
	var point, reviewID, approvalSHA256, key string
	var taskAfter []string
	var flags backingRuntimeChangeFlags
	cmd := &cobra.Command{
		Use:   "apply <backing-service>",
		Short: "Submit a Task for the exact whole-instance restore you reviewed",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			review, err := backingRestoreInput(cmd, point, &flags)
			if err != nil {
				return err
			}
			approval := workexecution.Input{ID: reviewID, SHA256: approvalSHA256}
			if err := approval.Validate(); err != nil {
				return errs.New(
					errs.KindValidationFailed,
					"copy --review-id and --approval-sha256 from the restore review",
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
			input := apiTypes.BackingInstanceRestoreApplyRequest{
				BackingInstanceRestoreReviewRequest: review,
				ReviewID:                            approval.ID,
				ApprovalSHA256:                      approval.SHA256,
				TaskRunAfterRequest:                 apiTypes.TaskRunAfterRequest{After: after},
			}
			accepted, err := fromContext(cmd).Client.ApplyBackingInstanceRestore(cmd.Context(), projectID, key, input)
			if err != nil {
				return err
			}
			return renderDispatchedTask(cmd, accepted)
		},
	}
	cmd.Flags().StringVar(&point, "point", "", "Recovery Point ID from the restore review")
	flags.bindSettings(cmd)
	cmd.Flags().StringVar(&reviewID, "review-id", "", "plan ID returned by the restore review")
	cmd.Flags().
		StringVar(&approvalSHA256, "approval-sha256", "", "exact approval digest returned by the restore review")
	cmd.Flags().StringVar(&key, "idempotency-key", "", "reuse with identical inputs after an uncertain response")
	_ = cmd.MarkFlagRequired("point")
	_ = cmd.MarkFlagRequired("review-id")
	_ = cmd.MarkFlagRequired("approval-sha256")
	addTaskAfterFlag(cmd, &taskAfter)
	return cmd
}

func validateBackingRestorePoint(point string) error {
	if ids.Validate(ids.KindRecoveryPoint, point) != nil {
		return errs.New(errs.KindValidationFailed, "--point requires a valid Recovery Point ID")
	}
	return nil
}

func backingRestoreInput(
	cmd *cobra.Command,
	point string,
	flags *backingRuntimeChangeFlags,
) (apiTypes.BackingInstanceRestoreReviewRequest, error) {
	input := apiTypes.BackingInstanceRestoreReviewRequest{RecoveryPointID: point}
	if err := validateBackingRestorePoint(point); err != nil {
		return input, err
	}
	settings, err := flags.settings(cmd)
	if err != nil {
		return input, err
	}
	if settings != (apiTypes.BackingPostgresRuntimeChangeSettings{}) {
		input.Settings = &settings
	}
	return input, nil
}

func renderBackingRestoreReview(cmd *cobra.Command, review apiTypes.BackingInstanceRestoreReview) error {
	consumers := make([]string, len(review.AffectedConsumers))
	for index, consumer := range review.AffectedConsumers {
		consumers[index] = fmt.Sprintf("%s (Service %s, Environment %s, Project %s, Tenant %s)",
			consumer.AttachID, consumer.ServiceID, consumer.EnvironmentID, consumer.ProjectID, consumer.TenantID)
	}
	details := map[string]any{
		"review_id": review.ReviewID, "approval_sha256": review.ApprovalSHA256,
		"backing_project_id": review.BackingProjectID, "backing_service_id": review.BackingServiceID,
		"recovery_point_id": review.RecoveryPointID, "recovery_format": review.RecoveryFormat,
		"source_server_version": review.SourceServerVersion, "candidate_image": review.CandidateImage,
		"candidate_volume_id": review.CandidateVolumeID, "prior_volume_id": review.PriorVolumeID,
		"primary_absent": review.PrimaryAbsent, "mode": review.Mode, "maintenance": review.Maintenance,
		"affected_consumers": strings.Join(consumers, "\n"),
	}
	if review.Config != nil {
		addBackingRuntimeChangeConfigFields(details, *review.Config)
	}
	fields, values := fieldsOfVia(details)
	return fromContext(cmd).Out.RenderOne(fields, values, review)
}
