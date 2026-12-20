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

func newBackingDatabaseReplacementCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "replace-with-database",
		Short: "Review and apply replacement of a PostgreSQL instance from one database recovery point",
	}
	cmd.AddCommand(newBackingDatabaseReplacementReviewCmd(), newBackingDatabaseReplacementApplyCmd())
	return cmd
}

func bindBackingDatabaseReplacementSource(cmd *cobra.Command, source *apiTypes.BackingDatabaseReplacementSource) {
	cmd.Flags().
		StringVar(&source.SourceEnvironmentID, "source-environment-id", "", "Environment ID that owns the recovery point")
	cmd.Flags().StringVar(&source.SourceID, "source-id", "", "Backup Source ID that produced the recovery point")
	cmd.Flags().StringVar(&source.RecoveryPointID, "point", "", "Recovery Point ID for the database to keep")
	_ = cmd.MarkFlagRequired("source-environment-id")
	_ = cmd.MarkFlagRequired("source-id")
	_ = cmd.MarkFlagRequired("point")
}

func validateBackingDatabaseReplacementSource(source apiTypes.BackingDatabaseReplacementSource) error {
	if ids.Validate(ids.KindEnvironment, source.SourceEnvironmentID) != nil {
		return errs.New(errs.KindValidationFailed, "--source-environment-id requires a valid Environment ID")
	}
	if ids.Validate(ids.KindBackupSource, source.SourceID) != nil {
		return errs.New(errs.KindValidationFailed, "--source-id requires a valid Backup Source ID")
	}
	return validateBackingRestorePoint(source.RecoveryPointID)
}

func newBackingDatabaseReplacementReviewCmd() *cobra.Command {
	var input apiTypes.BackingDatabaseReplacementReviewRequest
	cmd := &cobra.Command{
		Use:   "review <backing-service>",
		Short: "Review the database to restore and the databases and access to exclude",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if err := validateBackingDatabaseReplacementSource(input.BackingDatabaseReplacementSource); err != nil {
				return err
			}
			projectID, err := resolveBackingProjectTarget(cmd, args[0])
			if err != nil {
				return err
			}
			review, err := fromContext(cmd).Client.ReviewBackingDatabaseReplacement(cmd.Context(), projectID, input)
			if err != nil {
				return err
			}
			return renderBackingDatabaseReplacementReview(cmd, review)
		},
	}
	bindBackingDatabaseReplacementSource(cmd, &input.BackingDatabaseReplacementSource)
	return cmd
}

func newBackingDatabaseReplacementApplyCmd() *cobra.Command {
	var input apiTypes.BackingDatabaseReplacementApplyRequest
	var key string
	var taskAfter []string
	cmd := &cobra.Command{
		Use:   "apply <backing-service>",
		Short: "Confirm the exact replacement and its reviewed exclusions",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if err := validateBackingDatabaseReplacementSource(input.BackingDatabaseReplacementSource); err != nil {
				return err
			}
			approval := workexecution.Input{ID: input.ReviewID, SHA256: input.ApprovalSHA256}
			exclusions := workexecution.Input{ID: input.ExclusionsID, SHA256: input.ExclusionsSHA256}
			if approval.Validate() != nil || exclusions.Validate() != nil {
				return errs.New(
					errs.KindValidationFailed,
					"copy the plan and exclusions references from the database replacement review",
				)
			}
			if !input.ConfirmExclusions {
				return errs.New(
					errs.KindValidationFailed,
					"use --confirm-exclusions to accept the reviewed databases and consumer access to exclude",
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
			input.After = after
			accepted, err := fromContext(
				cmd,
			).Client.ApplyBackingDatabaseReplacement(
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
	bindBackingDatabaseReplacementSource(cmd, &input.BackingDatabaseReplacementSource)
	cmd.Flags().StringVar(&input.ReviewID, "review-id", "", "Plan ID from the database replacement review")
	cmd.Flags().
		StringVar(&input.ApprovalSHA256, "approval-sha256", "", "Exact approval digest from the database replacement review")
	cmd.Flags().
		StringVar(&input.ExclusionsID, "exclusions-id", "", "Exclusions ID from the database replacement review")
	cmd.Flags().
		StringVar(&input.ExclusionsSHA256, "exclusions-sha256", "", "Exact exclusions digest from the database replacement review")
	cmd.Flags().
		BoolVar(&input.ConfirmExclusions, "confirm-exclusions", false, "Accept the reviewed databases and consumer access excluded from the replacement")
	cmd.Flags().StringVar(&key, "idempotency-key", "", "reuse with identical inputs after an uncertain response")
	_ = cmd.MarkFlagRequired("review-id")
	_ = cmd.MarkFlagRequired("approval-sha256")
	_ = cmd.MarkFlagRequired("exclusions-id")
	_ = cmd.MarkFlagRequired("exclusions-sha256")
	_ = cmd.MarkFlagRequired("confirm-exclusions")
	addTaskAfterFlag(cmd, &taskAfter)
	return cmd
}

func renderBackingDatabaseReplacementReview(
	cmd *cobra.Command,
	review apiTypes.BackingDatabaseReplacementReview,
) error {
	rows := make([]string, 0, len(review.Databases))
	for _, database := range review.Databases {
		change := "Restore from point"
		if database.Change == "remove" {
			change = "Excluded from replacement"
		}
		description := database.Database + " — " + change
		if len(database.RetainedConsumerAttachIDs) != 0 {
			description += "\n  Retained Attach IDs  " + strings.Join(database.RetainedConsumerAttachIDs, ", ")
		}
		if len(database.ExcludedConsumerAttachIDs) != 0 {
			description += "\n  Excluded Attach IDs  " + strings.Join(database.ExcludedConsumerAttachIDs, ", ")
		}
		rows = append(rows, description)
	}
	consumers := make([]string, 0, len(review.AffectedConsumers))
	for _, consumer := range review.AffectedConsumers {
		consumers = append(consumers, fmt.Sprintf("%s (Service %s, Environment %s, Project %s, Tenant %s)",
			consumer.AttachID, consumer.ServiceID, consumer.EnvironmentID, consumer.ProjectID, consumer.TenantID))
	}
	fields, values := fieldsOfVia(map[string]any{
		"review_id": review.ReviewID, "approval_sha256": review.ApprovalSHA256, "exclusions_id": review.ExclusionsID, "exclusions_sha256": review.ExclusionsSHA256,
		"backing_project_id": review.BackingProjectID, "backing_service_id": review.BackingServiceID, "source_environment_id": review.SourceEnvironmentID,
		"source_id": review.SourceID, "recovery_point_id": review.RecoveryPointID, "selected_database": review.SelectedDatabase,
		"candidate_image": review.CandidateImage, "prior_volume_id": review.PriorVolumeID, "candidate_volume_id": review.CandidateVolumeID,
		"mode": review.Mode, "maintenance": review.Maintenance, "apply_available": review.ApplyAvailable,
		"databases": strings.Join(rows, "\n"), "affected_consumers": strings.Join(consumers, "\n"),
	})
	return fromContext(cmd).Out.RenderOne(fields, values, review)
}
