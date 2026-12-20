package cli

import (
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	apiTypes "github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/spf13/cobra"
)

func newBackingBackupRollbackCmd() *cobra.Command {
	cmd := &cobra.Command{Use: "rollback", Short: "Review or apply rollback of a PostgreSQL restore or runtime change"}
	cmd.AddCommand(newBackingBackupRollbackReviewCmd(), newBackingBackupRollbackApplyCmd())
	return cmd
}

type backingBackupRollbackFlags struct {
	restoreTaskID          string
	discardCandidateWrites bool
}

func (flags *backingBackupRollbackFlags) bind(cmd *cobra.Command) {
	cmd.Flags().
		StringVar(&flags.restoreTaskID, "restore-task", "", "Task ID of the published PostgreSQL restore or runtime change")
	cmd.Flags().BoolVar(&flags.discardCandidateWrites, "discard-candidate-writes", false,
		"true to approve loss of writes made on the replacement instance, false to withhold consent")
	cmd.Flags().Lookup("discard-candidate-writes").NoOptDefVal = ""
	_ = cmd.MarkFlagRequired("restore-task")
	_ = cmd.MarkFlagRequired("discard-candidate-writes")
}

func (flags backingBackupRollbackFlags) validate() error {
	if ids.Validate(ids.KindTask, flags.restoreTaskID) != nil {
		return errs.New(
			errs.KindValidationFailed,
			"--restore-task requires a valid PostgreSQL restore or runtime change Task ID",
		)
	}
	return nil
}

func newBackingBackupRollbackReviewCmd() *cobra.Command {
	var flags backingBackupRollbackFlags
	cmd := &cobra.Command{
		Use:   "review <backing-service>",
		Short: "Review the original data volume and possible writes on the replacement",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if err := flags.validate(); err != nil {
				return err
			}
			projectID, err := resolveBackingProjectTarget(cmd, args[0])
			if err != nil {
				return err
			}
			app := fromContext(cmd)
			review, err := app.Client.ReviewBackingPostgresRollback(cmd.Context(), projectID, flags.restoreTaskID,
				apiTypes.BackingPostgresRollbackReviewRequest{DiscardCandidateWrites: flags.discardCandidateWrites})
			if err != nil {
				return err
			}
			fields, values := fieldsOfVia(map[string]any{
				"backing_project_id": review.BackingProjectID, "restore_task_id": review.RestoreTaskID,
				"review_id": review.ReviewID, "approval_sha256": review.ApprovalSHA256,
				"apply_available":            review.ApplyAvailable,
				"candidate_may_have_written": review.CandidateMayHaveWritten, "discard_candidate_writes": review.DiscardCandidateWrites,
				"original_volume_id": review.OriginalVolumeID, "candidate_volume_id": review.CandidateVolumeID,
				"original_blueprint_id": review.OriginalBlueprintID,
			})
			return app.Out.RenderOne(fields, values, review)
		},
	}
	flags.bind(cmd)
	return cmd
}

func newBackingBackupRollbackApplyCmd() *cobra.Command {
	var flags backingBackupRollbackFlags
	var reviewID, approvalSHA256, key string
	var taskAfter []string
	cmd := &cobra.Command{
		Use:   "apply <backing-service>",
		Short: "Submit a Task for the exact rollback and write-discard choice you reviewed",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if err := flags.validate(); err != nil {
				return err
			}
			approval := workexecution.Input{ID: reviewID, SHA256: approvalSHA256}
			if err := approval.Validate(); err != nil {
				return errs.New(
					errs.KindValidationFailed,
					"copy --review-id and --approval-sha256 from the rollback review",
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
			input := apiTypes.BackingPostgresRollbackApplyRequest{
				ReviewID: approval.ID, ApprovalSHA256: approval.SHA256,
				DiscardCandidateWrites: flags.discardCandidateWrites,
				TaskRunAfterRequest:    apiTypes.TaskRunAfterRequest{After: after},
			}
			accepted, err := fromContext(
				cmd,
			).Client.ApplyBackingPostgresRollback(
				cmd.Context(),
				projectID,
				flags.restoreTaskID,
				key,
				input,
			)
			if err != nil {
				return err
			}
			return renderDispatchedTask(cmd, accepted)
		},
	}
	flags.bind(cmd)
	cmd.Flags().StringVar(&reviewID, "review-id", "", "plan ID returned by the rollback review")
	cmd.Flags().
		StringVar(&approvalSHA256, "approval-sha256", "", "exact approval digest returned by the rollback review")
	cmd.Flags().StringVar(&key, "idempotency-key", "", "reuse with identical inputs after an uncertain response")
	_ = cmd.MarkFlagRequired("review-id")
	_ = cmd.MarkFlagRequired("approval-sha256")
	addTaskAfterFlag(cmd, &taskAfter)
	return cmd
}
