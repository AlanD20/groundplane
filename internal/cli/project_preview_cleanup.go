package cli

import (
	"github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/spf13/cobra"
)

func newPreviewReviewCleanupCmd() *cobra.Command {
	var selector api.ProjectPreviewSelector
	var ifMatch string
	cmd := &cobra.Command{
		Use:   "review-cleanup <project> <pull-request-number>",
		Short: "Review replacement of a failed preview cleanup", Args: cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			id, input, err := resolvePreviewSelection(cmd, args, selector)
			if err != nil {
				return err
			}
			review, err := fromContext(
				cmd,
			).Client.ReviewProjectPreviewCleanupRetry(
				cmd.Context(),
				id,
				input,
				ifMatch,
			)
			if err != nil {
				return err
			}
			return renderGitItem(cmd, review, map[string]any{
				"generation": review.Generation, "attempt": review.Attempt, "stage": review.Stage,
				"failed_task_id": review.FailedTaskID, "if_match": previewETag(review.Revision), "review_id": review.ReviewID,
			})
		},
	}
	addPreviewSelectorFlags(cmd, &selector)
	cmd.Flags().
		StringVar(&ifMatch, "if-match", "", "exact quoted cleanup revision from preview status")
	_ = cmd.MarkFlagRequired("if-match")
	return cmd
}

func newPreviewRetryCleanupCmd() *cobra.Command {
	var selector api.ProjectPreviewSelector
	var file, key string
	cmd := &cobra.Command{
		Use:   "retry-cleanup <project> <pull-request-number>",
		Short: "Retry the exact reviewed preview cleanup", Args: cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			var review api.ProjectPreviewCleanupReview
			if err := decodePreviewFile(cmd, file, &review); err != nil {
				return err
			}
			if review.Revision <= 0 || review.ReviewID == "" {
				return errs.New(
					errs.KindValidationFailed,
					"cleanup retry requires the complete Controller review JSON",
				)
			}
			id, input, err := resolvePreviewSelection(cmd, args, selector)
			if err != nil {
				return err
			}
			receipt, err := fromContext(cmd).Client.RetryProjectPreviewCleanup(
				cmd.Context(),
				id,
				input,
				previewETag(review.Revision),
				key,
				api.ProjectPreviewCleanupRetryRequest{
					ReviewID: review.ReviewID,
				},
			)
			if err != nil {
				return err
			}
			return renderGitItem(
				cmd,
				receipt,
				map[string]any{"generation": receipt.Generation, "attempt": receipt.Attempt},
			)
		},
	}
	addPreviewSelectorFlags(cmd, &selector)
	cmd.Flags().
		StringVar(&file, "review-file", "", "Controller cleanup review JSON saved with --output json")
	_ = cmd.MarkFlagRequired("review-file")
	gitMutationFlags(cmd, nil, &key)
	return cmd
}
