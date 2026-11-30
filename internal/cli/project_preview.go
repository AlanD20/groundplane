package cli

import (
	"bytes"
	"encoding/json"
	"io"
	"strconv"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/gitpreviewpolicy"
	"github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/spf13/cobra"
)

func newProjectPreviewCmd() *cobra.Command {
	cmd := &cobra.Command{Use: "preview", Short: "Manage pull-request previews for a Project"}
	cmd.AddCommand(
		newPreviewPolicyCmd(),
		newPreviewReviewCmd(),
		newPreviewApplyCmd(),
		newPreviewDisableCmd(),
		newPreviewStatusCmd(),
		newPreviewReviewCleanupCmd(),
		newPreviewRetryCleanupCmd(),
	)
	return cmd
}

func newPreviewPolicyCmd() *cobra.Command {
	return &cobra.Command{
		Use: "policy <project>", Short: "Show the saved preview policy and revision", Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			id, err := resolveProjectTarget(cmd, args[0])
			if err != nil {
				return err
			}
			policy, err := fromContext(cmd).Client.ProjectPreviewPolicy(cmd.Context(), id)
			if err != nil {
				return err
			}
			return renderPreviewPolicy(cmd, policy)
		},
	}
}

func newPreviewReviewCmd() *cobra.Command {
	var file, ifMatch string
	cmd := &cobra.Command{
		Use: "review <project>", Short: "Review a proposed preview policy without saving it", Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			var draft api.ProjectPreviewPolicyDraft
			if err := decodePreviewFile(cmd, file, &draft); err != nil {
				return err
			}
			draft.RuntimeSecretNames = strings.TrimSpace(draft.RuntimeSecretNames)
			if draft.RuntimeSecretNames != "" {
				normalized, err := gitpreviewpolicy.NormalizeRuntimeSecretNames(
					strings.Split(draft.RuntimeSecretNames, "\n"),
				)
				if err != nil {
					return err
				}
				draft.RuntimeSecretNames = normalized
			}
			id, err := resolveProjectTarget(cmd, args[0])
			if err != nil {
				return err
			}
			review, err := fromContext(
				cmd,
			).Client.ReviewProjectPreviewPolicy(
				cmd.Context(),
				id,
				ifMatch,
				draft,
			)
			if err != nil {
				return err
			}
			fields := previewPolicyFields(review.Policy)
			fields["if_match"] = previewETag(review.Revision)
			fields["review_id"] = review.ReviewID
			return renderGitItem(cmd, review, fields)
		},
	}
	cmd.Flags().StringVar(&file, "file", "", "preview policy JSON file or - for stdin")
	cmd.Flags().
		StringVar(&ifMatch, "if-match", "", "expected quoted policy ETag (defaults to the current revision)")
	_ = cmd.MarkFlagRequired("file")
	return cmd
}

func newPreviewApplyCmd() *cobra.Command {
	var file, key string
	cmd := &cobra.Command{
		Use: "apply <project>", Short: "Apply the exact saved preview review", Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			var review api.ProjectPreviewPolicyReview
			if err := decodePreviewFile(cmd, file, &review); err != nil {
				return err
			}
			if review.Revision < 0 || review.ReviewID == "" {
				return errs.New(
					errs.KindValidationFailed,
					"preview apply requires the complete Controller review JSON",
				)
			}
			if err := gitpreviewpolicy.ValidateRuntimeSecretNames(review.Policy.RuntimeSecretNames); err != nil {
				return err
			}
			id, err := resolveProjectTarget(cmd, args[0])
			if err != nil {
				return err
			}
			input := api.ProjectPreviewPolicyApply{
				Policy:   review.Policy.Draft(),
				ReviewID: review.ReviewID,
			}
			policy, err := fromContext(cmd).Client.ApplyProjectPreviewPolicy(
				cmd.Context(), id, previewETag(review.Revision), key, input,
			)
			if err != nil {
				return err
			}
			return renderPreviewPolicy(cmd, policy)
		},
	}
	cmd.Flags().
		StringVar(&file, "review-file", "", "Controller review JSON saved with --output json, or - for stdin")
	_ = cmd.MarkFlagRequired("review-file")
	gitMutationFlags(cmd, nil, &key)
	return cmd
}

func newPreviewDisableCmd() *cobra.Command {
	var ifMatch, key string
	cmd := &cobra.Command{
		Use: "disable <project>", Short: "Disable new preview activity for a Project", Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			id, err := resolveProjectTarget(cmd, args[0])
			if err != nil {
				return err
			}
			policy, err := fromContext(
				cmd,
			).Client.DisableProjectPreviewPolicy(
				cmd.Context(),
				id,
				ifMatch,
				key,
			)
			if err != nil {
				return err
			}
			return renderPreviewPolicy(cmd, policy)
		},
	}
	cmd.Flags().StringVar(&ifMatch, "if-match", "", "exact quoted ETag from the saved policy")
	_ = cmd.MarkFlagRequired("if-match")
	gitMutationFlags(cmd, nil, &key)
	return cmd
}

func newPreviewStatusCmd() *cobra.Command {
	var selector api.ProjectPreviewSelector
	cmd := &cobra.Command{
		Use: "status <project> <pull-request-number>", Short: "Show the exact preview status and related Tasks", Args: cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			id, input, err := resolvePreviewSelection(cmd, args, selector)
			if err != nil {
				return err
			}
			status, err := fromContext(cmd).Client.ProjectPreviewStatus(cmd.Context(), id, input)
			if err != nil {
				return err
			}
			fields := map[string]any{
				"repository_id": status.RepositoryID, "pull_request_number": status.PullRequestNumber,
				"generation": status.Generation, "phase": status.Phase, "stage": status.Stage,
				"stage_status": status.StageStatus, "head_sha": status.HeadSHA,
				"environment_id": status.EnvironmentID, "zone_id": status.ZoneID, "service_id": status.ServiceID,
				"route_id": status.RouteID, "url": status.URL, "tasks": status.Tasks,
			}
			if status.CleanupRetry != nil {
				fields["cleanup_retry_if_match"] = previewETag(status.CleanupRetry.Revision)
			}
			return renderGitItem(cmd, status, fields)
		},
	}
	addPreviewSelectorFlags(cmd, &selector)
	return cmd
}

func resolvePreviewSelection(
	cmd *cobra.Command,
	args []string,
	selector api.ProjectPreviewSelector,
) (string, api.ProjectPreviewSelector, error) {
	number, err := strconv.ParseInt(args[1], 10, 64)
	if err != nil || number < 1 {
		return "", selector, errs.New(
			errs.KindValidationFailed,
			"pull-request number must be a positive integer",
		)
	}
	selector.PullRequestNumber = number
	id, err := resolveProjectTarget(cmd, args[0])
	return id, selector, err
}

func addPreviewSelectorFlags(cmd *cobra.Command, selector *api.ProjectPreviewSelector) {
	cmd.Flags().
		StringVar(&selector.ConnectionScopeKind, "connection-scope", "", "scope of the original connection: tenant or project")
	cmd.Flags().
		StringVar(&selector.ConnectionID, "connection-id", "", "stable ID of the original GitHub connection")
	cmd.Flags().
		Int64Var(&selector.InstallationID, "installation-id", 0, "original GitHub App installation ID")
	cmd.Flags().Int64Var(&selector.RepositoryID, "repository-id", 0, "GitHub repository ID")
	for _, flag := range []string{"connection-scope", "connection-id", "installation-id", "repository-id"} {
		_ = cmd.MarkFlagRequired(flag)
	}
}

func decodePreviewFile[T api.ProjectPreviewPolicyDraft | api.ProjectPreviewPolicyReview | api.ProjectPreviewCleanupReview](
	cmd *cobra.Command,
	file string,
	output *T,
) error {
	input, err := readValueFile(file, cmd.InOrStdin(), 16<<10, "Project preview policy")
	if err != nil {
		return err
	}
	decoder := json.NewDecoder(bytes.NewReader([]byte(input)))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(output); err != nil {
		return errs.New(
			errs.KindValidationFailed,
			"preview policy or review must be valid JSON with known fields",
		)
	}
	if err := decoder.Decode(&struct{}{}); err != io.EOF {
		return errs.New(errs.KindValidationFailed, "preview policy or review has trailing JSON")
	}
	return nil
}

func previewETag(revision int64) string { return strconv.Quote(strconv.FormatInt(revision, 10)) }

func renderPreviewPolicy(cmd *cobra.Command, state api.ProjectPreviewPolicyState) error {
	fields := make(map[string]any)
	if state.Policy != nil {
		fields = previewPolicyFields(*state.Policy)
	}
	fields["enabled"] = state.Policy != nil
	fields["if_match"] = previewETag(state.Revision)
	return renderGitItem(cmd, state, fields)
}

func previewPolicyFields(policy api.ProjectPreviewPolicy) map[string]any {
	fields := map[string]any{
		"connection_scope": policy.ConnectionScopeKind, "connection_id": policy.ConnectionID,
		"connection_generation": policy.ConnectionGeneration, "installation_id": policy.InstallationID,
		"repository_id": policy.RepositoryID, "base_ref": policy.BaseRef, "preset_id": policy.PresetID,
		"hostname_suffix": policy.HostnameSuffix, "cidr_pool": policy.CIDRPool, "quota": policy.Quota,
		"workflow_id": policy.WorkflowID, "workflow_ref": policy.WorkflowRef, "workflow_commit": policy.WorkflowCommit,
		"dockerfile": policy.Dockerfile, "build_context": policy.BuildContext, "runner_label": policy.RunnerLabel,
		"runner_group": policy.RunnerGroup, "runner_group_id": policy.RunnerGroupID,
	}
	if policy.RuntimeSecretNames != "" {
		fields["runtime_secret_names"] = strings.ReplaceAll(policy.RuntimeSecretNames, "\n", ", ")
	}
	return fields
}
