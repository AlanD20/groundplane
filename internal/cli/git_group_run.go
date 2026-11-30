package cli

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/spf13/cobra"
)

func newGitGroupRunCmd() *cobra.Command {
	command := &cobra.Command{Use: "git-run", Short: "Review and run ordered Git releases for a Release Group"}
	command.AddCommand(newGitGroupReviewCmd(), newGitGroupStartCmd(), newGitGroupShowCmd(), newGitGroupStopCmd())
	return command
}

func newGitGroupReviewCmd() *cobra.Command {
	var selected []string
	command := &cobra.Command{
		Use: "review <group>", Short: "Resolve and review the Git commit for every Service",
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			environment, group, err := resolveGitGroupTarget(cmd, args[0])
			if err != nil {
				return err
			}
			sources, err := resolveGitGroupSources(cmd, selected)
			if err != nil {
				return err
			}
			review, err := fromContext(cmd).Client.ReviewGitGroupRun(cmd.Context(), environment, group,
				api.GitGroupRunSelection{Sources: sources})
			if err != nil {
				return err
			}
			return renderGitItem(cmd, review, map[string]any{
				"group_id": review.GroupID, "review_id": review.ReviewID, "group_revision": review.GroupRevision,
				"desired_revision": review.DesiredRevision, "sources": review.Sources,
			})
		},
	}
	command.Flags().StringArrayVar(&selected, "source", nil, "ordered service or service=commit selection (repeatable)")
	return command
}

func newGitGroupStartCmd() *cobra.Command {
	var file, key string
	command := &cobra.Command{
		Use: "start <group>", Short: "Start a Git Group run from an exact JSON review",
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			environment, group, err := resolveGitGroupTarget(cmd, args[0])
			if err != nil {
				return err
			}
			request, err := readGitGroupReview(cmd, file, environment, group)
			if err != nil {
				return err
			}
			run, err := fromContext(cmd).Client.StartGitGroupRun(cmd.Context(), environment, group, request, key)
			if err != nil {
				return err
			}
			return renderGitItem(cmd, run, map[string]any{
				"id": run.ID, "group_id": run.GroupID, "environment_id": run.EnvironmentID,
			})
		},
	}
	command.Flags().StringVar(&file, "review", "", "JSON review file, or - for standard input")
	_ = command.MarkFlagRequired("review")
	gitMutationFlags(command, nil, &key)
	return command
}

func newGitGroupShowCmd() *cobra.Command {
	return &cobra.Command{
		Use: "show <group> <run-id>", Short: "Show a Group run and its native Task",
		Args: cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			environment, group, err := resolveGitGroupTarget(cmd, args[0])
			if err != nil {
				return err
			}
			run, err := fromContext(cmd).Client.ShowGitGroupRun(cmd.Context(), environment, group, args[1])
			if err != nil {
				return err
			}
			return renderGitItem(cmd, run, map[string]any{
				"id": run.ID, "phase": run.Phase, "enrolled": run.Enrolled, "settled": run.Settled,
				"members": run.Members, "native_task_id": run.NativeTaskID, "error_code": run.ErrorCode,
			})
		},
	}
}

func newGitGroupStopCmd() *cobra.Command {
	var key string
	command := &cobra.Command{
		Use: "stop <group> <run-id>", Short: "Stop Git preparation before native Task acceptance",
		Args: cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			environment, group, err := resolveGitGroupTarget(cmd, args[0])
			if err != nil {
				return err
			}
			result, err := fromContext(cmd).Client.StopGitGroupRun(cmd.Context(), environment, group, args[1], key)
			if err != nil {
				return err
			}
			fields := map[string]any{"id": result.ID, "native_task_id": result.NativeTaskID}
			if result.NativeTaskID != "" {
				fields["next_action"] = "Use groundplane task abort " + result.NativeTaskID + " to abort the accepted Task."
			}
			return renderGitItem(cmd, result, fields)
		},
	}
	gitMutationFlags(command, nil, &key)
	return command
}

func resolveGitGroupTarget(cmd *cobra.Command, group string) (string, string, error) {
	environment, err := resolveEnvironmentTarget(cmd, fromContext(cmd).Scope.Environment)
	if err != nil {
		return "", "", err
	}
	id, err := resolveReleaseGroupInEnvironment(cmd, environment, group)
	return environment, id, err
}

func resolveGitGroupSources(cmd *cobra.Command, selected []string) ([]api.GitGroupSourceSelection, error) {
	if len(selected) == 0 {
		return nil, nil
	}
	if len(selected) < 2 || len(selected) > 32 {
		return nil, errs.New(errs.KindValidationFailed, "Select between 2 and 32 ordered Group sources")
	}
	sources := make([]api.GitGroupSourceSelection, len(selected))
	for index, value := range selected {
		name, commit, _ := strings.Cut(value, "=")
		if name == "" {
			return nil, errs.New(errs.KindValidationFailed, "A Group source requires a Service name or ID")
		}
		id, err := resolveServiceTarget(cmd, name)
		if err != nil {
			return nil, err
		}
		sources[index] = api.GitGroupSourceSelection{ServiceID: id, Commit: commit}
	}
	return sources, nil
}

func readGitGroupReview(cmd *cobra.Command, file, environment, group string) (api.GitGroupRunStart, error) {
	var empty api.GitGroupRunStart
	raw, err := readValueFile(file, cmd.InOrStdin(), 64*1024, "Git Group JSON review")
	if err != nil {
		return empty, err
	}
	var review api.GitGroupRunReview
	if err := json.Unmarshal([]byte(raw), &review); err != nil {
		return empty, errs.Wrap(errs.KindValidationFailed, fmt.Errorf("invalid Git Group JSON review: %w", err))
	}
	if review.GroupID != group || review.EnvironmentID != environment || review.ReviewID == "" ||
		len(review.Sources) < 2 || len(review.Sources) > 32 {
		return empty, errs.New(errs.KindValidationFailed, "Review does not match the selected Environment and Group")
	}
	request := api.GitGroupRunStart{
		ReviewID: review.ReviewID,
		Sources:  make([]api.GitGroupReviewedSource, len(review.Sources)),
	}
	for index, source := range review.Sources {
		request.Sources[index] = source.GitGroupReviewedSource
	}
	return request, nil
}
