package cli

import (
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/remotefetch"
	apiTypes "github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/spf13/cobra"
)

func newServiceDeployCmd() *cobra.Command {
	var deployTag, deployImage, deployHostID, deploySourceReleaseID, deployStrategy, deployOnFailure string
	var deployAfter []string
	deploy := &cobra.Command{
		Use:   "deploy <name>",
		Short: "Deploy a Service, optionally promoting an image from a successful Release",
		Long:  "Deploy a Service. Promotion uses the destination Service's declared strategy and failure policy.",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if cmd.Flags().Changed("source-release") &&
				ids.Validate(ids.KindDeployment, deploySourceReleaseID) != nil {
				return errs.New(
					errs.KindValidationFailed,
					"--source-release requires a stable Release ID",
				)
			}
			if cmd.Flags().Changed("host-id") {
				if ids.Validate(ids.KindHost, deployHostID) != nil {
					return errs.New(
						errs.KindValidationFailed,
						"--host-id requires a stable Host ID",
					)
				}
				if _, err := remotefetch.Reference(deployImage); err != nil {
					return errs.New(
						errs.KindValidationFailed,
						"--host-id requires --image with an approved registry digest",
					)
				}
			}
			after, err := validatedTaskAfter(deployAfter)
			if err != nil {
				return err
			}
			serviceID, err := resolveServiceTarget(cmd, args[0])
			if err != nil {
				return err
			}
			accepted, err := fromContext(
				cmd,
			).Client.DeployService(
				cmd.Context(),
				serviceID,
				apiTypes.DeployRequest{
					After: after, Tag: deployTag, Image: deployImage, HostID: deployHostID, SourceReleaseID: deploySourceReleaseID,
					Strategy: deployStrategy, OnFailure: apiTypes.OnFailure(deployOnFailure),
				},
			)
			if err != nil {
				return err
			}
			return renderDispatchedTask(cmd, accepted)
		},
	}
	deploy.Flags().
		StringVar(&deployTag, "tag", "", "image tag to resolve and pin for this deployment (defaults to the current tag)")
	deploy.Flags().
		StringVar(&deployImage, "image", "", "host-local image reference for this Release only (does not edit Service configuration)")
	deploy.Flags().
		StringVar(&deployHostID, "host-id", "", "stable ID of the destination Host for this Deploy (requires a digest-pinned --image)")
	deploy.Flags().
		StringVar(&deploySourceReleaseID, "source-release", "", "promote the retained image of a successful sibling Environment Release by ID")
	deploy.MarkFlagsMutuallyExclusive("tag", "image", "source-release")
	deploy.MarkFlagsMutuallyExclusive("host-id", "tag", "source-release")
	deploy.Flags().
		StringVar(&deployStrategy, "strategy", "", "blue-green | recreate | rolling")
	deploy.Flags().
		StringVar(&deployOnFailure, "on-failure", "", "switch_back | leave_active (defaults to the Service declaration)")
	deploy.MarkFlagsMutuallyExclusive("source-release", "strategy")
	deploy.MarkFlagsMutuallyExclusive("source-release", "on-failure")
	addTaskAfterFlag(deploy, &deployAfter)
	return deploy
}
