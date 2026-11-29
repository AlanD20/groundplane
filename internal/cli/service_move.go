package cli

import (
	"github.com/AlanD20/groundplane/internal/common/ids"
	apiTypes "github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/spf13/cobra"
)

func newServiceMoveCmd() *cobra.Command {
	var destinationHost, edgeHost, sourceReleaseID string
	var afterTasks []string
	cmd := &cobra.Command{
		Use:   "move <name>",
		Short: "Move a stateless Service to another Host",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if ids.Validate(ids.KindDeployment, sourceReleaseID) != nil {
				return errs.New(
					errs.KindValidationFailed,
					"--source-release requires a stable Release ID",
				)
			}
			after, err := validatedTaskAfter(afterTasks)
			if err != nil {
				return err
			}
			destinationHostID, err := resolveRemoteHost(cmd, destinationHost)
			if err != nil {
				return err
			}
			edgeHostID, err := resolvePublicIngressHost(cmd, []string{edgeHost})
			if err != nil {
				return err
			}
			if destinationHostID == edgeHostID {
				return errs.New(
					errs.KindValidationFailed,
					"Destination and edge must be different Hosts",
				)
			}
			serviceID, err := resolveServiceTarget(cmd, args[0])
			if err != nil {
				return err
			}
			input := apiTypes.ServiceMoveRequest{
				DestinationHostID: destinationHostID, EdgeHostID: edgeHostID,
				SourceReleaseID: sourceReleaseID, After: after,
			}
			accepted, err := fromContext(cmd).Client.MoveService(cmd.Context(), serviceID, input)
			if err != nil {
				return err
			}
			return renderDispatchedTask(cmd, accepted)
		},
	}
	cmd.Flags().
		StringVar(&destinationHost, "destination-host", "", "replacement Host name (stable Host ID with --id)")
	cmd.Flags().
		StringVar(&edgeHost, "edge-host", "", "Host name serving current public ingress (stable Host ID with --id)")
	cmd.Flags().
		StringVar(&sourceReleaseID, "source-release", "", "stable ID of the currently serving Release")
	_ = cmd.MarkFlagRequired("destination-host")
	_ = cmd.MarkFlagRequired("edge-host")
	_ = cmd.MarkFlagRequired("source-release")
	addTaskAfterFlag(cmd, &afterTasks)
	return cmd
}
