package cli

import (
	"github.com/AlanD20/groundplane/internal/cli/remoteinstall"
	"github.com/spf13/cobra"
)

func newRemoteHostRecoverCmd() *cobra.Command {
	var installer string
	command := &cobra.Command{
		Use: "recover", Short: "Recover this Host's enrolled Agent runtime",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			identity, err := remoteinstall.Recover(cmd.Context(), installer)
			if err != nil {
				return err
			}
			return fromContext(cmd).Out.RenderOne([]string{"HOST", "AGENT", "STATE"},
				[]string{identity.HostID, identity.AgentID, "Running"},
				struct {
					Host  string `json:"host_id"`
					Agent string `json:"agent_id"`
					State string `json:"state"`
				}{identity.HostID, identity.AgentID, "running"})
		},
	}
	command.Flags().
		StringVar(&installer, "installer", "./install_agent.py", "installer from a verified Agent release bundle")
	return withExecutionClass(command, executionLocal)
}
