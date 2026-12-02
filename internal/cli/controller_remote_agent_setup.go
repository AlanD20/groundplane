package cli

import (
	"github.com/spf13/cobra"

	"github.com/AlanD20/groundplane/pkg/api"
)

func newControllerRemoteAgentSetupCmd() *cobra.Command {
	cmd := &cobra.Command{Use: "remote-agent-setup", Short: "Set up private Remote Agent registration"}
	cmd.AddCommand(&cobra.Command{
		Use: "show", Short: "Show Remote Agent setup status", Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			status, err := fromContext(cmd).Client.ShowRemoteAgentSetup(cmd.Context())
			return renderRemoteAgentSetup(cmd, status, err)
		},
	})

	var request api.RemoteAgentSetupRequest
	var key string
	enable := &cobra.Command{
		Use: "enable", Short: "Enable private Remote Agent registration", Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			status, err := fromContext(cmd).Client.EnableRemoteAgentSetup(cmd.Context(), request, key)
			return renderRemoteAgentSetup(cmd, status, err)
		},
	}
	enable.Flags().StringVar(&request.ListenAddress, "listen-address", "", "private IP address on the Controller host")
	enable.Flags().StringVar(&request.ServerName, "server-name", "", "advertised DNS name (defaults to the private IP)")
	enable.Flags().StringVar(&request.AgentRelease, "agent-release", "", "published Agent tag, such as agent/v0.0.2")
	enable.Flags().StringVar(&request.AgentImage, "agent-image", "", "digest-pinned Agent image")
	remoteHostKeyFlag(enable, &key)
	_ = enable.MarkFlagRequired("listen-address")
	enable.MarkFlagsMutuallyExclusive("agent-release", "agent-image")
	cmd.AddCommand(enable)
	return cmd
}

func renderRemoteAgentSetup(cmd *cobra.Command, status api.RemoteAgentSetupStatus, err error) error {
	if err != nil {
		return err
	}
	return fromContext(cmd).Out.RenderOne(
		[]string{"STATE", "LISTEN_ADDRESS", "SERVER_NAME", "AGENT_RELEASE", "AGENT_IMAGE", "DETAIL"},
		[]string{
			status.State,
			status.ListenAddress,
			status.ServerName,
			status.AgentRelease,
			status.AgentImage,
			status.Detail,
		},
		status,
	)
}
