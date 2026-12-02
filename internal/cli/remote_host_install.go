package cli

import (
	"github.com/AlanD20/groundplane/internal/cli/remoteinstall"
	"github.com/spf13/cobra"
)

func newRemoteHostInstallCmd() *cobra.Command {
	var options remoteinstall.Options
	var secretFromStdin bool
	command := &cobra.Command{
		Use: "install", Short: "Register and install an Agent on this Host",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			installOptions := options
			if secretFromStdin {
				installOptions.RegistrationSecretInput = cmd.InOrStdin()
			}
			identity, err := remoteinstall.Install(cmd.Context(), installOptions)
			if err != nil {
				return err
			}
			return fromContext(cmd).Out.RenderOne([]string{"HOST", "AGENT", "STATE"},
				[]string{identity.HostID, identity.AgentID, "Started"},
				struct {
					Host  string `json:"host_id"`
					Agent string `json:"agent_id"`
					State string `json:"state"`
				}{identity.HostID, identity.AgentID, "started"})
		},
	}
	command.Flags().StringVar(&options.URL, "bootstrap-url", "", "Controller HTTPS registration address")
	command.Flags().StringVar(&options.Pin, "controller-pin", "", "Controller registration certificate SHA-256 key pin")
	command.Flags().StringVar(&options.HostID, "host-id", "", "Host ID bound to the registration")
	command.Flags().
		BoolVar(&secretFromStdin, "registration-secret-stdin", false, "Read the registration secret from standard input")
	command.Flags().
		StringVar(&options.Installer, "installer", "./install_agent.py", "installer from a verified Agent release bundle")
	for _, flag := range []string{"bootstrap-url", "controller-pin", "host-id"} {
		_ = command.MarkFlagRequired(flag)
	}
	return withExecutionClass(command, executionLocal)
}
