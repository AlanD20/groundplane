package cli

import "github.com/spf13/cobra"

func newOperatorChatCmd() *cobra.Command {
	root := &cobra.Command{Use: "operator-chat", Short: "Manage AI Chat on the private Console"}
	root.AddCommand(newOperatorChatConnectCmd(), newOperatorChatDesktopCmd(), newOperatorChatSetupCmd())
	addOperatorChatSessionCommands(root)
	return root
}

func newOperatorChatSetupCmd() *cobra.Command {
	var origin string
	cmd := &cobra.Command{
		Use: "setup", Short: "Enable AI Chat for the private HTTPS Console", Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cli := fromContext(cmd)
			if origin == "" {
				defaultOrigin, err := cli.Client.OperatorChatHTTPSOrigin()
				if err != nil {
					return err
				}
				origin = defaultOrigin
			}
			status, err := cli.Client.OperatorChat("").Setup(cmd.Context(), origin)
			if err != nil {
				return err
			}
			return cli.Out.RenderOne([]string{"CONSOLE"}, []string{status.Origin}, status)
		},
	}
	cmd.Flags().StringVar(&origin, "origin", "", "Private HTTPS Console address (defaults to --host)")
	return cmd
}
