package cli

import "github.com/spf13/cobra"

func newOperatorChatCmd() *cobra.Command {
	root := &cobra.Command{Use: "operator-chat", Short: "Manage AI Chat on the private Console"}
	root.AddCommand(newOperatorChatConnectCmd(), newOperatorChatDesktopCmd())
	addOperatorChatSessionCommands(root)
	return root
}
