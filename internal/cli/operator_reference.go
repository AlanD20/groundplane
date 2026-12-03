package cli

import (
	"fmt"
	"strings"

	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
)

// OperatorReference constructs the installed command catalog without running
// commands or reading a user's CLI configuration.
func OperatorReference() string {
	var text strings.Builder
	var visit func(*cobra.Command)
	visit = func(command *cobra.Command) {
		if command.Hidden {
			return
		}
		fmt.Fprintf(&text, "## %s\n\n%s\n\nUsage: %s\n", command.CommandPath(), command.Short, command.UseLine())
		if command.Long != "" {
			fmt.Fprintln(&text, command.Long)
		}
		flags := command.LocalFlags()
		flags.VisitAll(func(flag *pflag.Flag) {
			if !flag.Hidden {
				fmt.Fprintf(&text, "--%s (%s): %s\n", flag.Name, flag.Value.Type(), flag.Usage)
			}
		})
		fmt.Fprintln(&text)
		for _, child := range command.Commands() {
			visit(child)
		}
	}
	visit(NewRootCmd(Dependencies{}))
	return text.String()
}
