package cli

import "github.com/spf13/cobra"

func newBackingBackupRunCmd() *cobra.Command {
	var runAfter []string
	cmd := &cobra.Command{
		Use:   "run <backing-service>",
		Short: "Run the configured whole-instance backup now",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			after, err := validatedTaskAfter(runAfter)
			if err != nil {
				return err
			}
			projectID, err := resolveBackingProjectTarget(cmd, args[0])
			if err != nil {
				return err
			}
			accepted, err := fromContext(cmd).Client.RunBackingBackup(cmd.Context(), projectID, after)
			if err != nil {
				return err
			}
			return renderTaskAccepted(cmd, accepted)
		},
	}
	addTaskAfterFlag(cmd, &runAfter)
	return cmd
}
