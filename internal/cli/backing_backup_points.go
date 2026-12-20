package cli

import (
	"strconv"

	"github.com/spf13/cobra"
)

func newBackingBackupPointsCmd() *cobra.Command {
	points := &cobra.Command{Use: "points", Short: "Whole-instance recovery points"}
	var cursor string
	list := &cobra.Command{
		Use:   "list <backing-service>",
		Short: "List verified instance recovery points",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			projectID, err := resolveBackingProjectTarget(cmd, args[0])
			if err != nil {
				return err
			}
			app := fromContext(cmd)
			page, err := app.Client.ListBackingRecoveryPoints(cmd.Context(), projectID, cursor)
			if err != nil {
				return err
			}
			headers := []string{"ID", "CREATED_AT", "DATABASE", "ARTIFACT_FORMAT", "SIZE_BYTES", "KEY_ERA", "STATUS"}
			rows := make([][]string, len(page.Items))
			for index, point := range page.Items {
				rows[index] = []string{
					point.ID, point.CreatedAt, point.Database.Family, point.Database.ArtifactFormat,
					strconv.FormatInt(point.SizeBytes, 10), strconv.Itoa(point.KeyEra), string(point.Status),
				}
			}
			return app.Out.Render(headers, rows, page)
		},
	}
	list.Flags().StringVar(&cursor, "cursor", "", "opaque continuation cursor from a previous page")
	points.AddCommand(list)
	return points
}
