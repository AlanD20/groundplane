package cli

import (
	"encoding/json"

	apiTypes "github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/spf13/cobra"
)

func newBackingRuntimeChangeSettingsCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "settings <backing-service>",
		Short: "Show saved PostgreSQL runtime settings and their revision",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			projectID, err := resolveBackingProjectTarget(cmd, args[0])
			if err != nil {
				return err
			}
			settings, err := fromContext(cmd).Client.BackingPostgresRuntimeSettings(cmd.Context(), projectID)
			if err != nil {
				return err
			}
			return renderBackingRuntimeSettings(cmd, settings)
		},
	}
}

func newBackingRuntimeChangeSaveCmd() *cobra.Command {
	var flags backingRuntimeChangeFlags
	var revision, key string
	var discard bool
	cmd := &cobra.Command{
		Use:   "save <backing-service>",
		Short: "Save or discard PostgreSQL runtime settings for a later redeploy",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			settings, err := flags.settings(cmd)
			if err != nil {
				return err
			}
			empty := settings == (apiTypes.BackingPostgresRuntimeChangeSettings{})
			if discard && !empty {
				return errs.New(errs.KindValidationFailed, "--discard cannot be combined with runtime settings")
			}
			if !discard && empty {
				return errs.New(errs.KindValidationFailed, "supply runtime settings to save or use --discard")
			}
			projectID, err := resolveBackingProjectTarget(cmd, args[0])
			if err != nil {
				return err
			}
			input := apiTypes.BackingPostgresRuntimeSettingsSaveRequest{Revision: revision}
			if !discard {
				input.Settings = &settings
			}
			saved, err := fromContext(
				cmd,
			).Client.SaveBackingPostgresRuntimeSettings(
				cmd.Context(),
				projectID,
				key,
				input,
			)
			if err != nil {
				return err
			}
			return renderBackingRuntimeSettings(cmd, apiTypes.BackingPostgresRuntimeSettingsView{
				BackingPostgresRuntimeSettings: saved,
			})
		},
	}
	flags.bindSettings(cmd)
	cmd.Flags().StringVar(&revision, "revision", "", "revision returned by runtime-change settings")
	cmd.Flags().BoolVar(&discard, "discard", false, "discard all saved runtime settings")
	cmd.Flags().StringVar(&key, "idempotency-key", "", "reuse with identical inputs after an uncertain response")
	_ = cmd.MarkFlagRequired("revision")
	return cmd
}

func renderBackingRuntimeSettings(cmd *cobra.Command, result apiTypes.BackingPostgresRuntimeSettingsView) error {
	fields, values := []string{"revision", "settings"}, []string{result.Revision, "none"}
	if result.Settings != nil {
		settings, err := json.Marshal(result.Settings)
		if err != nil {
			return errs.Wrap(errs.KindInternal, err)
		}
		values[1] = string(settings)
	}
	if result.Current != nil {
		current, err := json.Marshal(result.Current)
		if err != nil {
			return errs.Wrap(errs.KindInternal, err)
		}
		fields = append(fields, "current")
		values = append(values, string(current))
	}
	return fromContext(cmd).Out.RenderOne(fields, values, result)
}
