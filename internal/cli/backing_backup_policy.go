package cli

import (
	apiTypes "github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/spf13/cobra"
)

func newBackingServiceBackupCmd() *cobra.Command {
	cmd := &cobra.Command{Use: "backup", Short: "Whole-instance backups for the backing service"}
	policy := &cobra.Command{Use: "policy", Short: "The backing service's one backup policy"}
	policy.AddCommand(&cobra.Command{
		Use:   "show <backing-service>",
		Short: "Show the whole-instance backup policy",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			projectID, err := resolveBackingProjectTarget(cmd, args[0])
			if err != nil {
				return err
			}
			current, err := fromContext(cmd).Client.ShowBackingBackupPolicy(cmd.Context(), projectID)
			if err != nil {
				return err
			}
			return renderBackingBackupPolicy(cmd, current)
		},
	}, newBackingBackupPolicySetCmd())
	cmd.AddCommand(policy, newBackingBackupPointsCmd(), newBackingBackupRunCmd(), newBackingBackupRestoreCmd())
	return cmd
}

func newBackingBackupPolicySetCmd() *cobra.Command {
	var connector, frequency, keep, encryption, idempotencyKey string
	var off, clearPolicy bool
	cmd := &cobra.Command{
		Use:   "set <backing-service>",
		Short: "Replace the whole-instance backup policy",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			keepValue, err := parseBackupPolicyKeep(cmd, keep)
			if err != nil {
				return err
			}
			if off || clearPolicy {
				if off && clearPolicy {
					return errs.New(errs.KindValidationFailed, "backup policy --off and --clear are mutually exclusive")
				}
				for _, flag := range []string{"connector", "frequency", "keep", "encryption"} {
					if cmd.Flags().Changed(flag) {
						return errs.New(
							errs.KindValidationFailed,
							"backup policy --off or --clear cannot be combined with configuration flags",
						)
					}
				}
			} else {
				if connector == "" || frequency == "" || keepValue == 0 {
					return errs.New(errs.KindValidationFailed, "Backing Service backup policy requires --connector, --frequency, and --keep")
				}
				if encryption != string(apiTypes.BackupEncryptionAge) {
					return errs.New(errs.KindValidationFailed, "Backing Service backup policy requires age encryption")
				}
			}
			projectID, err := resolveBackingProjectTarget(cmd, args[0])
			if err != nil {
				return err
			}
			app := fromContext(cmd)
			var input apiTypes.BackingBackupPolicyReplacementRequest
			switch {
			case off:
				current, err := app.Client.ShowBackingBackupPolicy(cmd.Context(), projectID)
				if err != nil {
					return err
				}
				input = apiTypes.BackingBackupPolicyReplacementRequest{
					Frequency: current.Frequency, Keep: current.Keep,
					Encryption: current.Encryption, ConnectorID: current.ConnectorID,
				}
			case !clearPolicy:
				connectorID, err := resolveBackingBackupPolicyConnector(cmd, projectID, connector)
				if err != nil {
					return err
				}
				input = apiTypes.BackingBackupPolicyReplacementRequest{
					Enabled: true, Frequency: frequency, Keep: keepValue,
					Encryption: apiTypes.BackupEncryptionAge, ConnectorID: connectorID,
				}
			}
			updated, err := app.Client.SetBackingBackupPolicy(cmd.Context(), projectID, input, idempotencyKey)
			if err != nil {
				return err
			}
			return renderBackingBackupPolicy(cmd, updated)
		},
	}
	cmd.Flags().StringVar(&connector, "connector", "", "Connector label, or stable ID with --id")
	cmd.Flags().StringVar(&frequency, "frequency", "", "five-field UTC cron expression")
	cmd.Flags().StringVar(&keep, "keep", "", "number of recovery points to retain")
	cmd.Flags().StringVar(&encryption, "encryption", string(apiTypes.BackupEncryptionAge), "backup encryption (age)")
	cmd.Flags().BoolVar(&off, "off", false, "disable scheduled backups and keep the policy settings")
	cmd.Flags().BoolVar(&clearPolicy, "clear", false, "disable scheduled backups and clear the policy settings")
	cmd.Flags().
		StringVar(&idempotencyKey, "idempotency-key", "", "reuse the key for an identical policy replacement after an uncertain response")
	return cmd
}

func resolveBackingBackupPolicyConnector(cmd *cobra.Command, projectID, connector string) (string, error) {
	app := fromContext(cmd)
	if app.Scope.AsID {
		return target(app, connector), nil
	}
	backing, err := app.Client.ShowBackingService(cmd.Context(), projectID)
	if err != nil {
		return "", err
	}
	return resolveBackupPolicyConnector(cmd.Context(), app, backing.EnvironmentID, connector)
}

func renderBackingBackupPolicy(cmd *cobra.Command, policy apiTypes.BackingBackupPolicy) error {
	fields, values := fieldsOfVia(map[string]any{
		"enabled": policy.Enabled, "frequency": policy.Frequency, "keep": policy.Keep,
		"encryption": policy.Encryption, "connector_id": policy.ConnectorID, "source_id": policy.SourceID,
		"age_recipient": policy.AgeRecipient, "key_era": policy.KeyEra, "key_created_at": policy.KeyCreatedAt,
		"key_rotated_at": policy.KeyRotatedAt, "next_run_at": policy.NextRunAt,
	})
	return fromContext(cmd).Out.RenderOne(fields, values, policy)
}
