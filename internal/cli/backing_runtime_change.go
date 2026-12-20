package cli

import (
	"encoding/json"
	"math"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	apiTypes "github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/spf13/cobra"
)

func newBackingRuntimeChangeCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "runtime-change",
		Short: "Save, review or apply PostgreSQL runtime changes",
		Long: "Save, review or apply PostgreSQL runtime changes. To review rollback of a published change, run " +
			"backing-service backup restore rollback review with --restore-task set to the runtime change Task ID.",
	}
	cmd.AddCommand(
		newBackingRuntimeChangeSettingsCmd(),
		newBackingRuntimeChangeSaveCmd(),
		newBackingRuntimeChangeReviewCmd(),
		newBackingRuntimeChangeApplyCmd(),
	)
	return cmd
}

type backingRuntimeChangeFlags struct {
	maintenance              bool
	image                    string
	cpus                     float64
	memory                   string
	command                  string
	additionalVolumes        string
	shmSizeMiB               int
	healthIntervalSeconds    int
	healthTimeoutSeconds     int
	healthStartPeriodSeconds int
	healthRetries            int
	parameters               string
	configFile               string
}

func (flags *backingRuntimeChangeFlags) bind(cmd *cobra.Command) {
	cmd.Flags().
		BoolVar(&flags.maintenance, "maintenance", false, "acknowledge the maintenance cutover required in Direct mode")
	flags.bindSettings(cmd)
}

func (flags *backingRuntimeChangeFlags) bindSettings(cmd *cobra.Command) {
	cmd.Flags().StringVar(&flags.image, "image", "", "pinned PostgreSQL 16 image")
	cmd.Flags().Float64Var(&flags.cpus, "cpus", 0, "CPU limit (0 clears the limit)")
	cmd.Flags().StringVar(&flags.memory, "memory", "", "memory limit (empty clears the limit)")
	cmd.Flags().
		StringVar(&flags.command, "command", "", "ordered command arguments as a JSON array ([] clears the override)")
	cmd.Flags().
		StringVar(&flags.additionalVolumes, "additional-volumes", "", "JSON array of additional mounts with volume_id, target, and read_only (omit to keep; [] to clear)")
	cmd.Flags().IntVar(&flags.shmSizeMiB, "shm-size-mib", 0, "shared memory size in MiB (0 resets the override)")
	cmd.Flags().
		IntVar(&flags.healthIntervalSeconds, "health-interval-seconds", 0, "health check interval in seconds (0 resets the override)")
	cmd.Flags().
		IntVar(&flags.healthTimeoutSeconds, "health-timeout-seconds", 0, "health check timeout in seconds (0 resets the override)")
	cmd.Flags().
		IntVar(&flags.healthStartPeriodSeconds, "health-start-period-seconds", 0, "health check start period in seconds (0 resets the override)")
	cmd.Flags().IntVar(&flags.healthRetries, "health-retries", 0, "health check retry count (0 resets the override)")
	cmd.Flags().
		StringVar(&flags.parameters, "parameters", "", "PostgreSQL parameters, one name=value pair per line (empty clears the override)")
	cmd.Flags().
		StringVar(&flags.configFile, "config-file", "", "managed postgresql.conf file path (- reads stdin, empty clears the override)")
}

func (flags *backingRuntimeChangeFlags) settings(
	cmd *cobra.Command,
) (apiTypes.BackingPostgresRuntimeChangeSettings, error) {
	var settings apiTypes.BackingPostgresRuntimeChangeSettings
	changed := cmd.Flags().Changed
	if changed("image") {
		settings.Image = &flags.image
	}
	if changed("cpus") {
		if !(flags.cpus >= 0 && flags.cpus <= math.MaxFloat32) {
			return settings, errs.New(errs.KindValidationFailed, "--cpus requires a finite nonnegative limit")
		}
		settings.CPUs = &flags.cpus
	}
	if changed("memory") {
		settings.Memory = &flags.memory
	}
	if changed("command") {
		var arguments []*string
		if !utf8.ValidString(flags.command) || json.Unmarshal([]byte(flags.command), &arguments) != nil ||
			arguments == nil || slices.Contains(arguments, nil) {
			return settings, errs.New(errs.KindValidationFailed, "--command requires a JSON array of strings")
		}
		command := make([]string, len(arguments))
		for i, argument := range arguments {
			command[i] = *argument
		}
		settings.Command = &command
	}
	if changed("additional-volumes") {
		mounts, err := apiTypes.ParseBackingPostgresAdditionalVolumes([]byte(flags.additionalVolumes))
		if err != nil {
			return settings, err
		}
		settings.AdditionalVolumes = &mounts
	}
	if changed("shm-size-mib") {
		settings.ShmSizeMiB = &flags.shmSizeMiB
	}
	if changed("health-interval-seconds") {
		settings.HealthIntervalSeconds = &flags.healthIntervalSeconds
	}
	if changed("health-timeout-seconds") {
		settings.HealthTimeoutSeconds = &flags.healthTimeoutSeconds
	}
	if changed("health-start-period-seconds") {
		settings.HealthStartPeriodSeconds = &flags.healthStartPeriodSeconds
	}
	if changed("health-retries") {
		settings.HealthRetries = &flags.healthRetries
	}
	if changed("parameters") {
		if !utf8.ValidString(flags.parameters) || len(flags.parameters) > apiTypes.MaximumBackingPostgresConfigBytes {
			return settings, errs.Newf(errs.KindValidationFailed,
				"--parameters requires valid UTF-8 of at most %d bytes", apiTypes.MaximumBackingPostgresConfigBytes)
		}
		settings.Parameters = &flags.parameters
	}
	if changed("config-file") {
		var content string
		if flags.configFile != "" {
			var err error
			content, err = readValueFile(
				flags.configFile,
				cmd.InOrStdin(),
				apiTypes.MaximumBackingPostgresConfigBytes,
				"PostgreSQL configuration",
			)
			if err != nil {
				return settings, err
			}
		}
		settings.ConfigFile = &content
	}
	return settings, nil
}

func newBackingRuntimeChangeReviewCmd() *cobra.Command {
	var flags backingRuntimeChangeFlags
	cmd := &cobra.Command{
		Use:   "review <backing-service>",
		Short: "Review proposed PostgreSQL runtime settings and cutover",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			settings, err := flags.settings(cmd)
			if err != nil {
				return err
			}
			projectID, err := resolveBackingProjectTarget(cmd, args[0])
			if err != nil {
				return err
			}
			app := fromContext(cmd)
			review, err := app.Client.ReviewBackingPostgresRuntimeChange(cmd.Context(), projectID,
				apiTypes.BackingPostgresRuntimeChangeReviewRequest{
					BackingPostgresRuntimeChangeSettings: settings, Maintenance: flags.maintenance,
				})
			if err != nil {
				return err
			}
			fields, values := backingRuntimeChangeReviewFields(review)
			return app.Out.RenderOne(fields, values, review)
		},
	}
	flags.bind(cmd)
	return cmd
}

func newBackingRuntimeChangeApplyCmd() *cobra.Command {
	var flags backingRuntimeChangeFlags
	var reviewID, approvalSHA256, key string
	var taskAfter []string
	cmd := &cobra.Command{
		Use:   "apply <backing-service>",
		Short: "Submit a Task for the exact reviewed PostgreSQL runtime change",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			approval := workexecution.Input{ID: reviewID, SHA256: approvalSHA256}
			if err := approval.Validate(); err != nil {
				return errs.New(
					errs.KindValidationFailed,
					"copy --review-id and --approval-sha256 from the runtime change review",
				)
			}
			settings, err := flags.settings(cmd)
			if err != nil {
				return err
			}
			after, err := validatedTaskAfter(taskAfter)
			if err != nil {
				return err
			}
			projectID, err := resolveBackingProjectTarget(cmd, args[0])
			if err != nil {
				return err
			}
			input := apiTypes.BackingPostgresRuntimeChangeApplyRequest{
				BackingPostgresRuntimeChangeSettings: settings, Maintenance: flags.maintenance,
				ReviewID: approval.ID, ApprovalSHA256: approval.SHA256,
				TaskRunAfterRequest: apiTypes.TaskRunAfterRequest{After: after},
			}
			accepted, err := fromContext(
				cmd,
			).Client.ApplyBackingPostgresRuntimeChange(
				cmd.Context(),
				projectID,
				key,
				input,
			)
			if err != nil {
				return err
			}
			return renderDispatchedTask(cmd, accepted)
		},
	}
	flags.bind(cmd)
	cmd.Flags().StringVar(&reviewID, "review-id", "", "plan ID returned by the runtime change review")
	cmd.Flags().
		StringVar(&approvalSHA256, "approval-sha256", "", "exact approval digest returned by the runtime change review")
	cmd.Flags().StringVar(&key, "idempotency-key", "", "reuse with identical inputs after an uncertain response")
	_ = cmd.MarkFlagRequired("review-id")
	_ = cmd.MarkFlagRequired("approval-sha256")
	addTaskAfterFlag(cmd, &taskAfter)
	return cmd
}

func backingRuntimeChangeReviewFields(review apiTypes.BackingPostgresRuntimeChangeReview) ([]string, []string) {
	consumers := make([]string, 0, len(review.AffectedConsumers))
	for _, consumer := range review.AffectedConsumers {
		consumers = append(consumers, consumer.AttachID)
	}
	fields := map[string]any{
		"backing_project_id": review.BackingProjectID, "backing_service_id": review.BackingServiceID, "environment_id": review.EnvironmentID,
		"review_id": review.ReviewID, "approval_sha256": review.ApprovalSHA256, "apply_available": review.ApplyAvailable,
		"mode": review.Mode, "maintenance": review.Maintenance,
		"connections_reconnect_at_cutover": review.ConnectionsReconnectAtCutover,
		"rollback_requires_write_decision": review.RollbackRequiresWriteDecision,
		"prior_volume_id":                  review.PriorVolumeID, "candidate_volume_id": review.CandidateVolumeID,
		"affected_consumers": strings.Join(consumers, ", "),
	}
	addBackingRuntimeChangeConfigFields(fields, review.Config)
	return fieldsOfVia(fields)
}

func addBackingRuntimeChangeConfigFields(
	fields map[string]any,
	config apiTypes.BackingPostgresRuntimeChangeConfigDiff,
) {
	current, proposed, startup := config.Current, config.Proposed, config.Startup
	for name, value := range map[string]any{
		"current_image": current.Image, "proposed_image": proposed.Image,
		"current_cpus": current.CPUs, "proposed_cpus": proposed.CPUs,
		"current_memory_bytes": current.MemoryBytes, "proposed_memory_bytes": proposed.MemoryBytes,
		"current_mounts": backingRuntimeChangeMounts(current.Mounts), "proposed_mounts": backingRuntimeChangeMounts(proposed.Mounts),
		"current_shm_size_mib": current.ShmSizeMiB, "proposed_shm_size_mib": proposed.ShmSizeMiB,
		"current_health_interval_seconds": current.HealthIntervalSeconds, "proposed_health_interval_seconds": proposed.HealthIntervalSeconds,
		"current_health_timeout_seconds": current.HealthTimeoutSeconds, "proposed_health_timeout_seconds": proposed.HealthTimeoutSeconds,
		"current_health_start_period_seconds": current.HealthStartPeriodSeconds, "proposed_health_start_period_seconds": proposed.HealthStartPeriodSeconds,
		"current_health_retries": current.HealthRetries, "proposed_health_retries": proposed.HealthRetries,
		"current_parameters": current.Parameters, "proposed_parameters": proposed.Parameters,
		"current_config_file": current.ConfigFile, "proposed_config_file": proposed.ConfigFile,
		"entrypoint_changed": startup.EntrypointChanged, "command_changed": startup.CommandChanged,
		"healthcheck_changed": startup.HealthcheckChanged, "working_directory_changed": startup.WorkingDirectoryChanged,
		"user_changed": startup.UserChanged,
	} {
		fields[name] = value
	}
}

func backingRuntimeChangeMounts(mounts []apiTypes.BackingPostgresRuntimeChangeMount) string {
	formatted := make([]string, 0, len(mounts))
	for _, mount := range mounts {
		mode := "rw"
		if mount.ReadOnly {
			mode = "ro"
		}
		source := mount.Kind
		if mount.VolumeID != "" {
			source += " " + mount.VolumeID
		}
		formatted = append(formatted, source+" → "+mount.Target+" ("+mode+")")
	}
	return strings.Join(formatted, ", ")
}
