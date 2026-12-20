package backingservices

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func instanceRestoreRuntimeInputID(
	at time.Time,
	reviewID string,
	settings *PostgresRuntimeChangeSettings,
) (string, error) {
	return postgresSettingsRuntimeInputID(at, reviewID, "instance-restore-runtime", settings)
}

func postgresRuntimeChangeRuntimeInputID(
	at time.Time,
	reviewID string,
	settings PostgresRuntimeChangeSettings,
) (string, error) {
	const purpose = "postgres-runtime-change-runtime"
	// Retain the identity of reviews and accepted tasks created before the
	// additional settings were introduced.
	if settings.ShmSizeMiB == nil && settings.HealthIntervalSeconds == nil &&
		settings.HealthTimeoutSeconds == nil && settings.HealthStartPeriodSeconds == nil &&
		settings.HealthRetries == nil && settings.Parameters == nil && settings.ConfigFile == nil {
		return postgresSettingsRuntimeInputID(at, reviewID, purpose, nil)
	}
	return postgresSettingsRuntimeInputID(at, reviewID, purpose, &settings)
}

func postgresSettingsRuntimeInputID(
	at time.Time,
	reviewID string,
	purpose string,
	settings *PostgresRuntimeChangeSettings,
) (string, error) {
	if settings == nil {
		return ids.DeriveAt(ids.KindPlan, at, reviewID, purpose), nil
	}
	// Bind the operator's settings to the sealed input ID even when an
	// explicit setting equals the acknowledged value it would otherwise keep.
	normalized := *settings
	if normalized.CPUs != nil {
		cpus := *normalized.CPUs + 0
		normalized.CPUs = &cpus
	}
	raw, err := json.Marshal(normalized)
	if err != nil {
		return "", errs.New(errs.KindValidationFailed, "PostgreSQL replacement settings are invalid")
	}
	defer clear(raw)
	digest := sha256.Sum256(raw)
	return ids.DeriveAt(ids.KindPlan, at, reviewID, purpose+"/"+hex.EncodeToString(digest[:])), nil
}

func clonePostgresRuntimeChangeSettings(settings PostgresRuntimeChangeSettings) PostgresRuntimeChangeSettings {
	settings.Image = clonePostgresRuntimeSetting(settings.Image)
	settings.CPUs = clonePostgresRuntimeSetting(settings.CPUs)
	settings.Memory = clonePostgresRuntimeSetting(settings.Memory)
	settings.ShmSizeMiB = clonePostgresRuntimeSetting(settings.ShmSizeMiB)
	settings.HealthIntervalSeconds = clonePostgresRuntimeSetting(settings.HealthIntervalSeconds)
	settings.HealthTimeoutSeconds = clonePostgresRuntimeSetting(settings.HealthTimeoutSeconds)
	settings.HealthStartPeriodSeconds = clonePostgresRuntimeSetting(settings.HealthStartPeriodSeconds)
	settings.HealthRetries = clonePostgresRuntimeSetting(settings.HealthRetries)
	settings.Parameters = clonePostgresRuntimeSetting(settings.Parameters)
	settings.ConfigFile = clonePostgresRuntimeSetting(settings.ConfigFile)
	if settings.Command != nil {
		command := slices.Clone(*settings.Command)
		settings.Command = &command
	}
	if settings.AdditionalVolumes != nil {
		mounts := slices.Clone(*settings.AdditionalVolumes)
		settings.AdditionalVolumes = &mounts
	}
	return settings
}

func clonePostgresRuntimeSetting[T comparable](value *T) *T {
	if value == nil {
		return nil
	}
	cloned := *value
	return &cloned
}

func validatePostgresRuntimeChangeInput(settings PostgresRuntimeChangeSettings) error {
	for _, field := range []struct {
		name  string
		value *int
		max   int
	}{
		{"shm_size_mib", settings.ShmSizeMiB, 65536},
		{"health_interval_seconds", settings.HealthIntervalSeconds, 300},
		{"health_timeout_seconds", settings.HealthTimeoutSeconds, 300},
		{"health_start_period_seconds", settings.HealthStartPeriodSeconds, 300},
		{"health_retries", settings.HealthRetries, 100},
	} {
		if field.value != nil && (*field.value < 0 || *field.value > field.max) {
			return errs.Newf(errs.KindValidationFailed, "%s must be between 0 and %d", field.name, field.max)
		}
	}
	for _, field := range []struct {
		name  string
		value *string
	}{
		{"parameters", settings.Parameters},
		{"config_file", settings.ConfigFile},
	} {
		if field.value != nil &&
			(len(*field.value) > 8192 || !utf8.ValidString(*field.value) || strings.ContainsRune(*field.value, 0)) {
			return errs.Newf(errs.KindValidationFailed,
				"%s must be valid UTF-8 without NUL bytes and at most 8192 bytes", field.name)
		}
	}
	return nil
}
