package backingservices

import (
	"strconv"

	"github.com/AlanD20/groundplane/internal/common/pgtuning"
	"github.com/AlanD20/groundplane/internal/core"
	composetypes "github.com/compose-spec/compose-go/v2/types"
)

func applyPostgresTuning(desired *core.Service, settings PostgresRuntimeChangeSettings) error {
	if err := validatePostgresRuntimeChangeInput(settings); err != nil {
		return err
	}
	command, parameters, file, err := pgtuning.Parse(desired.Command, desired.PostgresConfig)
	if err != nil {
		return err
	}
	if settings.Command != nil {
		command = *settings.Command
	}
	if settings.Parameters != nil {
		parameters = *settings.Parameters
	}
	if settings.ConfigFile != nil {
		file = *settings.ConfigFile
	}
	desired.Command, desired.PostgresConfig, err = pgtuning.Build(command, parameters, file)
	if err != nil {
		return err
	}
	if settings.ShmSizeMiB != nil {
		desired.ShmSizeMiB = *settings.ShmSizeMiB
	}
	health := &desired.Healthcheck
	if settings.HealthRetries != nil {
		health.Retries = *settings.HealthRetries
	}
	for _, change := range []struct {
		seconds *int
		field   *string
	}{
		{settings.HealthIntervalSeconds, &health.Interval},
		{settings.HealthTimeoutSeconds, &health.Timeout},
		{settings.HealthStartPeriodSeconds, &health.StartPeriod},
	} {
		if change.seconds != nil {
			*change.field = ""
			if *change.seconds != 0 {
				*change.field = strconv.Itoa(*change.seconds) + "s"
			}
		}
	}
	return health.Validate()
}

func setPostgresTuning(project *composetypes.Project, workload *composetypes.ServiceConfig, shm int, content string) {
	workload.ShmSize = composetypes.UnitBytes(int64(shm) << 20)
	if content != "" {
		project.Configs = composetypes.Configs{pgtuning.ConfigName: {Content: content}}
		workload.Configs = []composetypes.ServiceConfigObjConfig{
			{Source: pgtuning.ConfigName, Target: pgtuning.ConfigPath},
		}
	}
}
