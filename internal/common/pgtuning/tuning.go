// Package pgtuning builds and reads the managed PostgreSQL 16 configuration.
package pgtuning

import (
	"slices"
	"strings"

	"github.com/AlanD20/groundplane/pkg/errs"
)

const (
	ConfigName = "gp_postgresql"
	ConfigPath = "/etc/groundplane/postgresql.conf"

	configOption = "config_file=" + ConfigPath
	dataPath     = "/var/lib/postgresql/data"
	baseInclude  = "include '" + dataPath + "/postgresql.conf'\n"
	imageCommand = "# Groundplane uses the image command\n"
	paramsHeader = "# Groundplane PostgreSQL parameters\n"
	configHeader = "# Groundplane PostgreSQL configuration file\n"
)

type tuning struct {
	parameters string
	configFile string
	names      map[string]struct{}
}

// Build preserves the original command and adds an option pointing to the
// generated configuration file when either tuning input has settings.
func Build(command []string, parameters, configFile string) (effective []string, content string, err error) {
	settings, err := readTuning(parameters, configFile)
	if err != nil {
		return nil, "", err
	}
	effective = slices.Clone(command)
	if err := validateCommand(command, settings.names); err != nil {
		return nil, "", err
	}
	if settings.empty() {
		return effective, "", nil
	}
	useImageCommand := len(command) == 0
	if useImageCommand {
		effective = []string{"postgres"}
	}
	effective = append(effective, "-c", configOption)
	return effective, settings.render(useImageCommand), nil
}

// Parse recovers the user command and sanitized tuning from a managed file.
// In the absence of that file, it retains the entire user command unless
// the command refers to the path reserved for the managed file.
func Parse(effective []string, content string) (command []string, parameters, configFile string, err error) {
	if content == "" {
		if err := validateCommand(effective, nil); err != nil {
			return nil, "", "", err
		}
		return slices.Clone(effective), "", "", nil
	}
	settings, useImageCommand, err := parseFile(content)
	if err != nil {
		return nil, "", "", err
	}
	if len(effective) < 3 || !slices.Equal(effective[len(effective)-2:], []string{"-c", configOption}) {
		return nil, "", "", errs.New(
			errs.KindValidationFailed,
			"PostgreSQL command does not reference its managed tuning file",
		)
	}
	command = effective[:len(effective)-2]
	if useImageCommand {
		if !slices.Equal(command, []string{"postgres"}) {
			return nil, "", "", errs.New(
				errs.KindValidationFailed,
				"PostgreSQL command does not match its managed tuning file",
			)
		}
		command = nil
	}
	if err := validateCommand(command, settings.names); err != nil {
		return nil, "", "", err
	}
	return slices.Clone(command), settings.parameters, settings.configFile, nil
}

// ValidateFile verifies the complete file that will be mounted in PostgreSQL.
func ValidateFile(content string) error {
	_, _, err := parseFile(content)
	return err
}

func readTuning(parameters, configFile string) (tuning, error) {
	settings := tuning{names: make(map[string]struct{})}
	var err error
	settings.parameters, err = sanitize(parameters, "parameters", settings.names, false)
	if err != nil {
		return tuning{}, err
	}
	settings.configFile, err = sanitize(configFile, "configuration file", settings.names, true)
	if err != nil {
		return tuning{}, err
	}
	return settings, nil
}

func (t tuning) empty() bool {
	return t.parameters == "" && t.configFile == ""
}

func (t tuning) render(useImageCommand bool) string {
	var content strings.Builder
	content.WriteString(baseInclude)
	if useImageCommand {
		content.WriteString(imageCommand)
	}
	content.WriteString(paramsHeader)
	content.WriteString(t.parameters)
	content.WriteString(configHeader)
	content.WriteString(t.configFile)
	return content.String()
}

func parseFile(content string) (tuning, bool, error) {
	sections, hasInclude := strings.CutPrefix(content, baseInclude)
	sections, useImageCommand := strings.CutPrefix(sections, imageCommand)
	sections, hasParameters := strings.CutPrefix(sections, paramsHeader)
	parameters, configFile, hasConfig := strings.Cut(sections, configHeader)
	if !hasInclude || !hasParameters || !hasConfig {
		return tuning{}, false, invalidFile()
	}
	settings, err := readTuning(parameters, configFile)
	if err != nil {
		return tuning{}, false, err
	}
	if settings.empty() || settings.render(useImageCommand) != content {
		return tuning{}, false, invalidFile()
	}
	return settings, useImageCommand, nil
}

func invalidFile() error {
	return errs.New(errs.KindValidationFailed, "PostgreSQL managed tuning file has an invalid format")
}
