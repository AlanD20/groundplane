package pgtuning

import (
	"path"
	"strings"

	"github.com/AlanD20/groundplane/pkg/errs"
)

func validateCommand(command []string, names map[string]struct{}) error {
	if len(command) == 0 {
		return nil
	}
	if command[0] == "postgres" {
		command = command[1:]
	}
	hasTuning := len(names) != 0
	for len(command) > 0 {
		arg := command[0]
		command = command[1:]
		if option, long := strings.CutPrefix(arg, "--"); long {
			if err := validateAssignment(option, names); err != nil {
				return err
			}
			continue
		}
		short, ok := strings.CutPrefix(arg, "-")
		if !ok || short == "" {
			if hasTuning {
				return invalidCommand()
			}
			continue
		}
		// The PostgreSQL 16 postmaster accepts grouped short options. The
		// first option that needs a value consumes the rest of the group.
		for i := 0; i < len(short); i++ {
			flag := short[i]
			if strings.ContainsRune("bEeFijlOPsT", rune(flag)) {
				continue
			}
			if !strings.ContainsRune("BcDdfhkNprStW", rune(flag)) {
				if hasTuning {
					return invalidCommand()
				}
				break
			}
			value := short[i+1:]
			if value == "" {
				if len(command) == 0 {
					if hasTuning {
						return invalidCommand()
					}
					break
				}
				value = command[0]
				command = command[1:]
			}
			if err := validateShortOption(flag, value, names); err != nil {
				return err
			}
			break
		}
	}
	return nil
}

func validateShortOption(flag byte, value string, names map[string]struct{}) error {
	switch flag {
	case 'B':
		return validateCommandSetting("shared_buffers", names)
	case 'S':
		return validateCommandSetting("work_mem", names)
	case 'c':
		return validateAssignment(value, names)
	case 'D':
		if len(names) != 0 && value != dataPath {
			return invalidCommand()
		}
	}
	return nil
}

func validateAssignment(assignment string, names map[string]struct{}) error {
	name, value, ok := strings.Cut(assignment, "=")
	if !ok || name == "" {
		if len(names) == 0 {
			return nil
		}
		return invalidCommand()
	}
	name = strings.ReplaceAll(strings.ToLower(name), "-", "_")
	if name == "config_file" && path.Clean("/"+value) == ConfigPath {
		return errs.New(errs.KindValidationFailed, "PostgreSQL command refers to the reserved managed tuning file")
	}
	switch name {
	case "sort_mem":
		name = "work_mem"
	case "vacuum_mem":
		name = "maintenance_work_mem"
	}
	return validateCommandSetting(name, names)
}

func validateCommandSetting(name string, names map[string]struct{}) error {
	if len(names) == 0 {
		return nil
	}
	if _, conflict := names[name]; conflict || name == "config_file" || name == "data_directory" {
		return errs.New(errs.KindValidationFailed, "PostgreSQL tuning conflicts with command setting "+name)
	}
	return nil
}

func invalidCommand() error {
	return errs.New(
		errs.KindValidationFailed,
		"PostgreSQL tuning requires the image command or a PostgreSQL server command using the managed data directory",
	)
}
