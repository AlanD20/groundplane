package pgtuning

import (
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"

	"github.com/AlanD20/groundplane/pkg/errs"
)

const maximumInputBytes = 8192

type settingType uint8

const (
	count settingType = iota
	kilobytes
	blocks
	milliseconds
	decimal
	boolean
)

type settingRule struct {
	kind    settingType
	minimum int64
	maximum int64
}

// PostgreSQL 16 uses 8 kB blocks in the supported image.
var allowedSettings = map[string]settingRule{
	"shared_buffers":                      {blocks, 16, math.MaxInt32 / 2},
	"work_mem":                            {kilobytes, 64, math.MaxInt32},
	"maintenance_work_mem":                {kilobytes, 1024, math.MaxInt32},
	"effective_cache_size":                {blocks, 1, math.MaxInt32},
	"random_page_cost":                    {decimal, 0, math.MaxInt32},
	"effective_io_concurrency":            {count, 0, 1000},
	"statement_timeout":                   {milliseconds, 0, math.MaxInt32},
	"lock_timeout":                        {milliseconds, 0, math.MaxInt32},
	"idle_in_transaction_session_timeout": {milliseconds, 0, math.MaxInt32},
	"log_min_duration_statement":          {milliseconds, -1, math.MaxInt32},
	"checkpoint_completion_target":        {decimal, 0, 1},
	"autovacuum":                          {kind: boolean},
	"jit":                                 {kind: boolean},
}

var (
	intWithUnit = regexp.MustCompile(`^(-?(?:0|[1-9][0-9]*))[ \t]*([a-zA-Z]*)$`)
	plainReal   = regexp.MustCompile(`^(?:0|[1-9][0-9]*)(?:\.[0-9]+)?$`)
	memoryUnits = map[string]int64{"B": 1, "kB": 1 << 10, "MB": 1 << 20, "GB": 1 << 30, "TB": 1 << 40}
	timeUnits   = map[string]int64{
		"us":  1,
		"ms":  1000,
		"s":   1000 * 1000,
		"min": 60 * 1000 * 1000,
		"h":   3600 * 1000 * 1000,
		"d":   86400 * 1000 * 1000,
	}
)

func sanitize(input, field string, names map[string]struct{}, allowComments bool) (string, error) {
	if len(input) > maximumInputBytes {
		return "", errs.New(
			errs.KindValidationFailed,
			fmt.Sprintf("PostgreSQL tuning %s must be at most %d bytes", field, maximumInputBytes),
		)
	}
	input = strings.ReplaceAll(input, "\r\n", "\n")
	if strings.ContainsAny(input, "\x00\r") {
		return "", errs.New(errs.KindValidationFailed, "PostgreSQL tuning must contain plain text lines")
	}
	var result strings.Builder
	for index, line := range strings.Split(input, "\n") {
		line = strings.Trim(line, " \t")
		if line == "" || (allowComments && strings.HasPrefix(line, "#")) {
			continue
		}
		name, value, assigned := strings.Cut(line, "=")
		name = strings.ToLower(strings.Trim(name, " \t"))
		rule, allowed := allowedSettings[name]
		if !assigned || !allowed {
			return "", lineError(field, index+1, "expected a supported name = value setting")
		}
		if _, exists := names[name]; exists {
			return "", lineError(field, index+1, "duplicate setting "+name)
		}
		value = strings.Trim(value, " \t")
		if len(value) >= 2 && value[0] == '\'' && value[len(value)-1] == '\'' {
			value = value[1 : len(value)-1]
		}
		value, valid := rule.validate(value)
		if !valid {
			return "", lineError(field, index+1, "invalid value for "+name)
		}
		names[name] = struct{}{}
		result.WriteString(name + " = " + value + "\n")
	}
	return result.String(), nil
}

func lineError(field string, line int, detail string) error {
	return errs.New(errs.KindValidationFailed, fmt.Sprintf("PostgreSQL tuning %s line %d: %s", field, line, detail))
}

func (r settingRule) validate(value string) (string, bool) {
	switch r.kind {
	case boolean:
		switch strings.ToLower(value) {
		case "on", "true", "yes", "1":
			return "on", true
		case "off", "false", "no", "0":
			return "off", true
		}
		return "", false
	case decimal:
		number, err := strconv.ParseFloat(value, 64)
		if err != nil || !plainReal.MatchString(value) || number < float64(r.minimum) || number > float64(r.maximum) {
			return "", false
		}
		return strconv.FormatFloat(number, 'f', -1, 64), true
	default:
		return r.validateInteger(value)
	}
}

func (r settingRule) validateInteger(value string) (string, bool) {
	parts := intWithUnit.FindStringSubmatch(value)
	if parts == nil {
		return "", false
	}
	number, err := strconv.ParseInt(parts[1], 10, 64)
	if err != nil {
		return "", false
	}
	unit := parts[2]
	normalized := strconv.FormatInt(number, 10)
	if unit == "" {
		return normalized, number >= r.minimum && number <= r.maximum
	}
	var multiplier, baseUnit int64
	switch r.kind {
	case kilobytes:
		multiplier, baseUnit = memoryUnits[unit], 1024
	case blocks:
		multiplier, baseUnit = memoryUnits[unit], 8192
	case milliseconds:
		multiplier, baseUnit = timeUnits[unit], 1000
	}
	// Check the maximum before multiplication to avoid overflowing on input.
	if multiplier == 0 || number < 0 || number > r.maximum*baseUnit/multiplier {
		return "", false
	}
	return normalized + unit, number*multiplier >= r.minimum*baseUnit
}
