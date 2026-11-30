package gitpreviewpolicy

import (
	"regexp"
	"slices"
	"strings"

	"github.com/AlanD20/groundplane/pkg/errs"
)

// Each approved Entry adds one immutable generation comparison to the native
// admission budget. This bound keeps the maximum Preview transaction measured.
const MaximumRuntimeSecretNames = 4

var runtimeSecretName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]{0,127}$`)

func NormalizeRuntimeSecretNames(names []string) (string, error) {
	for _, name := range names {
		if !runtimeSecretName.MatchString(name) {
			return "", invalidSecretNames()
		}
	}
	canonical := slices.Clone(names)
	slices.Sort(canonical)
	encoded := strings.Join(canonical, "\n")
	if err := ValidateRuntimeSecretNames(encoded); err != nil {
		return "", err
	}
	return encoded, nil
}

func ValidateRuntimeSecretNames(value string) error {
	if value == "" {
		return nil
	}
	names := strings.Split(value, "\n")
	if len(names) > MaximumRuntimeSecretNames {
		return invalidSecretNames()
	}
	previous := ""
	for _, name := range names {
		if !runtimeSecretName.MatchString(name) || previous >= name {
			return invalidSecretNames()
		}
		previous = name
	}
	return nil
}

func (policy Policy) ApprovedRuntimeSecretNames() []string {
	if policy.RuntimeSecretNames == "" {
		return nil
	}
	return strings.Split(policy.RuntimeSecretNames, "\n")
}

func invalidSecretNames() error {
	return errs.New(
		errs.KindValidationFailed,
		"Preview runtime secrets require up to four distinct Environment variable names",
	)
}
