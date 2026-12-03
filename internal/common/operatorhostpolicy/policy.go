// Package operatorhostpolicy decides whether a host command needs operator
// review. It does not grant host access or select an execution sandbox.
package operatorhostpolicy

import (
	"path"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type Mode string

const (
	Ask        Mode = "ask"
	Auto       Mode = "auto"
	NoApproval Mode = "no_approval"
)

type ExecutionClass string

const (
	// The caller must derive the class from the verified execution boundary.
	// An operator or model request cannot classify its own command as restricted.
	RestrictedShell ExecutionClass = "restricted_shell"
	Privileged      ExecutionClass = "privileged"
	SecretBearing   ExecutionClass = "secret_bearing"
)

type Decision uint8

const (
	Review Decision = iota
	Automatic
)

const (
	MaximumEntries      = 32
	MaximumCommandBytes = 2_048
	MaximumArguments    = 32
)

// Command holds either a canonical absolute executable and literal arguments,
// or the exact script text for the restricted interpreter.
type Command struct {
	Executable string
	Args       []string
	Script     string
}

type Entry struct {
	HostID  string
	Command Command
}

// Policy is immutable. Its zero value asks for review of every valid command.
type Policy struct {
	mode    Mode
	entries []Entry
}

// New validates all entries and owns a copy of the exact operator-saved rules.
// Only Auto accepts rules. Callers must obtain them from the operator's policy,
// never from a model response or the command being evaluated.
func New(mode Mode, entries []Entry) (Policy, error) {
	if mode == "" {
		mode = Ask
	}
	if mode != Ask && mode != Auto && mode != NoApproval {
		return Policy{}, errs.New(errs.KindValidationFailed, "Unknown host command review mode")
	}
	if len(entries) > MaximumEntries || mode != Auto && len(entries) != 0 {
		return Policy{}, errs.New(
			errs.KindValidationFailed,
			"Host command rules require auto mode and at most 32 entries",
		)
	}
	policy := Policy{mode: mode, entries: make([]Entry, 0, len(entries))}
	for _, entry := range entries {
		if err := entry.validate(); err != nil {
			return Policy{}, err
		}
		entry.Command.Args = slices.Clone(entry.Command.Args)
		policy.entries = append(policy.entries, entry)
	}
	return policy, nil
}

// Decide returns Review with an error for an invalid target or class. A caller
// must reject such a request. Review itself waives no required approval.
func (policy Policy) Decide(target Entry, class ExecutionClass) (Decision, error) {
	if err := target.validate(); err != nil {
		return Review, err
	}
	switch class {
	case Privileged, SecretBearing:
		return Review, nil
	case RestrictedShell:
	default:
		return Review, errs.New(errs.KindValidationFailed, "Unknown host command execution class")
	}
	switch policy.mode {
	case NoApproval:
		return Automatic, nil
	case Auto:
		for _, entry := range policy.entries {
			if entry.HostID == target.HostID && entry.Command.equal(target.Command) {
				return Automatic, nil
			}
		}
	}
	return Review, nil
}

func (entry Entry) validate() error {
	if ids.Validate(ids.KindHost, entry.HostID) != nil {
		return errs.New(errs.KindValidationFailed, "Host command rules require a stable Host ID")
	}
	return entry.Command.Validate()
}

// Validate checks the command representation without changing any input bytes.
func (command Command) Validate() error {
	if !command.valid() {
		return errs.New(errs.KindValidationFailed, "Host command requires one bounded executable or script")
	}
	return nil
}

func (command Command) valid() bool {
	if command.Script != "" {
		return command.Executable == "" && len(command.Args) == 0 &&
			len(command.Script) <= MaximumCommandBytes && validText(command.Script)
	}
	if len(command.Executable) > MaximumCommandBytes ||
		!validText(command.Executable) || strings.ContainsFunc(command.Executable, unicode.IsControl) ||
		!path.IsAbs(
			command.Executable,
		) || command.Executable == "/" || path.Clean(command.Executable) != command.Executable ||
		len(command.Args) > MaximumArguments {
		return false
	}
	remaining := MaximumCommandBytes - len(command.Executable)
	for _, argument := range command.Args {
		if len(argument) > remaining || !validText(argument) {
			return false
		}
		remaining -= len(argument)
	}
	return true
}

func (command Command) equal(other Command) bool {
	return command.Executable == other.Executable &&
		command.Script == other.Script && slices.Equal(command.Args, other.Args)
}

func validText(text string) bool {
	return utf8.ValidString(text) && !strings.ContainsRune(text, '\x00')
}
