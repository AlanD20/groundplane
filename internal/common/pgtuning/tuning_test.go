package pgtuning

import (
	"slices"
	"strings"
	"testing"
)

func TestManagedTuningRoundTrip(t *testing.T) {
	for _, command := range [][]string{
		nil,
		{"postgres"},
		{"postgres", "-c", "log_connections=on", "--log-line-prefix=%m "},
		{"-c", "log_connections=on"},
	} {
		effective, content, err := Build(
			command,
			"WORK_MEM=8 MB",
			"# omitted\r\nstatement_timeout = '2s'\r\njit = false",
		)
		if err != nil {
			t.Fatalf("Build(%v): %v", command, err)
		}
		wantCommand := command
		if len(wantCommand) == 0 {
			wantCommand = []string{"postgres"}
		}
		wantEffective := append(slices.Clone(wantCommand), "-c", "config_file=/etc/groundplane/postgresql.conf")
		if !slices.Equal(effective, wantEffective) {
			t.Fatalf("effective command = %v, want %v", effective, wantEffective)
		}
		if !strings.HasPrefix(content, "include '/var/lib/postgresql/data/postgresql.conf'\n") ||
			strings.Contains(content, "omitted") {
			t.Fatalf("unexpected managed file: %q", content)
		}
		if err := ValidateFile(content); err != nil {
			t.Fatalf("ValidateFile: %v", err)
		}
		decoded, parameters, configFile, err := Parse(effective, content)
		if err != nil {
			t.Fatalf("Parse: %v", err)
		}
		if !slices.Equal(decoded, command) || parameters != "work_mem = 8MB\n" ||
			configFile != "statement_timeout = 2s\njit = off\n" {
			t.Fatalf("decoded command and tuning = %v, %q, %q", decoded, parameters, configFile)
		}
		if err := ValidateFile(content + "include '/other/postgresql.conf'\n"); err == nil {
			t.Fatal("ValidateFile accepted an additional include")
		}
	}
}

func TestTuningRejectsUnsafeAndConflictingInput(t *testing.T) {
	for _, tc := range []struct {
		command    []string
		parameters string
		configFile string
	}{
		{configFile: "include '/tmp/custom.conf'"},
		{configFile: "shared_preload_libraries = 'untrusted'"},
		{configFile: "jit = on # line comments are outside the subset"},
		{parameters: "# comments apply to the configuration file"},
		{parameters: "work_mem = 8MB", configFile: "work_mem = 16MB"},
		{parameters: "jit = on\nJIT = off"},
		{parameters: "shared_buffers = 4kB"},
		{parameters: "statement_timeout = 2147484s"},
		{parameters: "effective_io_concurrency = 1001"},
		{parameters: "checkpoint_completion_target = 1.01"},
		{parameters: "jit = on", command: []string{"postgres", "-c", "config-file=/another.conf"}},
		{parameters: "work_mem = 8MB", command: []string{"postgres", "--sort-mem=12MB"}},
		{parameters: "max_connections = 150"},
		{parameters: "shared_buffers = 16MB", command: []string{"postgres", "-EB200"}},
		{parameters: "jit = on", command: []string{"postgres", "-D", "/alternate"}},
		{parameters: "jit = on", command: []string{"postgres", "--"}},
	} {
		if _, _, err := Build(tc.command, tc.parameters, tc.configFile); err == nil {
			t.Errorf("Build(%v, %q, %q) succeeded", tc.command, tc.parameters, tc.configFile)
		}
	}
}

func TestLegacyCommandWithoutTuning(t *testing.T) {
	command := []string{"postgres", "-c", "config_file=/legacy/postgresql.conf"}
	effective, content, err := Build(command, "", "")
	if err != nil || !slices.Equal(effective, command) || content != "" {
		t.Fatalf("Build = %v, %q, %v", effective, content, err)
	}
	decoded, parameters, configFile, err := Parse(effective, content)
	if err != nil || !slices.Equal(decoded, command) || parameters != "" || configFile != "" {
		t.Fatalf("Parse = %v, %q, %q, %v", decoded, parameters, configFile, err)
	}
}

func TestManagedPathReservedForTuning(t *testing.T) {
	for _, command := range [][]string{
		{"postgres", "-c", "config_file=/etc/groundplane/postgresql.conf"},
		{"--CONFIG-FILE=/etc/groundplane/./postgresql.conf"},
		{"postgres", "-Ecconfig_file=/etc//groundplane/postgresql.conf"},
	} {
		if _, _, err := Build(command, "", ""); err == nil {
			t.Errorf("Build(%v) accepted the reserved path without tuning", command)
		}
		if _, _, _, err := Parse(command, ""); err == nil {
			t.Errorf("Parse(%v) accepted the reserved path without the managed file", command)
		}
	}
	effective, content, err := Build([]string{"postgres"}, "jit=off", "")
	if err != nil {
		t.Fatal(err)
	}
	shadowed := append([]string{"postgres", "--config-file=/legacy/postgresql.conf"}, effective[1:]...)
	if _, _, _, err := Parse(shadowed, content); err == nil {
		t.Fatal("Parse accepted a shadowing config_file option")
	}
}
