package repositorybuilder

import (
	"crypto/sha256"
	"encoding/hex"
	"io/fs"
	"net/netip"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type Config struct {
	User         string
	StateRoot    string
	Buildctl     string
	Buildkitd    string
	BPFTool      string
	Resolver     netip.Addr
	Denied       []netip.Prefix
	CPUPercent   int64
	MemoryBytes  int64
	StorageBytes int64
	OutputBytes  int64
	Timeout      time.Duration
}

type Input struct {
	TaskID     string
	AttemptID  string
	Workspace  string
	Dockerfile string
	Context    string
	Stage      string
	Platform   string
	Arguments  map[string]string
}

type Artifact struct {
	Bytes  int64
	SHA256 string
}

type Builder struct {
	config   Config
	commands runner.Runner
}

var (
	accountName = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,30}$`)
	stageName   = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$`)
	argumentKey = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]{0,127}$`)
)

const (
	managedSlice   = "gpbuilders.slice"
	outputName     = "image.oci.tar"
	maxBuildPIDs   = 256
	maxBuildInodes = 262144
	maxBuildSize   = int64(32 << 30)
	controlTimeout = 12 * time.Second
)

// New validates configuration. ValidateHost checks the installed prerequisites.
func New(config Config, commands runner.Runner) (*Builder, error) {
	if commands == nil || !accountName.MatchString(config.User) || config.User == "root" ||
		!absolutePath(config.StateRoot) || !absolutePath(config.Buildctl) || !absolutePath(config.Buildkitd) ||
		!absolutePath(config.BPFTool) || config.BPFTool == config.Buildkitd || config.BPFTool == config.Buildctl ||
		config.Buildctl == config.Buildkitd || config.CPUPercent < 10 || config.CPUPercent > 1600 ||
		config.MemoryBytes < 128<<20 || config.MemoryBytes > maxBuildSize ||
		config.StorageBytes < 16<<20 || config.StorageBytes > maxBuildSize ||
		config.OutputBytes < 1<<20 || config.OutputBytes > maxBuildSize ||
		config.Timeout < time.Minute || config.Timeout > time.Hour || config.Timeout%time.Second != 0 ||
		!config.Resolver.Is4() || !config.Resolver.IsGlobalUnicast() || len(config.Denied) > 256 {
		return nil, errs.New(errs.KindValidationFailed, "managed image build configuration is invalid")
	}
	config.Denied = append(slices.Clone(config.Denied), defaultDeniedNetworks()...)
	for index, prefix := range config.Denied {
		if !prefix.IsValid() || prefix.Addr().Is4In6() || prefix.Contains(config.Resolver) {
			return nil, errs.New(errs.KindValidationFailed, "managed image build network policy is invalid")
		}
		config.Denied[index] = prefix.Masked()
	}
	slices.SortFunc(config.Denied, func(left, right netip.Prefix) int {
		if order := left.Addr().Compare(right.Addr()); order != 0 {
			return order
		}
		return left.Bits() - right.Bits()
	})
	config.Denied = slices.Compact(config.Denied)
	return &Builder{config: config, commands: commands}, nil
}

type buildPlan struct {
	key, description, unit, socket, spool string
	input                                 Input
}

func (builder *Builder) identity(input Input) (buildPlan, error) {
	if ids.Validate(ids.KindTask, input.TaskID) != nil || ids.Validate(ids.KindAttempt, input.AttemptID) != nil {
		return buildPlan{}, errs.New(errs.KindValidationFailed, "managed image build task or attempt ID is invalid")
	}
	description := "Groundplane repository build " + input.TaskID + " " + input.AttemptID
	digest := sha256.Sum256([]byte(description))
	key := "gp-build-" + hex.EncodeToString(digest[:16])
	return buildPlan{
		key: key, description: description, unit: key + ".service",
		socket: filepath.Join("/run", key, "buildkitd.sock"), spool: filepath.Join(builder.config.StateRoot, key),
		input: input,
	}, nil
}

func (builder *Builder) plan(input Input) (buildPlan, error) {
	plan, err := builder.identity(input)
	if err != nil {
		return buildPlan{}, err
	}
	if !absolutePath(input.Workspace) || input.Platform != "linux/"+runtime.GOARCH ||
		(input.Platform != "linux/amd64" && input.Platform != "linux/arm64") ||
		!repositoryPath(input.Dockerfile, false) || !repositoryPath(input.Context, true) ||
		(input.Stage != "" && !stageName.MatchString(input.Stage)) || len(input.Arguments) > 64 {
		return buildPlan{}, errs.New(
			errs.KindValidationFailed,
			"managed image build scope, path, or platform is invalid",
		)
	}
	var argumentBytes int
	for key, value := range input.Arguments {
		if !argumentKey.MatchString(key) || strings.HasPrefix(strings.ToUpper(key), "BUILDKIT_") ||
			strings.ContainsAny(value, "\x00\r\n") || len(value) > 4096 {
			return buildPlan{}, errs.New(errs.KindValidationFailed, "managed image build argument is invalid")
		}
		argumentBytes += len(key) + len(value)
	}
	if argumentBytes > 64<<10 {
		return buildPlan{}, errs.New(errs.KindValidationFailed, "managed image build arguments exceed their size limit")
	}
	return plan, nil
}

func absolutePath(value string) bool {
	return len(value) <= 1024 && value != "/" && filepath.IsAbs(value) && filepath.Clean(value) == value &&
		!strings.ContainsAny(value, "\x00\r\n\t ,:%\\")
}

func repositoryPath(value string, allowDot bool) bool {
	return (allowDot || value != ".") && len(value) <= 1024 && fs.ValidPath(value) &&
		!strings.ContainsAny(value, "\x00\r\n,=\\")
}

func validateWorkspace(input Input) error {
	workspace, err := os.Lstat(input.Workspace)
	if err != nil || !workspace.IsDir() || workspace.Mode().Perm()&0o077 != 0 || !canonicalPath(input.Workspace) {
		return errs.New(errs.KindStateConflict, "managed image build workspace is unavailable or not private")
	}
	for _, entry := range []struct {
		name string
		dir  bool
	}{{input.Dockerfile, false}, {input.Context, true}} {
		location := filepath.Join(input.Workspace, entry.name)
		info, err := os.Lstat(location)
		if err != nil || !canonicalPath(location) || (entry.dir && !info.IsDir()) ||
			(!entry.dir && (!info.Mode().IsRegular() || info.Size() > 1<<20)) {
			return errs.New(errs.KindValidationFailed, "managed image build Dockerfile or context is unavailable")
		}
	}
	return nil
}

func canonicalPath(location string) bool {
	actual, err := filepath.EvalSymlinks(location)
	return err == nil && actual == location
}

func defaultDeniedNetworks() []netip.Prefix {
	private := []string{
		"0.0.0.0/8", "10.0.0.0/8", "100.64.0.0/10", "127.0.0.0/8", "169.254.0.0/16", "172.16.0.0/12",
		"192.0.0.0/24", "192.0.2.0/24", "192.168.0.0/16", "198.18.0.0/15", "198.51.100.0/24", "203.0.113.0/24",
		"224.0.0.0/3", "::/0",
	}
	prefixes := make([]netip.Prefix, 0, len(private))
	for _, text := range private {
		prefixes = append(prefixes, netip.MustParsePrefix(text))
	}
	return prefixes
}
