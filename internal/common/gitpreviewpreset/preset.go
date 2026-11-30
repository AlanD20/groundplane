// Package gitpreviewpreset owns the immutable typed Preview template and digest.
package gitpreviewpreset

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"regexp"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/imageref"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// Preset is the reviewed preview template. Its placeholder image is desired
// only; native Delivery must verify the PR artifact before any deployment.
// This template admits no environment values, files, commands, or references.
type Preset struct {
	Image        string `json:"image"`
	Port         uint16 `json:"port"`
	HealthPath   string `json:"health_path"`
	CPUMillicore uint16 `json:"cpu_millicore"`
	MemoryMiB    uint16 `json:"memory_mib"`
}

var healthPath = regexp.MustCompile(`^/[a-zA-Z0-9._/-]{0,127}$`)

// ID identifies the closed template by its exact validated content. The
// digest domain separates future template formats.
func (preset Preset) ID() (string, error) {
	if len(preset.Image) > 512 || !imageref.IsDigestPinned(preset.Image) || preset.Port == 0 ||
		!healthPath.MatchString(preset.HealthPath) || strings.Contains(preset.HealthPath, "//") ||
		strings.Contains(preset.HealthPath, "..") || preset.CPUMillicore == 0 || preset.CPUMillicore > 2000 ||
		preset.MemoryMiB < 16 || preset.MemoryMiB > 2048 {
		return "", errs.New(errs.KindValidationFailed, "Preview preset is invalid")
	}
	encoded, err := json.Marshal(preset)
	if err != nil {
		return "", errs.Wrap(errs.KindInternal, err)
	}
	return fmt.Sprintf("sha256:%x", sha256.Sum256(append([]byte("groundplane-preview-preset-v1\n"), encoded...))), nil
}

var digestPattern = regexp.MustCompile(`^sha256:[a-f0-9]{64}$`)

func ValidID(id string) bool { return digestPattern.MatchString(id) }
