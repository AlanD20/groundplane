package composerender

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"path"
	"strings"

	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/pkg/errs"
	composetypes "github.com/compose-spec/compose-go/v2/types"
)

// AuthoredVolumeFingerprint identifies the same declaration for Blueprint planning
// and for directly verified Volume storage.
func AuthoredVolumeFingerprint(
	name, slug string,
	spec composetypes.VolumeConfig,
	runtimeFiles []core.BlueprintFile,
) (string, error) {
	var files []core.BlueprintFile
	if device := spec.DriverOpts["device"]; device != "" {
		files = SelectAuthoredRuntimeFiles(runtimeFiles, nil, []string{device})
	}
	for _, file := range files {
		defer clear(file.Content)
	}
	return AuthoredUnitFingerprint("volume", struct {
		Name  string
		Slug  string
		Spec  composetypes.VolumeConfig
		Files []core.BlueprintFile
	}{name, slug, spec, files})
}

func SelectAuthoredRuntimeFiles(
	files []core.BlueprintFile,
	exact []string,
	trees []string,
) []core.BlueprintFile {
	exactSet := make(map[string]bool, len(exact))
	for _, value := range exact {
		exactSet[path.Clean(value)] = true
	}
	prefixes := make([]string, 0, len(trees))
	for _, value := range trees {
		prefixes = append(prefixes, strings.TrimSuffix(path.Clean(value), "/")+"/")
	}
	result := make([]core.BlueprintFile, 0)
	for _, file := range files {
		selected := exactSet[file.Path]
		for _, prefix := range prefixes {
			selected = selected || strings.HasPrefix(file.Path, prefix)
		}
		if selected {
			result = append(result, core.BlueprintFile{Path: file.Path, Content: append([]byte(nil), file.Content...)})
		}
	}
	return result
}

func AuthoredUnitFingerprint[T any](domain string, value T) (string, error) {
	encoded, err := json.Marshal(struct {
		Schema uint8
		Domain string
		Input  T
	}{1, domain, value})
	if err != nil {
		return "", errs.Wrap(errs.KindInternal, err)
	}
	digest := sha256.Sum256(encoded)
	clear(encoded)
	return hex.EncodeToString(digest[:]), nil
}
