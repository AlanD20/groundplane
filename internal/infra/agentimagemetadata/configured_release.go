package agentimagemetadata

import (
	"context"
	"regexp"
	"slices"
	"time"

	"github.com/AlanD20/groundplane/internal/common/imageref"
	buildversion "github.com/AlanD20/groundplane/internal/common/version"
	"github.com/moby/moby/client"
)

var publishedAgentVersion = regexp.MustCompile(`^agent/v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$`)

// ConfiguredAgentRelease reads the display label of an exact local image. An
// absent label or local image leaves the configured reference unnamed.
func ConfiguredAgentRelease(ctx context.Context, reference string) string {
	if !imageref.IsDigestPinned(reference) {
		return ""
	}
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	engine, err := client.New(client.WithHost("unix:///var/run/docker.sock"))
	if err != nil {
		return ""
	}
	defer engine.Close()
	image, err := engine.ImageInspect(ctx, reference)
	if err != nil || image.Config == nil || !slices.Contains(image.RepoDigests, reference) {
		return ""
	}
	labels := image.Config.Labels
	source := buildversion.BuildProvenance{
		Kind:   labels["com.groundplane.source-kind"],
		Commit: labels["org.opencontainers.image.revision"],
	}
	version := labels["org.opencontainers.image.version"]
	if source.Kind != "release" || source.Validate() != nil || !publishedAgentVersion.MatchString(version) {
		return ""
	}
	return version
}
