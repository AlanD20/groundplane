package mysql84protocol

import (
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
)

// BAK-22, BAK-24: the restore toolbox uses the approved native artifact on
// the selected Host. A tag, index or borrowed local identity cannot load it.
func TestRestoreToolPinAcceptsExactNativeLocalIdentity(t *testing.T) {
	const repository = "ghcr.io/test/mysql84-tools"
	config := "sha256:" + strings.Repeat("a", 64)
	child := "sha256:" + strings.Repeat("b", 64)
	index := "sha256:" + strings.Repeat("c", 64)
	valid := RestoreToolPin{HostID: ids.New(ids.KindHost),
		Image: ReleaseImage{Architecture: "arm64", Variant: "v8",
			ConfigDigest: config, RepositoryDigest: repository + "@" + child},
		LocalImageID: config}
	if err := valid.Validate(); err != nil {
		t.Fatal(err)
	}
	manifest := valid
	manifest.LocalImageID = child
	if err := manifest.Validate(); err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name   string
		change func(*RestoreToolPin)
	}{
		{"missing Host", func(pin *RestoreToolPin) { pin.HostID = "" }},
		{"another resource kind", func(pin *RestoreToolPin) { pin.HostID = ids.New(ids.KindAgent) }},
		{"local index", func(pin *RestoreToolPin) { pin.LocalImageID = index }},
		{"mutable tag", func(pin *RestoreToolPin) { pin.Image.RepositoryDigest = repository + ":latest" }},
		{"tag and digest", func(pin *RestoreToolPin) { pin.Image.RepositoryDigest = repository + ":v8@" + child }},
		{"unrelated config", func(pin *RestoreToolPin) { pin.Image.ConfigDigest = index }},
		{"blank child", func(pin *RestoreToolPin) {
			pin.Image.RepositoryDigest = repository + "@sha256:" + strings.Repeat("0", 64)
		}},
		{"unsupported platform", func(pin *RestoreToolPin) { pin.Image.Architecture = "386" }},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			changed := valid
			test.change(&changed)
			if err := changed.Validate(); err == nil {
				t.Fatal("an altered or unqualified MySQL restore tool was accepted")
			}
		})
	}
}
