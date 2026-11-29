package publicingress

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"strings"
	"sync"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/jcs"
)

const privateOriginManifestFile = "private-origin.json"
const privateOriginNeutralManifest = `{"generation":0,"routes":[]}`
const maxPrivateOriginRoutes = 256

type PrivateOriginManifest struct {
	Generation uint64               `json:"generation"`
	Routes     []PrivateOriginRoute `json:"routes"`
}

type privateOriginPublication struct {
	token    [32]byte
	revision uint64
}

// PrivateOriginJournal reads the activation directory mounted read-only into
// the independent relay. It keeps the last complete manifest through torn or
// unavailable reads. Explicit withdrawal publishes a newer manifest.
type PrivateOriginJournal struct {
	root       *os.Root
	mu         sync.Mutex
	file       os.FileInfo
	generation uint64
	routes     map[privateOriginPublication]PrivateOriginRoute
}

func OpenPrivateOriginJournal(root *os.Root) (*PrivateOriginJournal, error) {
	if root == nil {
		return nil, conflict("private origin requires its mounted activation directory")
	}
	journal := &PrivateOriginJournal{root: root}
	if err := journal.refresh(); err != nil {
		return nil, err
	}
	return journal, nil
}

func (journal *PrivateOriginJournal) LookupPrivateOrigin(ctx context.Context, token [32]byte, revision uint64,
) (PrivateOriginRoute, bool) {
	if ctx.Err() != nil {
		return PrivateOriginRoute{}, false
	}
	journal.mu.Lock()
	defer journal.mu.Unlock()
	// A failed read leaves the last loaded version active. Withdrawal and
	// route adoption both require an independently observed generation.
	_ = journal.refresh()
	route, found := journal.routes[privateOriginPublication{token: token, revision: revision}]
	return route, found
}

func (journal *PrivateOriginJournal) refresh() error {
	info, err := journal.root.Lstat(privateOriginManifestFile)
	if err != nil {
		return conflict("private origin activation manifest is unavailable")
	}
	if journal.file != nil && os.SameFile(info, journal.file) {
		return nil
	}
	raw, found, err := (&stateDirectory{root: journal.root}).read(privateOriginManifestFile, maximumStateBytes)
	if err != nil {
		return err
	}
	if !found {
		return conflict("private origin activation manifest is unavailable")
	}
	defer clear(raw)
	if bytes.Equal(raw, []byte(privateOriginNeutralManifest)) && journal.file == nil {
		journal.file = info
		return nil
	}
	manifest, err := jcs.Decode[PrivateOriginManifest](raw)
	if err != nil || manifest.Generation <= journal.generation {
		return conflict("private origin activation manifest is invalid or stale")
	}
	routes, err := privateOriginManifestRoutes(manifest)
	if err != nil {
		return err
	}
	journal.file, journal.generation, journal.routes = info, manifest.Generation, routes
	return nil
}

// PublishPrivateOriginManifest performs one guarded atomic activation. The
// caller must hold native authority for the observed Host and exact routes.
func PublishPrivateOriginManifest(ctx context.Context, stateRoot string, previous uint64,
	manifest PrivateOriginManifest,
) error {
	if previous == ^uint64(0) || manifest.Generation != previous+1 {
		return conflict("private origin manifest must advance by one generation")
	}
	if _, err := privateOriginManifestRoutes(manifest); err != nil {
		return err
	}
	encoded, err := json.Marshal(manifest)
	if err != nil {
		return err
	}
	defer clear(encoded)
	raw, err := jcs.Canonicalize(encoded)
	if err != nil || len(raw) > maximumStateBytes {
		return conflict("private origin manifest exceeds its storage bound")
	}
	defer clear(raw)
	directory, err := (&Store{stateRoot: stateRoot}).open(ctx)
	if err != nil {
		return err
	}
	defer directory.close()
	current, found, err := directory.read(privateOriginManifestFile, maximumStateBytes)
	if err != nil {
		return err
	}
	defer clear(current)
	if found {
		if bytes.Equal(current, raw) {
			return directory.file.Sync()
		}
		loaded, err := jcs.Decode[PrivateOriginManifest](current)
		if err != nil || loaded.Generation != previous || previous == 0 {
			return conflict("private origin activation manifest changed before publication")
		}
	} else if previous != 0 {
		return conflict("private origin activation manifest is unavailable")
	}
	return directory.replace(privateOriginManifestFile, raw)
}

func privateOriginManifestRoutes(
	manifest PrivateOriginManifest,
) (map[privateOriginPublication]PrivateOriginRoute, error) {
	if manifest.Generation == 0 || len(manifest.Routes) > maxPrivateOriginRoutes {
		return nil, conflict("private origin manifest has invalid metadata")
	}
	routes := make(map[privateOriginPublication]PrivateOriginRoute, len(manifest.Routes))
	for _, route := range manifest.Routes {
		if route.Revision == 0 || route.Token == [32]byte{} || !validHostname(route.Host) ||
			!validPrivateOriginPath(
				strings.TrimSuffix(route.Path, "*"),
			) || ids.Validate(ids.KindDeployment, route.ReleaseID) != nil ||
			!validRuntimeID(route.ProxyDigest) || !validPrivateOrigin(route.Workload) {
			return nil, conflict("private origin manifest contains an invalid publication")
		}
		key := privateOriginPublication{token: route.Token, revision: route.Revision}
		if _, found := routes[key]; found {
			return nil, conflict("private origin manifest repeats a publication")
		}
		routes[key] = route
	}
	return routes, nil
}
