package backingendpoint

import (
	"bytes"
	"crypto/sha256"
	"math"
	"net/netip"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/serviceproxy"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// ManagedRoute identifies one published target behind the stable endpoint.
type ManagedRoute struct {
	ReleaseID  string     `json:"release_id"`
	Generation uint64     `json:"generation"`
	Upstream   netip.Addr `json:"upstream"`
}

// ManagedTransition changes only the database upstream, leaving the consumer
// alias, proxy identity and TCP port in place. A rollback is a separate
// transition at the next generation, with the retained runtime as its target.
type ManagedTransition struct {
	ServiceID string       `json:"service_id"`
	Port      uint16       `json:"port"`
	Before    ManagedRoute `json:"before"`
	After     ManagedRoute `json:"after"`
}

type SealedManagedTransition struct {
	before      managedManifest
	after       managedManifest
	beforeRoute ManagedRoute
	afterRoute  ManagedRoute
}

type managedManifest struct {
	manifest []byte
	source   serviceproxy.RuntimeSource
	digest   [sha256.Size]byte
}

// ManagedObservation separates what is serving from the exact Docker restart
// files. A zero active generation can occur during CDS warming. Unknown
// restart or publication bytes cannot be used to admit another effect.
type ManagedObservation struct {
	ActiveGeneration  uint64 `json:"active_generation"`
	RestartGeneration uint64 `json:"restart_generation"`
	SavedGeneration   uint64 `json:"saved_generation"`
}

func (observation ManagedObservation) Converged(generation uint64) bool {
	return generation > 0 && observation.ActiveGeneration == generation &&
		observation.RestartGeneration == generation && observation.SavedGeneration == generation
}

func (transition ManagedTransition) Seal() (SealedManagedTransition, error) {
	if ids.Validate(ids.KindService, transition.ServiceID) != nil || transition.Before.Generation == 0 ||
		transition.Before.Generation == math.MaxUint64 || transition.After.Generation != transition.Before.Generation+1 ||
		transition.Before.ReleaseID == transition.After.ReleaseID || transition.Before.Upstream == transition.After.Upstream {
		return SealedManagedTransition{}, errs.New(
			errs.KindValidationFailed,
			"managed database endpoint requires distinct targets and consecutive generations",
		)
	}
	before, err := sealManagedManifest(transition.Before, transition.Port)
	if err != nil {
		return SealedManagedTransition{}, err
	}
	after, err := sealManagedManifest(transition.After, transition.Port)
	if err != nil {
		return SealedManagedTransition{}, err
	}
	if !bytes.Equal(before.source.Bootstrap, after.source.Bootstrap) {
		return SealedManagedTransition{}, errs.New(
			errs.KindValidationFailed,
			"managed database endpoint listener changed during in-place cutover",
		)
	}
	return SealedManagedTransition{
		before:      before,
		after:       after,
		beforeRoute: transition.Before,
		afterRoute:  transition.After,
	}, nil
}

func sealManagedManifest(route ManagedRoute, port uint16) (managedManifest, error) {
	manifest, err := RenderManagedProxy(route.ReleaseID, route.Generation, port, route.Upstream)
	if err != nil {
		return managedManifest{}, err
	}
	source, err := serviceproxy.PrepareRuntimeSource(serviceproxy.Envoy, manifest)
	if err != nil {
		return managedManifest{}, err
	}
	return managedManifest{manifest: manifest, source: source, digest: sha256.Sum256(manifest)}, nil
}

func (sealed SealedManagedTransition) PrepareActivation() (serviceproxy.Activation, error) {
	return serviceproxy.PrepareManagedEnvoyActivation(sealed.before.source, sealed.after.source)
}

func (sealed SealedManagedTransition) AfterDigest() [sha256.Size]byte { return sealed.after.digest }

func (sealed SealedManagedTransition) BeforeDigest() [sha256.Size]byte { return sealed.before.digest }

// Observe verifies the readback produced by serviceproxy.EnvoyObservation.
// It handles re-observation between the routing and CDS file renames without
// conflating either of those files with what Envoy actually serves.
func (sealed SealedManagedTransition) Observe(value []byte) (ManagedObservation, error) {
	if len(value) == 0 || len(value) > serviceproxy.MaximumObservationBytes || sealed.beforeRoute.Generation == 0 {
		return ManagedObservation{}, errs.New(
			errs.KindStateConflict,
			"managed endpoint readback is missing or oversized",
		)
	}
	parts := bytes.SplitN(value, []byte{'\n'}, 4)
	if len(parts) != 4 || !bytes.Equal(parts[1], sealed.before.source.Bootstrap) {
		return ManagedObservation{}, errs.New(errs.KindStateConflict, "managed endpoint restart bootstrap changed")
	}
	observation := ManagedObservation{
		RestartGeneration: sealed.knownGeneration(
			parts[2],
			sealed.before.source.Discovery,
			sealed.after.source.Discovery,
		),
		SavedGeneration: sealed.knownGeneration(parts[0], sealed.before.manifest, sealed.after.manifest),
	}
	if observation.RestartGeneration == 0 || observation.SavedGeneration == 0 {
		return ManagedObservation{}, errs.New(
			errs.KindStateConflict,
			"managed endpoint readback differs from both captured generations",
		)
	}
	for _, candidate := range []struct {
		manifest   managedManifest
		generation uint64
	}{
		{sealed.before, sealed.beforeRoute.Generation},
		{sealed.after, sealed.afterRoute.Generation},
	} {
		// Restart authority comes from the actual files above. Present a sealed
		// file tuple here solely to compare the same live admin dump with each
		// allowed target without treating a mixed restart as live evidence.
		live := bytes.Join(
			[][]byte{
				candidate.manifest.manifest,
				candidate.manifest.source.Bootstrap,
				candidate.manifest.source.Discovery,
				parts[3],
			},
			[]byte{'\n'},
		)
		proven, err := serviceproxy.VerifyEnvoyObservation(live, candidate.manifest.digest[:])
		if err != nil {
			return ManagedObservation{}, err
		}
		if proven {
			observation.ActiveGeneration = candidate.generation
			break
		}
	}
	return observation, nil
}

func (sealed SealedManagedTransition) knownGeneration(value, before, after []byte) uint64 {
	if bytes.Equal(value, before) {
		return sealed.beforeRoute.Generation
	}
	if bytes.Equal(value, after) {
		return sealed.afterRoute.Generation
	}
	return 0
}
