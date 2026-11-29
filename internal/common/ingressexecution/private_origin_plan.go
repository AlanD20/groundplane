package ingressexecution

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/netip"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/dnsname"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/jcs"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const MaximumPrivateOriginBytes = 256 << 10
const MaximumPrivateOriginRoutes = 256

// PrivateOriginPlan seals one additive publication at the selected Host.
// Enrollment supplies the public listener and certificate pin. The Host owns
// the corresponding private key, trust files and managed runtime.
type PrivateOriginPlan struct {
	HostID            string                 `json:"host_id"`
	TaskID            string                 `json:"task_id"`
	EnvironmentID     string                 `json:"environment_id"`
	ServiceID         string                 `json:"service_id"`
	ReleaseID         string                 `json:"release_id"`
	Previous          PrivateEdgeObservation `json:"previous"`
	PreviousRuntimeID string                 `json:"previous_runtime_id,omitempty"`
	Manifest          PrivateOriginManifest  `json:"manifest"`
	OriginAddress     netip.AddrPort         `json:"origin_address"`
	OriginName        string                 `json:"origin_name"`
	OriginSPKI        [32]byte               `json:"origin_spki"`
	Added             PrivateOriginRoute     `json:"added"`
}

type PrivateOriginManifest struct {
	Generation uint64               `json:"generation"`
	Routes     []PrivateOriginRoute `json:"routes"`
}

func (plan PrivateOriginPlan) Validate() error {
	if ids.Validate(ids.KindHost, plan.HostID) != nil || ids.Validate(ids.KindTask, plan.TaskID) != nil ||
		ids.Validate(ids.KindEnvironment, plan.EnvironmentID) != nil ||
		ids.Validate(
			ids.KindService,
			plan.ServiceID,
		) != nil || ids.Validate(ids.KindDeployment, plan.ReleaseID) != nil ||
		!plan.Previous.Valid() || !originRuntimeMatchesGeneration(plan.PreviousRuntimeID, plan.Previous.Generation) ||
		plan.Manifest.Generation != plan.Previous.Generation+1 ||
		plan.Previous.Generation == 0 && len(plan.Manifest.Routes) != 1 ||
		!privateSocket(plan.OriginAddress) || plan.OriginAddress.Port() != PrivateRelayPort ||
		!dnsname.Valid(plan.OriginName) || plan.OriginSPKI == [32]byte{} ||
		!plan.Added.Serving || plan.Added.ReleaseID != plan.ReleaseID ||
		plan.Added.Workload == plan.OriginAddress ||
		!slices.Contains(plan.Manifest.Routes, plan.Added) {
		return invalidPrivateOrigin()
	}
	raw, err := plan.Manifest.CanonicalBytes()
	clear(raw)
	return err
}

func (plan PrivateOriginPlan) SHA256() (string, error) {
	if err := plan.Validate(); err != nil {
		return "", err
	}
	raw, err := json.Marshal(plan)
	if err != nil {
		return "", errs.Wrap(errs.KindInternal, err)
	}
	defer clear(raw)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

func ValidatePrivateOriginAssignment(attempt workexecution.Attempt, plan PrivateOriginPlan) error {
	if err := attempt.Validate(); err != nil {
		return err
	}
	digest, err := plan.SHA256()
	if err != nil {
		return err
	}
	if attempt.Executor.Executor != workexecution.Agent || attempt.Executor.HostID != plan.HostID ||
		attempt.TaskID != plan.TaskID || attempt.Input.SHA256 != digest {
		return errs.New(
			errs.KindStateConflict,
			"private origin assignment differs from its authenticated input",
		)
	}
	return nil
}

func (manifest PrivateOriginManifest) CanonicalBytes() ([]byte, error) {
	if manifest.Generation == 0 || manifest.Generation > maximumExactGeneration ||
		len(manifest.Routes) > MaximumPrivateOriginRoutes {
		return nil, invalidPrivateOrigin()
	}
	type publication struct {
		token    [32]byte
		revision uint64
	}
	seen := make(map[publication]struct{}, len(manifest.Routes))
	for _, route := range manifest.Routes {
		key := publication{token: route.Token, revision: route.Revision}
		if _, duplicate := seen[key]; duplicate || !route.valid() {
			return nil, invalidPrivateOrigin()
		}
		seen[key] = struct{}{}
	}
	raw, err := json.Marshal(manifest)
	if err != nil {
		return nil, errs.Wrap(errs.KindInternal, err)
	}
	defer clear(raw)
	canonical, err := jcs.Canonicalize(raw)
	if err != nil || len(canonical) > MaximumPrivateOriginBytes {
		clear(canonical)
		return nil, invalidPrivateOrigin()
	}
	return canonical, nil
}

func (manifest PrivateOriginManifest) Observation() (PrivateEdgeObservation, error) {
	raw, err := manifest.CanonicalBytes()
	if err != nil {
		return PrivateEdgeObservation{}, err
	}
	defer clear(raw)
	sum := sha256.Sum256(raw)
	return PrivateEdgeObservation{
		Generation: manifest.Generation,
		Digest:     "sha256:" + hex.EncodeToString(sum[:]),
	}, nil
}

// PrivateOriginReport attests durable staging and runtime ownership. The
// separate edge challenge proves whether this publication actually serves.
type PrivateOriginReport struct {
	Result      Result                  `json:"result"`
	Observation *PrivateEdgeObservation `json:"observation,omitempty"`
	RuntimeID   string                  `json:"runtime_id,omitempty"`
}

func (report PrivateOriginReport) Validate() error {
	switch report.Result {
	case Applied, Restored:
		if report.Observation != nil && report.Observation.Valid() &&
			originRuntimeMatchesGeneration(report.RuntimeID, report.Observation.Generation) &&
			(report.Result == Restored || report.Observation.Generation > 0) {
			return nil
		}
	case Uncertain:
		if report.Observation == nil && report.RuntimeID == "" {
			return nil
		}
	}
	return invalidPrivateOrigin()
}

func (report PrivateOriginReport) ValidateFor(plan PrivateOriginPlan) error {
	if err := report.Validate(); err != nil || report.Result == Uncertain {
		return err
	}
	if report.Result == Restored {
		if *report.Observation == plan.Previous && report.RuntimeID == plan.PreviousRuntimeID {
			return nil
		}
		return invalidPrivateOrigin()
	}
	observed, err := plan.Manifest.Observation()
	if err != nil {
		return err
	}
	if *report.Observation != observed ||
		plan.PreviousRuntimeID != "" && report.RuntimeID != plan.PreviousRuntimeID {
		return invalidPrivateOrigin()
	}
	return nil
}

func originRuntimeMatchesGeneration(runtimeID string, generation uint64) bool {
	if generation == 0 {
		return runtimeID == ""
	}
	return len(runtimeID) == 64 && validHex(runtimeID)
}

func invalidPrivateOrigin() error {
	return errs.New(
		errs.KindValidationFailed,
		"private origin publication differs from its captured authority",
	)
}
