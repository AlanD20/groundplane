package backingchange

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"
	"unicode/utf8"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/jcs"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type Operation string

const (
	RestoreDatabase     Operation = "restore_database"
	ReplaceWithDatabase Operation = "replace_with_database"
	RestoreInstance     Operation = "restore_instance"
	ChangeRuntime       Operation = "change_runtime"
)

// ReplacesFromRecoveryPoint identifies changes that use a historical recovery
// point to build a separate primary under the same Backing Service.
func (operation Operation) ReplacesFromRecoveryPoint() bool {
	return operation == RestoreInstance || operation == ReplaceWithDatabase
}

type ConnectionMode string

const (
	Direct  ConnectionMode = "direct"
	Managed ConnectionMode = "managed"
)

// The approved plan hashes RFC 8785 JSON, whose numbers use binary64. Both
// endpoint generations must remain exact integers in that representation.
const maxExactEndpointEpoch = 1<<53 - 1

// Plan binds mutable inputs by immutable reference. The prior runtime reference
// includes its image and applied configuration. The candidate input includes
// approved runtime settings and execution authority. The restore artifact
// binds the whole-instance source. Consumers bind retained and excluded access.
type Plan struct {
	ID              string               `json:"id"`
	BackingProject  string               `json:"backing_project"`
	Environment     string               `json:"environment"`
	Service         string               `json:"service"`
	Operation       Operation            `json:"operation"`
	Mode            ConnectionMode       `json:"mode"`
	Maintenance     bool                 `json:"maintenance"`
	RecoveryPoint   string               `json:"recovery_point,omitempty"`
	RestoreArtifact *workexecution.Input `json:"restore_artifact,omitempty"`
	Database        string               `json:"database,omitempty"`
	PriorRuntime    *workexecution.Input `json:"prior_runtime,omitempty"`
	PriorAbsence    *workexecution.Input `json:"prior_absence,omitempty"`
	PriorVolume     string               `json:"prior_volume,omitempty"`
	CandidateInput  workexecution.Input  `json:"candidate_input"`
	CandidateVolume string               `json:"candidate_volume"`
	Consumers       workexecution.Input  `json:"consumers"`
	EndpointEpoch   uint64               `json:"endpoint_epoch,omitempty"`
}

func (plan Plan) Validate() error {
	if ids.Validate(ids.KindPlan, plan.ID) != nil || ids.Validate(ids.KindProject, plan.BackingProject) != nil ||
		ids.Validate(
			ids.KindEnvironment,
			plan.Environment,
		) != nil || ids.Validate(ids.KindService, plan.Service) != nil ||
		ids.Validate(ids.KindVolume, plan.CandidateVolume) != nil || plan.CandidateInput.Validate() != nil ||
		plan.Consumers.Validate() != nil {
		return errs.New(errs.KindValidationFailed, "database change plan scope or candidate input is invalid")
	}
	if plan.PriorVolume != "" && (ids.Validate(ids.KindVolume, plan.PriorVolume) != nil ||
		plan.PriorVolume == plan.CandidateVolume) {
		return errs.New(errs.KindValidationFailed, "replacement requires a separate data volume")
	}
	if plan.Operation == RestoreInstance || plan.Operation == ReplaceWithDatabase {
		if plan.RestoreArtifact == nil || plan.RestoreArtifact.Validate() != nil ||
			plan.RestoreArtifact.ID == plan.CandidateInput.ID {
			return errs.New(
				errs.KindValidationFailed,
				"instance replacement requires a separately sealed restore artifact and runtime",
			)
		}
	} else if plan.RestoreArtifact != nil {
		return errs.New(errs.KindValidationFailed, "database operation has unexpected instance replacement artifact authority")
	}
	if plan.PriorRuntime == nil {
		if plan.Operation != RestoreInstance && plan.Operation != ReplaceWithDatabase {
			return errs.New(errs.KindValidationFailed, "database change requires a captured prior runtime")
		}
		if plan.PriorAbsence == nil || plan.PriorAbsence.Validate() != nil {
			return errs.New(
				errs.KindValidationFailed,
				"database restore requires verified evidence that the prior runtime is absent",
			)
		}
	} else if plan.PriorAbsence != nil || plan.PriorRuntime.Validate() != nil || plan.PriorVolume == "" {
		return errs.New(errs.KindValidationFailed, "database change requires the exact prior runtime and data volume")
	}
	switch plan.Mode {
	case Direct:
		if !plan.Maintenance || plan.EndpointEpoch != 0 {
			return errs.New(errs.KindValidationFailed, "direct database replacement requires a maintenance plan")
		}
	case Managed:
		if plan.EndpointEpoch == 0 || plan.EndpointEpoch >= maxExactEndpointEpoch {
			return errs.New(
				errs.KindValidationFailed,
				"managed database replacement requires a captured endpoint generation",
			)
		}
	default:
		return errs.New(errs.KindValidationFailed, "database connection mode is invalid")
	}
	switch plan.Operation {
	case RestoreDatabase, ReplaceWithDatabase:
		if plan.Database == "" || len(plan.Database) > 256 || !utf8.ValidString(plan.Database) ||
			strings.ContainsRune(plan.Database, 0) || ids.Validate(ids.KindRecoveryPoint, plan.RecoveryPoint) != nil {
			return errs.New(
				errs.KindValidationFailed,
				"database replacement requires an exact database and recovery point",
			)
		}
	case RestoreInstance:
		if plan.Database != "" || ids.Validate(ids.KindRecoveryPoint, plan.RecoveryPoint) != nil {
			return errs.New(
				errs.KindValidationFailed,
				"instance replacement requires an exact whole-instance recovery point",
			)
		}
	case ChangeRuntime:
		if plan.Database != "" || plan.RecoveryPoint != "" {
			return errs.New(errs.KindValidationFailed, "runtime change uses current data")
		}
	default:
		return errs.New(errs.KindValidationFailed, "database operation is invalid")
	}
	return nil
}

func (plan Plan) Reference() (workexecution.Input, error) {
	canonical, err := plan.Canonical()
	if err != nil {
		return workexecution.Input{}, err
	}
	digest := sha256.Sum256(canonical)
	return workexecution.Input{ID: plan.ID, SHA256: hex.EncodeToString(digest[:])}, nil
}

func (plan Plan) Canonical() ([]byte, error) {
	if err := plan.Validate(); err != nil {
		return nil, err
	}
	raw, err := json.Marshal(plan)
	if err != nil {
		return nil, errs.Wrap(errs.KindInternal, err)
	}
	canonical, err := jcs.Canonicalize(raw)
	if err != nil {
		return nil, err
	}
	return canonical, nil
}

func (plan Plan) NewCutover(approved workexecution.Input) (Cutover, error) {
	reference, err := plan.Reference()
	if err != nil {
		return Cutover{}, err
	}
	if reference != approved {
		return Cutover{}, errs.New(errs.KindStateConflict, "database change differs from the approved plan")
	}
	return Cutover{Plan: reference}, nil
}
