// Package instancestage owns the private host tree shared by an Agent and one
// database instance backup tool. A named local volume exposes only the payload.
package instancestage

import (
	"path/filepath"
	"strconv"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/agentprotocol"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const stageDirectory = "instance-stages"
const postgresRestoreStageDirectory = ".gp-postgres-restore-stages"
const payloadDirectory = "payload"

type Engine string

const (
	Postgres Engine = "postgres"
	MySQL    Engine = "mysql"
)

type Spec struct {
	TaskID          string
	AttemptID       string
	Engine          Engine
	PostgresRestore PostgresRestoreTarget
}

// PostgresRestoreTarget binds a restore stage to the same Environment mount
// as its future managed volume. VolumeRoot comes from the local Agent policy.
type PostgresRestoreTarget struct {
	VolumeRoot string
	VolumeDir  string
}

func (spec Spec) Validate() error {
	if ids.Validate(ids.KindTask, spec.TaskID) != nil || ids.Validate(ids.KindAttempt, spec.AttemptID) != nil ||
		(spec.Engine != Postgres && spec.Engine != MySQL) {
		return errs.New(errs.KindValidationFailed, "invalid database instance staging authority")
	}
	if spec.PostgresRestore != (PostgresRestoreTarget{}) {
		scope, err := environmentpath.Parse(spec.PostgresRestore.VolumeRoot, spec.PostgresRestore.VolumeDir)
		if err != nil || spec.Engine != Postgres || scope.ProjectKind != environmentpath.ProjectKindBacking {
			return errs.New(
				errs.KindValidationFailed,
				"PostgreSQL restore staging requires its authorized Backing Service volume directory",
			)
		}
	}
	return nil
}

func (spec Spec) VolumeName() string {
	if spec.Engine == Postgres {
		return "gp-pg-instance-" + strings.ToLower(spec.AttemptID)
	}
	return "gp-mysql-instance-" + strings.ToLower(spec.AttemptID)
}

// Volume is the non-secret Docker volume inspection used by native adapters.
type Volume struct {
	Name    string
	Driver  string
	Scope   string
	Options map[string]string
	Labels  map[string]string
}

type identity struct {
	Device uint64
	Inode  uint64
}

func expectedVolume(statePath string, spec Spec, payload identity) Volume {
	labels := map[string]string{
		"com.groundplane.managed":                 "true",
		"com.groundplane.kind":                    "database-instance-stage",
		"com.groundplane.backup-instance.task":    spec.TaskID,
		"com.groundplane.backup-instance.attempt": spec.AttemptID,
		"com.groundplane.backup-instance.engine":  string(spec.Engine),
		"com.groundplane.backup-instance.device":  strconv.FormatUint(payload.Device, 10),
		"com.groundplane.backup-instance.inode":   strconv.FormatUint(payload.Inode, 10),
	}
	if spec.Engine == Postgres {
		labels["com.groundplane.pg-instance-backup.attempt"] = spec.AttemptID
	} else {
		labels["com.groundplane.mysql-instance-backup-task"] = spec.TaskID
	}
	parent, namespace := statePath, stageDirectory
	if spec.PostgresRestore != (PostgresRestoreTarget{}) {
		parent, namespace = spec.PostgresRestore.VolumeDir, postgresRestoreStageDirectory
	}
	return Volume{
		Name: spec.VolumeName(), Driver: "local", Scope: "local",
		Options: map[string]string{
			"type": "none", "o": "bind", "device": filepath.Join(parent, namespace, spec.AttemptID, payloadDirectory),
		},
		Labels: labels,
	}
}

const statePath = agentprotocol.StatePath
