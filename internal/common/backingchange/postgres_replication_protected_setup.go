package backingchange

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

const PostgresReplicationProtectedSourceInstallWindow = 30 * time.Second

// PostgresReplicationProtectedMaterials identifies inspected configuration and
// public certificate proofs. The private key remains with the Host custodian.
type PostgresReplicationProtectedMaterials struct {
	SourceConfig  workexecution.Input                   `json:"source_config"`
	StandbyConfig workexecution.Input                   `json:"standby_config"`
	SourceFiles   PostgresReplicationSourceFileManifest `json:"source_files"`
	TLS           PostgresReplicationTLSProof           `json:"tls"`
	ObservedAt    time.Time                             `json:"observed_at"`
}

// PostgresReplicationSourceFileManifest contains commitments to the exact
// original and proposed files. Recovery does not need the credentials in them.
type PostgresReplicationSourceFileManifest struct {
	PriorHBA  string    `json:"prior_hba"`
	PriorAuto string    `json:"prior_auto"`
	NextHBA   string    `json:"next_hba"`
	NextAuto  string    `json:"next_auto"`
	TLSFiles  [3]string `json:"tls_files"`
}

func (manifest PostgresReplicationSourceFileManifest) Validate() error {
	if !validFenceDigest(manifest.PriorHBA) || !validFenceDigest(manifest.PriorAuto) ||
		!validFenceDigest(manifest.NextHBA) || !validFenceDigest(manifest.NextAuto) ||
		manifest.PriorHBA == manifest.NextHBA || manifest.PriorAuto == manifest.NextAuto {
		return invalidPostgresReplication()
	}
	for _, digest := range manifest.TLSFiles {
		if !validFenceDigest(digest) {
			return invalidPostgresReplication()
		}
	}
	return nil
}

type PostgresReplicationProtectedSourceInstallRequest struct {
	MaterialRevision int64               `json:"material_revision"`
	MaterialEvidence workexecution.Input `json:"material_evidence"`
}

type PostgresReplicationProtectedSourceInstallGrant struct {
	Revision         int64               `json:"revision"`
	MaterialRevision int64               `json:"material_revision"`
	MaterialEvidence workexecution.Input `json:"material_evidence"`
	SourceConfig     workexecution.Input `json:"source_config"`
	AdmittedAt       time.Time           `json:"admitted_at"`
	ExpiresAt        time.Time           `json:"expires_at"`
	Replay           bool                `json:"replay"`
}

type PostgresReplicationProtectedSourceObservation struct {
	AdmissionRevision int64                                  `json:"admission_revision"`
	SourceConfig      workexecution.Input                    `json:"source_config"`
	MaterialEvidence  workexecution.Input                    `json:"material_evidence"`
	Role              string                                 `json:"role"`
	RoleOID           uint32                                 `json:"role_oid,omitempty"`
	Source            postgres16protocol.ReplicationIdentity `json:"source"`
	InstalledAt       time.Time                              `json:"installed_at"`
	ConfigLoadedAt    time.Time                              `json:"config_loaded_at"`
	ObservedAt        time.Time                              `json:"observed_at"`
}
