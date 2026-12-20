package backingchange

import (
	"encoding/hex"
	"net/netip"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ipam"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type ManagedPostgresCandidateAddressObservation struct {
	ProxyContainerID string       `json:"proxy_container_id"`
	ProxyStartedAt   time.Time    `json:"proxy_started_at"`
	UpstreamDockerID string       `json:"upstream_docker_id"`
	UpstreamSubnet   netip.Prefix `json:"upstream_subnet"`
	CandidateIP      netip.Addr   `json:"candidate_ip"`
	ServingEpoch     uint64       `json:"serving_epoch"`
	ConfigSHA256     string       `json:"config_sha256"`
	ObservedAt       time.Time    `json:"observed_at"`
}

// ValidateManagedPostgresCandidateAddress binds the read-only Agent sample
// to the approved, still-serving Envoy epoch and exact candidate assignment.
func ValidateManagedPostgresCandidateAddress(plan Plan, authority ManagedEndpointAuthority,
	observation ManagedPostgresCandidateAddressObservation,
) error {
	if plan.Mode != Managed || !plan.Operation.ReplacesFromRecoveryPoint() ||
		(plan.PriorRuntime == nil) == (plan.PriorAbsence == nil) || plan.PriorAbsence != nil && plan.Operation != RestoreInstance ||
		authority.Transition.Port != ManagedPostgresPort || observation.ProxyContainerID != authority.Proxy.ContainerID ||
		!observation.ProxyStartedAt.Equal(
			authority.Proxy.StartedAt,
		) || observation.UpstreamDockerID != authority.UpstreamNetwork.DockerID ||
		observation.CandidateIP != authority.Transition.After.Upstream || observation.ServingEpoch != plan.EndpointEpoch ||
		!observation.UpstreamSubnet.IsValid() || observation.UpstreamSubnet != observation.UpstreamSubnet.Masked() ||
		!observation.UpstreamSubnet.Addr().Is4() || !observation.UpstreamSubnet.Addr().IsPrivate() ||
		ipam.ValidateUsableIPv4(observation.UpstreamSubnet, observation.CandidateIP) != nil ||
		ipam.ValidateUsableIPv4(observation.UpstreamSubnet, authority.Transition.Before.Upstream) != nil ||
		!managedPostgresInstant(observation.ObservedAt) ||
		observation.ObservedAt.Before(observation.ProxyStartedAt) {
		return invalidManagedPostgresCandidateAddress()
	}
	if _, err := authority.Reference(plan); err != nil {
		return err
	}
	transition, err := authority.Transition.Seal()
	if err != nil {
		return err
	}
	digest := transition.BeforeDigest()
	if observation.ConfigSHA256 != hex.EncodeToString(digest[:]) {
		return invalidManagedPostgresCandidateAddress()
	}
	return nil
}

// ManagedPostgresDormantCandidatePreflight supplies fresh native placement
// and the adopted candidate inode. The Controller separately proves that the
// same inode belongs to its durable verified recovery and clean shutdown.
type ManagedPostgresDormantCandidatePreflight struct {
	Plan      workexecution.Input                        `json:"plan"`
	Authority workexecution.Input                        `json:"authority"`
	Storage   PostgresStorageIdentity                    `json:"storage"`
	Address   ManagedPostgresCandidateAddressObservation `json:"address"`
}

// ManagedPostgresDormantAdmission is the committed authority for one dormant
// candidate placement. A replay authorizes inspection of that placement.
type ManagedPostgresDormantAdmission struct {
	Effect           Effect
	AuthorityInput   workexecution.Input
	Preflight        ManagedPostgresDormantCandidatePreflight
	GrantRevision    int64
	RecoveryRevision int64
	ShutdownRevision int64
	TransferRevision int64
	Revision         int64
	AdmittedAt       time.Time
	Replay           bool
	Absent           bool
}

func invalidManagedPostgresCandidateAddress() error {
	return errs.New(
		errs.KindStateConflict,
		"Managed PostgreSQL requires its approved live proxy route and vacant candidate address",
	)
}
