package networkreservations

import (
	"maps"
	"net/netip"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ipam"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const EnvironmentPoolRegistryKey = "/v1/indexes/environments/by-network-pool/global/-"

// EnvironmentPoolRegistry is the CAS-protected uniqueness index for durable
// Environment pools and temporary PostgreSQL replication bridges.
type EnvironmentPoolRegistry struct {
	Reservations        map[string]string                         `json:"reservations"`
	PostgresReplication map[string]PostgresReplicationReservation `json:"postgres_replication,omitempty"`
}

func (registry EnvironmentPoolRegistry) Reserve(
	root netip.Prefix,
	environmentID string,
	value string,
) (EnvironmentPoolRegistry, string, error) {
	if err := ids.Validate(ids.KindEnvironment, environmentID); err != nil {
		return EnvironmentPoolRegistry{}, "", errs.New(errs.KindValidationFailed, "environment pool owner is invalid")
	}
	candidate, err := ipam.ParseIPv4Prefix(value)
	if err != nil || candidate.String() != value {
		return EnvironmentPoolRegistry{}, "", errs.New(
			errs.KindValidationFailed,
			"environment network_pool must be a canonical IPv4 CIDR",
		)
	}
	reserved, err := registry.prefixes("")
	if err != nil {
		return EnvironmentPoolRegistry{}, "", err
	}
	if err := ipam.ValidateChild(root, candidate, reserved); err != nil {
		return EnvironmentPoolRegistry{}, "", err
	}
	next := EnvironmentPoolRegistry{Reservations: make(map[string]string, len(registry.Reservations)+1),
		PostgresReplication: maps.Clone(registry.PostgresReplication)}
	for id, pool := range registry.Reservations {
		next.Reservations[id] = pool
	}
	next.Reservations[environmentID] = candidate.String()
	return next, candidate.String(), nil
}

// Replace validates and replaces one existing Environment allocation without
// considering that Environment's current allocation as an overlap.
func (registry EnvironmentPoolRegistry) Replace(
	root netip.Prefix,
	environmentID string,
	current string,
	value string,
) (EnvironmentPoolRegistry, string, error) {
	if err := ids.Validate(ids.KindEnvironment, environmentID); err != nil {
		return EnvironmentPoolRegistry{}, "", errs.New(errs.KindValidationFailed, "environment pool owner is invalid")
	}
	if registry.Reservations[environmentID] != current {
		return EnvironmentPoolRegistry{}, "", errs.New(
			errs.KindStateConflict,
			"Environment pool reservation does not match its owner",
		)
	}
	candidate, err := ipam.ParseIPv4Prefix(value)
	if err != nil || candidate.String() != value {
		return EnvironmentPoolRegistry{}, "", errs.New(
			errs.KindValidationFailed,
			"environment network_pool must be a canonical IPv4 CIDR",
		)
	}
	reserved, err := registry.prefixes(environmentID)
	if err != nil {
		return EnvironmentPoolRegistry{}, "", err
	}
	if err := ipam.ValidateChild(root, candidate, reserved); err != nil {
		return EnvironmentPoolRegistry{}, "", err
	}
	next := EnvironmentPoolRegistry{Reservations: make(map[string]string, len(registry.Reservations)),
		PostgresReplication: maps.Clone(registry.PostgresReplication)}
	for id, pool := range registry.Reservations {
		next.Reservations[id] = pool
	}
	next.Reservations[environmentID] = candidate.String()
	return next, candidate.String(), nil
}

func (registry EnvironmentPoolRegistry) Release(
	environmentID string,
	value string,
) (EnvironmentPoolRegistry, error) {
	current, found := registry.Reservations[environmentID]
	if !found || current != value {
		return EnvironmentPoolRegistry{}, errs.New(
			errs.KindStateConflict,
			"Environment pool reservation does not match its owner",
		)
	}
	next := EnvironmentPoolRegistry{
		Reservations:        maps.Clone(registry.Reservations),
		PostgresReplication: maps.Clone(registry.PostgresReplication),
	}
	delete(next.Reservations, environmentID)
	return next, nil
}

func (registry EnvironmentPoolRegistry) prefixes(excludeEnvironmentID string) ([]netip.Prefix, error) {
	reserved := make([]netip.Prefix, 0, len(registry.Reservations)+len(registry.PostgresReplication))
	for environmentID, value := range registry.Reservations {
		if err := ids.Validate(ids.KindEnvironment, environmentID); err != nil {
			return nil, CorruptEnvironmentPoolRegistry()
		}
		pool, err := ipam.ParseIPv4Prefix(value)
		if err != nil || pool.String() != value {
			return nil, CorruptEnvironmentPoolRegistry()
		}
		if environmentID != excludeEnvironmentID {
			reserved = append(reserved, pool)
		}
	}
	owners := make(map[string]bool, len(registry.PostgresReplication))
	for networkID, reservation := range registry.PostgresReplication {
		prefix, valid := reservation.prefix(networkID)
		if !valid || owners[reservation.WorkID] {
			return nil, CorruptEnvironmentPoolRegistry()
		}
		owners[reservation.WorkID] = true
		reserved = append(reserved, prefix)
	}
	return reserved, nil
}

func ValidateEnvironmentPoolRegistry(registry EnvironmentPoolRegistry) error {
	reserved, err := registry.prefixes("")
	if err != nil {
		return err
	}
	root := netip.MustParsePrefix("0.0.0.0/0")
	for index, pool := range reserved {
		if ipam.ValidateChild(root, pool, reserved[:index]) != nil {
			return CorruptEnvironmentPoolRegistry()
		}
	}
	return nil
}

func CorruptEnvironmentPoolRegistry() error {
	return errs.New(errs.KindInternal, "Environment pool registry is corrupt")
}
