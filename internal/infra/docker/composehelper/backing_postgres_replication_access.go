package composehelper

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"net/netip"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type PostgresReplicationProtectedAccess struct {
	Scope               PostgresReplicationSlotInput
	SlotReceipt         backingchange.PostgresReplicationSlotReceipt
	SlotReceiptRevision int64
	AppliedRevision     int64
	SourceConfig        workexecution.Input
	InstalledAt         time.Time
	SourceAddress       netip.Addr
	StandbyAddress      netip.Addr
	SeedWorkerID        string
}

type PostgresReplicationAccessObservation struct {
	AppliedRevision int64
	SourceConfig    workexecution.Input
	Role            string
	RoleOID         uint32
	Source          postgres16protocol.ReplicationIdentity
	InstalledAt     time.Time
	ConfigLoadedAt  time.Time
	ObservedAt      time.Time
}

// ConfirmPostgresProtectedAccessFiles rereads the applied source HBA/TLS file
// authority and exact private sender network under the current native claim.
// The callback only proves identities and hashes and must never return keys.
type ConfirmPostgresProtectedAccessFiles func(context.Context, PostgresReplicationProtectedAccess) error

type PostgresStandbyAccessRecipe struct {
	Role                string
	SourceHBAPrefix     string
	StandbyPostgresConf string
	StandbyHBA          string
	StandbyIdent        string
	SHA256              string
}

// RenderPostgresStandbyAccessRecipe provides closed, secret-free content for
// the protected file owner. The CA, certificate and key are resolved locally
// through that owner and only their fixed paths appear here.
func RenderPostgresStandbyAccessRecipe(
	scope PostgresReplicationSlotInput,
	sourceAddress, standbyAddress netip.Addr,
) (PostgresStandbyAccessRecipe, error) {
	intent, err := scope.intent()
	if err != nil || !validPostgresReplicationAddresses(sourceAddress, standbyAddress) {
		return PostgresStandbyAccessRecipe{}, invalidReplicationProbe()
	}
	role := intent.Slot
	hba := "hostssl replication " + role + " " + standbyAddress.String() + "/32 cert\n" +
		"host replication " + role + " all reject\n" +
		"host all " + role + " all reject\n" +
		"local replication " + role + " reject\n" +
		"local all " + role + " reject\n"
	conn := "host=" + sourceAddress.String() + " port=5432 user=" + role + " connect_timeout=3 " +
		"sslmode=verify-full gssencmode=disable sslrootcert=" + privateStandbyAccess + "/source-ca.crt " +
		"sslcert=" + privateStandbyAccess + "/client.crt sslkey=" + privateStandbyAccess + "/client.key passfile=/dev/null"
	settings := "primary_conninfo = '" + conn + "'\n"
	standbyHBA := "local all postgres peer\nlocal replication postgres peer\n"
	digest := sha256.Sum256(
		[]byte("postgres16-standby-access-v1\x00" + hba + "\x00" + settings + "\x00" + standbyHBA + "\x00"),
	)
	return PostgresStandbyAccessRecipe{Role: role, SourceHBAPrefix: hba, StandbyPostgresConf: settings,
		StandbyHBA: standbyHBA, SHA256: hex.EncodeToString(digest[:])}, nil
}

// ObservePostgresReplicationProtectedAccess checks the exact role and the
// ordered on-disk HBA view on the running source. The later private standby
// probe must also positively observe an mTLS connection under this same role.
func ObservePostgresReplicationProtectedAccess(
	ctx context.Context,
	taskRunner runner.Runner,
	input PostgresReplicationProtectedAccess,
	confirm ConfirmPostgresProtectedAccessFiles,
) (result PostgresReplicationAccessObservation, resultErr error) {
	var zero PostgresReplicationAccessObservation
	intent, err := input.Scope.intent()
	if err != nil || ctx == nil || taskRunner == nil || confirm == nil || input.SlotReceipt.Intent != intent ||
		input.SlotReceipt.Source.Validate() != nil || input.SlotReceipt.GrantRevision <= 0 ||
		input.SlotReceiptRevision <= input.SlotReceipt.GrantRevision || input.AppliedRevision <= input.SlotReceiptRevision ||
		input.SourceConfig.Validate() != nil || input.InstalledAt.Before(input.SlotReceipt.ObservedAt) ||
		input.InstalledAt.After(
			time.Now(),
		) || !validPostgresReplicationAddresses(input.SourceAddress, input.StandbyAddress) {
		return zero, invalidReplicationProbe()
	}
	ctx, cancel := context.WithDeadline(ctx, input.Scope.Attempt.Deadline)
	defer cancel()
	ctx, limit := context.WithTimeout(ctx, 30*time.Second)
	defer limit()
	executor, err := backingfence.New(input.Scope.VolumeRoot)
	if err != nil {
		return zero, err
	}
	defer func() {
		if err := executor.Close(); err != nil {
			result = zero
			resultErr = errs.WrapJoined(errs.KindRequestFailed, resultErr, err)
		}
	}()
	verify := func(ctx context.Context) error {
		if err := attestPostgresSlotSourceWithSeed(ctx, taskRunner, input.Scope, executor.Inspect, input.SeedWorkerID); err != nil {
			return err
		}
		return confirm(ctx, input)
	}
	return readPostgresProtectedSourceAccess(ctx, taskRunner, input, intent.Slot, verify)
}

func validPostgresReplicationAddresses(source, standby netip.Addr) bool {
	return source.Is4() && source.IsGlobalUnicast() && standby.Is4() && standby.IsGlobalUnicast() && source != standby
}
