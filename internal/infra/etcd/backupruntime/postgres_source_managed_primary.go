package backupruntime

import (
	"encoding/base64"

	"github.com/AlanD20/groundplane/internal/common/adapterprocedure"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

const maximumPostgresSourcePrimaryBytes = 1024

// BindManagedPostgresPrimary captures optional physical authority without
// changing the logical Backing Service or Attach in the snapshot.
func (snapshot *BackupPostgresSourceSnapshot) BindManagedPostgresPrimary(
	primary *agentpb.ManagedPostgresCommandPrimary,
	revision int64,
) error {
	if primary == nil && revision == 0 {
		snapshot.ManagedPrimary, snapshot.ManagedPrimaryRevision = "", 0
		return nil
	}
	if revision <= 0 || !snapshot.validManagedCommandPrimary(primary) {
		return invalidPostgresSourcePrimary()
	}
	encoded, err := encodePostgresSourcePrimary(primary)
	if err != nil {
		return err
	}
	snapshot.ManagedPrimary, snapshot.ManagedPrimaryRevision = encoded, revision
	return nil
}

// ManagedCommandPrimary opens only the canonical primary of the captured
// installation revision. A valid Direct source carries neither field.
func (snapshot BackupPostgresSourceSnapshot) ManagedCommandPrimary() (*agentpb.ManagedPostgresCommandPrimary, error) {
	if snapshot.ManagedPrimaryRevision == 0 && snapshot.ManagedPrimary == "" {
		return nil, nil
	}
	if snapshot.ManagedPrimaryRevision <= 0 ||
		len(snapshot.ManagedPrimary) > base64.RawStdEncoding.EncodedLen(maximumPostgresSourcePrimaryBytes) {
		return nil, invalidPostgresSourcePrimary()
	}
	raw, err := base64.RawStdEncoding.DecodeString(snapshot.ManagedPrimary)
	defer clear(raw)
	var primary agentpb.ManagedPostgresCommandPrimary
	if err != nil || len(raw) == 0 || proto.Unmarshal(raw, &primary) != nil ||
		!snapshot.validManagedCommandPrimary(&primary) {
		return nil, invalidPostgresSourcePrimary()
	}
	canonical, err := encodePostgresSourcePrimary(&primary)
	if err != nil || canonical != snapshot.ManagedPrimary {
		return nil, invalidPostgresSourcePrimary()
	}
	return &primary, nil
}

func (snapshot BackupPostgresSourceSnapshot) MatchesManagedPostgresPrimary(
	primary *agentpb.ManagedPostgresCommandPrimary,
) bool {
	captured, err := snapshot.ManagedCommandPrimary()
	return err == nil && proto.Equal(captured, primary)
}

func (snapshot BackupPostgresSourceSnapshot) validManagedCommandPrimary(
	primary *agentpb.ManagedPostgresCommandPrimary,
) bool {
	return adapterprocedure.ValidManagedPostgresPrimary(primary, snapshot.BackingServiceID) &&
		primary.GetProjectId() == snapshot.BackingProjectID && primary.GetEnvironmentId() == snapshot.BackingEnvironmentID
}

func encodePostgresSourcePrimary(primary *agentpb.ManagedPostgresCommandPrimary) (string, error) {
	raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(primary)
	defer clear(raw)
	if err != nil || len(raw) > maximumPostgresSourcePrimaryBytes {
		return "", invalidPostgresSourcePrimary()
	}
	return base64.RawStdEncoding.EncodeToString(raw), nil
}

func invalidPostgresSourcePrimary() error {
	return invalidBackupRuntimeRecord("PostgreSQL Attach source primary differs from its captured Managed installation")
}
