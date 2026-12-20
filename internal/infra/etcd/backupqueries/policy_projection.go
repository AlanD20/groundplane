package backupqueries

import (
	"context"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	backuppolicy "github.com/AlanD20/groundplane/internal/infra/etcd/backuppolicy"
	connectorrecord "github.com/AlanD20/groundplane/internal/infra/etcd/connectors"
	deletionrecord "github.com/AlanD20/groundplane/internal/infra/etcd/deletions"
	coordinationrecord "github.com/AlanD20/groundplane/internal/infra/etcd/environmentcoordination"
	hierarchyrecord "github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	etcdstore "github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backupschedule"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type policyReader interface {
	GetMany(context.Context, etcdstore.GetManyRequest) (*etcdstore.GetManyResult, error)
}

// BackupPolicySourceProjection is the stable public-safe identity of one
// selected source. Mutable labels are deliberately absent.
type BackupPolicySourceProjection struct {
	ID       string
	Kind     core.BackupSourceKind
	TargetID string
}

// BackupPolicyProjection is the complete read model for the Environment
// singleton. An Environment without a stored singleton projects as disabled
// and unconfigured with a non-nil empty Sources slice.
type BackupPolicyProjection struct {
	EnvironmentID string
	Enabled       bool
	Frequency     string
	Keep          int64
	Encryption    string
	ConnectorID   string
	Sources       []BackupPolicySourceProjection
	AgeRecipient  string
	KeyEra        int
	KeyCreatedAt  time.Time
	KeyRotatedAt  time.Time
	NextRunAt     *time.Time
}

// ReadPolicySnapshot joins a validated Environment's policy at one revision.
func ReadPolicySnapshot(
	ctx context.Context,
	store policyReader,
	environmentID string,
) (BackupPolicyProjection, error) {
	return readPolicySnapshot(ctx, store, environmentID, nil)
}

// ReadBackingPolicySnapshot uses the same fixed revision as Backing Service
// ownership validation. The backing view never exposes consumer policy data.
func ReadBackingPolicySnapshot(
	ctx context.Context,
	store policyReader,
	owner backingservices.BackupOwner,
) (BackupPolicyProjection, error) {
	if owner.ReadRevision <= 0 || owner.EnvironmentID == "" || owner.ProjectID == "" || owner.ServiceID == "" {
		return BackupPolicyProjection{}, recordcodec.CorruptRecord()
	}
	return readPolicySnapshot(ctx, store, owner.EnvironmentID, &owner)
}

func readPolicySnapshot(
	ctx context.Context,
	store policyReader,
	environmentID string,
	backing *backingservices.BackupOwner,
) (BackupPolicyProjection, error) {
	var revision int64
	if backing != nil {
		revision = backing.ReadRevision
	}
	base, err := store.GetMany(ctx, etcdstore.GetManyRequest{Keys: []string{
		hierarchyrecord.EnvironmentKey(environmentID),
		backuppolicy.BackupPolicyKey(environmentID),
		backuppolicy.BackupKeyKey(environmentID),
		backuppolicy.BackupKeyValueKey(environmentID),
		coordinationrecord.Key(environmentID),
	}, Revision: revision})
	if err != nil {
		return BackupPolicyProjection{}, err
	}
	if base == nil || len(base.Values) != 5 || revision > 0 && base.ReadRevision != revision {
		return BackupPolicyProjection{}, errs.New(errs.KindInternal, "backup policy projection read is incomplete")
	}
	defer etcdstore.ClearValues(base.Values)
	if base.Values[0] == nil {
		return BackupPolicyProjection{}, errs.New(errs.KindEnvironmentNotFound, "environment was not found")
	}
	environment, err := hierarchyrecord.DecodeEnvironment(base.Values[0].Value)
	if err != nil || environment.ID != environmentID {
		return BackupPolicyProjection{}, recordcodec.CorruptRecord()
	}

	var policy *backuppolicy.BackupPolicyRecord
	if base.Values[1] != nil {
		decoded, decodeErr := backuppolicy.DecodeBackupPolicyRecord(base.Values[1].Value)
		if decodeErr != nil || decoded.EnvironmentID != environmentID {
			return BackupPolicyProjection{}, recordcodec.CorruptRecord()
		}
		policy = &decoded
	}
	coordination := coordinationrecord.EnvironmentCoordinationRecord{EnvironmentID: environmentID}
	if base.Values[4] != nil {
		decoded, decodeErr := coordinationrecord.Decode(base.Values[4].Value)
		if decodeErr != nil || decoded.EnvironmentID != environmentID {
			return BackupPolicyProjection{}, coordinationrecord.CorruptRecord()
		}
		coordination = decoded
	} else if policy != nil {
		return BackupPolicyProjection{}, coordinationrecord.CorruptRecord()
	}
	key, err := decodeBackupPolicyProjectionKey(environmentID, base.Values[2], base.Values[3])
	if err != nil {
		return BackupPolicyProjection{}, err
	}
	if policy == nil && key != nil {
		return BackupPolicyProjection{}, backuppolicy.CorruptBackupKey()
	}

	keys := []string{hierarchyrecord.ProjectKey(environment.ProjectID)}
	if policy != nil {
		for _, sourceID := range policy.SourceIDs {
			keys = append(keys,
				backuppolicy.BackupSourceKey(sourceID),
				backuppolicy.BackupSourceEnvironmentKey(environmentID, sourceID),
			)
		}
		if policy.Enabled {
			keys = append(keys,
				connectorrecord.RecordKey(policy.ConnectorID),
				connectorrecord.ConnectorEnvironmentKey(environmentID, policy.ConnectorID),
				backuppolicy.BackupPolicyConnectorReferenceKey(policy.ConnectorID, environmentID),
				deletionrecord.TombstoneKey(string(deletionrecord.DeletionTargetConnector), policy.ConnectorID),
			)
		} else if policy.ConnectorID != "" {
			keys = append(keys, backuppolicy.BackupPolicyConnectorReferenceKey(policy.ConnectorID, environmentID))
		}
	}
	support, err := store.GetMany(ctx, etcdstore.GetManyRequest{Keys: keys, Revision: base.ReadRevision})
	if err != nil {
		return BackupPolicyProjection{}, err
	}
	if support == nil || support.ReadRevision != base.ReadRevision || len(support.Values) != len(keys) ||
		support.Values[0] == nil {
		return BackupPolicyProjection{}, recordcodec.CorruptRecord()
	}
	defer etcdstore.ClearValues(support.Values)
	project, err := hierarchyrecord.DecodeProject(support.Values[0].Value)
	if err != nil || project.ID != environment.ProjectID {
		return BackupPolicyProjection{}, recordcodec.CorruptRecord()
	}
	if backing == nil && (project.Kind != hierarchyrecord.ProjectKindTenant || project.TenantID == "") {
		return BackupPolicyProjection{}, errs.New(
			errs.KindValidationFailed,
			"backing environments cannot own backup policies",
		)
	}
	if backing != nil {
		if project.Kind != hierarchyrecord.ProjectKindBacking || project.TenantID != "" ||
			project.ID != backing.ProjectID {
			return BackupPolicyProjection{}, recordcodec.CorruptRecord()
		}
		if policy != nil && policy.Frequency != "" && (policy.Encryption != "age" || len(policy.SourceIDs) != 1) {
			return BackupPolicyProjection{}, recordcodec.CorruptRecord()
		}
	}
	if policy == nil {
		if coordination.CurrentBackupScheduleState != nil {
			return BackupPolicyProjection{}, coordinationrecord.CorruptRecord()
		}
		return BackupPolicyProjection{EnvironmentID: environmentID, Sources: []BackupPolicySourceProjection{}}, nil
	}
	if policy.Frequency != "" {
		if err := backuppolicy.ValidateFrequency(policy.Frequency); err != nil {
			return BackupPolicyProjection{}, recordcodec.CorruptRecord()
		}
	}

	projection := BackupPolicyProjection{
		EnvironmentID: environmentID,
		Enabled:       policy.Enabled,
		Frequency:     policy.Frequency,
		Keep:          policy.Keep,
		Encryption:    policy.Encryption,
		ConnectorID:   policy.ConnectorID,
		Sources:       make([]BackupPolicySourceProjection, 0, len(policy.SourceIDs)),
	}
	if policy.Enabled {
		state := coordination.CurrentBackupScheduleState
		digest, digestErr := coordinationrecord.PolicyScheduleDigest(*policy)
		if digestErr != nil || state == nil || state.PolicyDigest != digest ||
			state.Frequency != policy.Frequency {
			return BackupPolicyProjection{}, coordinationrecord.CorruptRecord()
		}
		boundary := state.LastEvaluatedAt
		if coordination.ScheduleClockFloor.After(boundary) {
			boundary = coordination.ScheduleClockFloor
		}
		schedule, parseErr := backupschedule.Parse(policy.Frequency)
		if parseErr != nil {
			return BackupPolicyProjection{}, coordinationrecord.CorruptRecord()
		}
		next, nextErr := schedule.NextOccurrence(boundary)
		if nextErr != nil {
			return BackupPolicyProjection{}, coordinationrecord.CorruptRecord()
		}
		projection.NextRunAt = &next
	} else if coordination.CurrentBackupScheduleState != nil {
		return BackupPolicyProjection{}, coordinationrecord.CorruptRecord()
	}
	seen := make(map[struct {
		kind     core.BackupSourceKind
		targetID string
	}]struct{}, len(policy.SourceIDs))
	identityKeys := make([]string, 0, len(policy.SourceIDs))
	offset := 1
	for _, sourceID := range policy.SourceIDs {
		primary := support.Values[offset]
		owner := support.Values[offset+1]
		offset += 2
		if primary == nil || owner == nil ||
			owner.Key != backuppolicy.BackupSourceEnvironmentKey(environmentID, sourceID) ||
			string(owner.Value) != sourceID {
			return BackupPolicyProjection{}, recordcodec.CorruptRecord()
		}
		source, decodeErr := backuppolicy.DecodeBackupSourceRecord(primary.Value)
		if decodeErr != nil || source.ID != sourceID || source.EnvironmentID != environmentID {
			return BackupPolicyProjection{}, recordcodec.CorruptRecord()
		}
		if backing != nil {
			if source.Kind != core.BackupSourceInstance || source.TargetID != backing.ServiceID {
				return BackupPolicyProjection{}, recordcodec.CorruptRecord()
			}
		} else if source.Kind == core.BackupSourceInstance {
			return BackupPolicyProjection{}, recordcodec.CorruptRecord()
		}
		identity := struct {
			kind     core.BackupSourceKind
			targetID string
		}{kind: source.Kind, targetID: source.TargetID}
		if _, duplicate := seen[identity]; duplicate {
			return BackupPolicyProjection{}, recordcodec.CorruptRecord()
		}
		seen[identity] = struct{}{}
		identityKeys = append(
			identityKeys,
			backuppolicy.BackupSourceIdentityKey(environmentID, source.Kind, source.TargetID),
		)
		if source.Kind == core.BackupSourceConfig && policy.Encryption != "age" {
			return BackupPolicyProjection{}, recordcodec.CorruptRecord()
		}
		projection.Sources = append(projection.Sources, BackupPolicySourceProjection{
			ID: source.ID, Kind: source.Kind, TargetID: source.TargetID,
		})
	}
	if len(identityKeys) > 0 {
		identityIndexes, readErr := store.GetMany(ctx, etcdstore.GetManyRequest{
			Keys: identityKeys, Revision: base.ReadRevision,
		})
		if readErr != nil {
			return BackupPolicyProjection{}, readErr
		}
		if identityIndexes == nil || identityIndexes.ReadRevision != base.ReadRevision ||
			len(identityIndexes.Values) != len(identityKeys) {
			return BackupPolicyProjection{}, recordcodec.CorruptRecord()
		}
		for index, source := range projection.Sources {
			identityIndex := identityIndexes.Values[index]
			if identityIndex == nil || identityIndex.Key != identityKeys[index] ||
				string(identityIndex.Value) != source.ID {
				return BackupPolicyProjection{}, recordcodec.CorruptRecord()
			}
		}
	}
	if policy.Enabled {
		connectorValue := support.Values[offset]
		ownerIndex := support.Values[offset+1]
		reference := support.Values[offset+2]
		deletionFence := support.Values[offset+3]
		if connectorValue == nil || ownerIndex == nil || reference == nil {
			return BackupPolicyProjection{}, connectorrecord.CorruptRecord()
		}
		connector, decodeErr := connectorrecord.DecodeRecord(connectorValue.Value)
		if decodeErr != nil || connector.Connector.ID != policy.ConnectorID ||
			connector.Connector.EnvironmentID != environmentID ||
			ownerIndex.Key != connectorrecord.ConnectorEnvironmentKey(environmentID, policy.ConnectorID) ||
			string(ownerIndex.Value) != policy.ConnectorID ||
			reference.Key != backuppolicy.BackupPolicyConnectorReferenceKey(policy.ConnectorID, environmentID) ||
			string(reference.Value) != environmentID {
			return BackupPolicyProjection{}, connectorrecord.CorruptRecord()
		}
		if deletionFence != nil {
			return BackupPolicyProjection{}, errs.New(
				errs.KindResourceInUse,
				"backup policy connector deletion is in progress",
			)
		}
	} else if policy.ConnectorID != "" {
		if reference := support.Values[offset]; reference != nil {
			return BackupPolicyProjection{}, recordcodec.CorruptRecord()
		}
	}
	if key != nil {
		projection.AgeRecipient = key.Recipient
		projection.KeyEra = key.KeyEra
		projection.KeyCreatedAt = key.CreatedAt
		projection.KeyRotatedAt = key.RotatedAt
	} else if policy.Enabled && policy.Encryption == "age" {
		return BackupPolicyProjection{}, backuppolicy.CorruptBackupKey()
	}
	return projection, nil
}

func decodeBackupPolicyProjectionKey(
	environmentID string,
	recordValue *etcdstore.KeyValue,
	encryptedValue *etcdstore.KeyValue,
) (*backuppolicy.BackupKeyRecord, error) {
	if recordValue == nil && encryptedValue == nil {
		return nil, nil
	}
	if recordValue == nil || encryptedValue == nil {
		return nil, backuppolicy.CorruptBackupKey()
	}
	record, err := backuppolicy.DecodeBackupKeyRecord(recordValue.Value)
	if err != nil {
		return nil, backuppolicy.CorruptBackupKey()
	}
	encrypted, err := backuppolicy.DecodeBackupKeyEncryptedValue(encryptedValue.Value)
	if err != nil {
		return nil, backuppolicy.CorruptBackupKey()
	}
	defer clear(encrypted.Ciphertext)
	if record.EnvironmentID != environmentID || encrypted.EnvironmentID != environmentID ||
		record.KeyEra != encrypted.KeyEra {
		return nil, backuppolicy.CorruptBackupKey()
	}
	return &record, nil
}

func CloneBackupPolicyProjection(projection BackupPolicyProjection) BackupPolicyProjection {
	projection.Sources = append([]BackupPolicySourceProjection(nil), projection.Sources...)
	if projection.NextRunAt != nil {
		next := *projection.NextRunAt
		projection.NextRunAt = &next
	}
	if projection.Sources == nil {
		projection.Sources = []BackupPolicySourceProjection{}
	}
	return projection
}
