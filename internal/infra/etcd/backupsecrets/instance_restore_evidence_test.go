package backupsecrets

import (
	"bytes"
	"context"
	"crypto/sha256"
	"testing"
	"time"

	"filippo.io/age"
	"github.com/AlanD20/groundplane/internal/common/backupsecret"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backuppolicy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/connectors"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestInstanceRestoreCredentialRecordsRequireSealedEncryptedGenerations(t *testing.T) {
	now := time.Date(2026, 12, 8, 1, 0, 0, 0, time.UTC)
	project, environment, connector := ids.New(
		ids.KindProject,
	), ids.New(
		ids.KindEnvironment,
	), ids.New(
		ids.KindConnector,
	)
	identity, err := age.GenerateX25519Identity()
	if err != nil {
		t.Fatal(err)
	}
	recipient := identity.Recipient().String()
	keyRecord := backuppolicy.BackupKeyRecord{EnvironmentID: environment, Recipient: recipient, KeyEra: 1,
		CreatedAt: now, RotatedAt: now}
	keyValue := backuppolicy.BackupKeyEncryptedValue{
		EnvironmentID: environment,
		KeyEra:        1,
		Ciphertext:    []byte("sealed age identity"),
	}
	connectorRecord := connectors.Record{Connector: core.Connector{
		ID: connector, EnvironmentID: environment, Name: "backup", Kind: core.ConnectorKindS3Compatible,
		Endpoint: "https://objects.example.test", Bucket: "groundplane-backups", Region: "us-east-1", PathStyle: true,
		Credentials: map[core.ConnectorCredentialName]core.ConnectorCredential{
			core.ConnectorCredentialAccessKey: {Kind: core.ConnectorCredentialDirect},
			core.ConnectorCredentialSecretKey: {Kind: core.ConnectorCredentialDirect},
		},
	}}
	connectorValue, err := connectors.NewEncryptedCredentials(connector, []byte("sealed s3 credentials"))
	if err != nil {
		t.Fatal(err)
	}
	values := make(map[string]*keyvalue.KeyValue)
	put := func(key string, revision int64, encode func() ([]byte, error)) {
		t.Helper()
		value, err := encode()
		if err != nil {
			t.Fatal(err)
		}
		values[key] = &keyvalue.KeyValue{Key: key, ModRevision: revision, Value: value}
	}
	put(hierarchy.ProjectKey(project), 1, func() ([]byte, error) {
		return hierarchy.EncodeProject(hierarchy.ProjectRecord{ID: project, Kind: hierarchy.ProjectKindBacking,
			Slug: "backing", Name: "Backing"})
	})
	put(hierarchy.EnvironmentKey(environment), 2, func() ([]byte, error) {
		return hierarchy.EncodeEnvironment(hierarchy.EnvironmentRecord{ID: environment, ProjectID: project,
			Name: "backing", NetworkPool: "10.20.30.0/24", CreatedAt: now,
			VolumeDir:    "/var/lib/groundplane/volumes/platform/" + project + "/" + environment,
			CreateTaskID: ids.New(ids.KindTask), ProvisioningState: hierarchy.EnvironmentProvisioningReady})
	})
	connectorKey, credentialsKey := connectors.RecordKey(connector), connectors.CredentialValueKey(connector)
	put(connectorKey, 3, func() ([]byte, error) { return connectors.EncodeRecord(connectorRecord) })
	put(credentialsKey, 4, func() ([]byte, error) { return connectors.EncodeEncryptedCredentials(connectorValue) })
	put(
		backuppolicy.BackupKeyKey(environment),
		5,
		func() ([]byte, error) { return backuppolicy.EncodeBackupKeyRecord(keyRecord) },
	)
	identityKey := backuppolicy.BackupKeyValueKey(environment)
	put(identityKey, 6, func() ([]byte, error) { return backuppolicy.EncodeBackupKeyEncryptedValue(keyValue) })

	recipientHash := sha256.Sum256([]byte(recipient))
	artifact := &agentpb.BackupInstanceRestoreArtifact{BackingProjectId: project, EnvironmentId: environment,
		Object: &agentpb.BackupObjectIdentity{
			Bucket: connectorRecord.Connector.Bucket,
			Connector: &agentpb.BackupConnectorAuthority{
				ConnectorId: connector, Connector: instanceCredentialDigest(values[connectorKey]),
				CanonicalEndpointUrl: connectorRecord.Connector.Endpoint, Region: connectorRecord.Connector.Region,
				PathStyle: proto.Bool(true), AccessKeySlot: instanceCredentialDigest(values[credentialsKey]),
				SecretKeySlot: instanceCredentialDigest(values[credentialsKey]),
			},
		},
		Encryption: &agentpb.BackupEncryptionAuthority{
			Kind:            agentpb.BackupEncryption_BACKUP_ENCRYPTION_AGE,
			SecretSlotId:    backupsecret.CurrentAgeIdentitySlotID,
			SecretSlot:      instanceCredentialDigest(values[identityKey]),
			KeyEra:          proto.Uint64(1),
			RecipientSha256: recipientHash[:],
		},
	}
	store := secretOwnedGetManyStoreFunc(
		func(_ context.Context, request keyvalue.GetManyRequest) (*keyvalue.GetManyResult, error) {
			if request.Revision != 12 {
				t.Fatal("credential read did not use the committed grant snapshot")
			}
			result := &keyvalue.GetManyResult{
				ReadRevision: request.Revision,
				Values:       make([]*keyvalue.KeyValue, len(request.Keys)),
			}
			for i, key := range request.Keys {
				if selected := values[key]; selected != nil {
					copy := *selected
					copy.Value = bytes.Clone(selected.Value)
					result.Values[i] = &copy
				}
			}
			return result, nil
		},
	)
	reader := &Reader{store: store}
	evidence, err := reader.readInstanceRestoreCredentialRecords(t.Context(), 12, artifact)
	if err != nil {
		t.Fatal(err)
	}
	defer evidence.Clear()
	if evidence.CurrentAgeIdentity == nil || evidence.CurrentAgeIdentity.EncryptedRevision != 6 ||
		!evidence.HasCredentials ||
		!bytes.Equal(evidence.Credentials.Ciphertext, connectorValue.Ciphertext) {
		t.Fatal("restore did not select the sealed S3 credentials and age value")
	}
	for _, key := range []string{credentialsKey, identityKey} {
		t.Run(key, func(t *testing.T) {
			values[key].ModRevision++
			defer func() { values[key].ModRevision-- }()
			evidence, err := reader.readInstanceRestoreCredentialRecords(t.Context(), 12, artifact)
			defer evidence.Clear()
			if err == nil || evidence.HasCredentials || evidence.CurrentAgeIdentity != nil {
				t.Fatal("credential revision changed after sealing but was still selectable")
			}
		})
	}
}
