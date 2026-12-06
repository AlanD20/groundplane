package core

import "github.com/AlanD20/groundplane/internal/common/backupsecret"

type ConnectorKind string

const ConnectorKindS3Compatible ConnectorKind = "s3-compatible"

type ConnectorCredentialName = backupsecret.CredentialName
type ConnectorCredentialKind = backupsecret.CredentialSource

const (
	ConnectorCredentialSecretRef = backupsecret.CredentialSourceSecretRef
	ConnectorCredentialDirect    = backupsecret.CredentialSourceDirect
	ConnectorCredentialEntry     = backupsecret.CredentialSourceEntry

	ConnectorCredentialAccessKey = backupsecret.CredentialAccessKey
	ConnectorCredentialSecretKey = backupsecret.CredentialSecretKey
)

// ConnectorCredential is listable source metadata. Direct plaintext lives
// only in the Connector's encrypted subordinate value record.
type ConnectorCredential struct {
	Kind      ConnectorCredentialKind `yaml:"kind"                 json:"kind"`
	SecretRef string                  `yaml:"secret_ref,omitempty" json:"secret_ref,omitempty"`
	EntryID   string                  `yaml:"entry_id,omitempty"   json:"entry_id,omitempty"`
}

// Connector is a complete backup-destination decision owned by exactly one
// Environment. There are no Project or platform Connectors.
type Connector struct {
	ID            string                                          `yaml:"id"                    json:"id"` // con_<ulid>
	EnvironmentID string                                          `yaml:"environment_id"        json:"environment_id"`
	Name          string                                          `yaml:"name"                  json:"name"`
	Kind          ConnectorKind                                   `yaml:"kind"                  json:"kind"`
	Endpoint      string                                          `yaml:"endpoint"              json:"endpoint"`
	Bucket        string                                          `yaml:"bucket"                json:"bucket"`
	Prefix        string                                          `yaml:"prefix,omitempty"      json:"prefix,omitempty"`
	Region        string                                          `yaml:"region"                json:"region"`
	PathStyle     bool                                            `yaml:"path_style"            json:"path_style"`
	Credentials   map[ConnectorCredentialName]ConnectorCredential `yaml:"credentials"           json:"credentials"`
}
