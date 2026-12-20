package api

// EntrySource is a discriminated union with one source matching Kind.
type EntrySource struct {
	Kind          string `json:"kind"` // "literal" | "secret_ref" | "fact" | "entry_ref"
	Literal       string `json:"literal,omitempty"`
	SecretRef     string `json:"secret_ref,omitempty"`
	EntryRef      string `json:"entry_ref,omitempty" doc:"Key of a literal variable in the same Environment."`
	AttachID      string `json:"attach_id,omitempty"`
	GrantAttachID string `json:"grant_attach_id,omitempty"`
	Fact          string `json:"fact,omitempty"` // e.g. "pg_URL"
}

type Entry struct {
	ID                string      `json:"id"`
	Type              string      `json:"type"`           // "env" | "file"
	Key               string      `json:"key,omitempty"`  // Type=env
	Path              string      `json:"path,omitempty"` // Type=file
	UID               *int64      `json:"uid,omitempty"`  // Type=file; required even when zero
	GID               *int64      `json:"gid,omitempty"`  // Type=file; required even when zero
	Source            EntrySource `json:"source"`
	Exposure          []string    `json:"exposure"` // Service names, ["all"], or one closed consumer grant.
	Secret            bool        `json:"secret"`
	Encryption        string      `json:"encryption" enum:"age,none"`
	EmptySecretValue  bool        `json:"empty_secret_value,omitempty"` // True only for an empty selected secret generation.
	ReconciliationKey string      `json:"reconciliation_key,omitempty"` // Immutable Blueprint key on metadata reads.
}

const MaximumEntryValueBytes = 256 << 10

type EntryCreateRequest struct {
	EnvironmentID             string      `json:"environment_id"`
	Type                      string      `json:"type"`
	Key                       string      `json:"key,omitempty"`
	Path                      string      `json:"path,omitempty"`
	UID                       *int64      `json:"uid,omitempty"`
	GID                       *int64      `json:"gid,omitempty"`
	Source                    EntrySource `json:"source"`
	Exposure                  []string    `json:"exposure"`
	ExpectedExposureServiceID string      `json:"expected_exposure_service_id,omitempty" pattern:"^svc_[0-9A-HJKMNP-TV-Z]{26}$" doc:"Require the sole explicit Service exposure to resolve to this stable Service ID."`
	Secret                    bool        `json:"secret"`
	Encryption                string      `json:"encryption,omitempty" enum:"age,none"`
	After                     []string    `json:"after,omitempty" maxItems:"16" uniqueItems:"true"`
}

type EntryValue struct {
	Value string `json:"value"`
}
