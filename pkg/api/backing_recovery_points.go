package api

// BackingRecoveryPoint describes a verified whole-instance archive.
type BackingRecoveryPoint struct {
	Database          RecoveryPointDatabase `json:"database"`
	Capture           *RecoveryPointCapture `json:"capture,omitempty"`
	ID                string                `json:"id"`
	ConnectorID       string                `json:"connector_id"`
	ConnectorEndpoint string                `json:"connector_endpoint"`
	ConnectorBucket   string                `json:"connector_bucket"`
	ConnectorPrefix   string                `json:"connector_prefix"`
	SourceID          string                `json:"source_id"`
	SourceKind        string                `json:"source_kind" enum:"instance"`
	TargetID          string                `json:"target_id"`
	CreatedAt         string                `json:"created_at" format:"date-time"`
	SizeBytes         int64                 `json:"size_bytes"`
	Encrypted         bool                  `json:"encrypted"`
	KeyEra            int                   `json:"key_era,omitempty"`
	Status            RecoveryPointStatus   `json:"status" enum:"verified"`
}

type BackingRecoveryPointPage struct {
	Items      []BackingRecoveryPoint `json:"items"`
	NextCursor string                 `json:"next_cursor,omitempty"`
}
