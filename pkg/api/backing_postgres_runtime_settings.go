package api

import (
	"bytes"
	"encoding/json"
	"unicode/utf8"

	"github.com/AlanD20/groundplane/pkg/errs"
)

// BackingPostgresRuntimeSettings contains the saved settings and their revision.
type BackingPostgresRuntimeSettings struct {
	Revision string                                `json:"revision" pattern:"^[0-9a-f]{64}$" doc:"Revision returned by the latest runtime settings read"`
	Settings *BackingPostgresRuntimeChangeSettings `json:"settings,omitempty" doc:"Saved PostgreSQL runtime changes. Omit on save to discard them."`
}

type BackingPostgresRuntimeSettingsView struct {
	BackingPostgresRuntimeSettings
	Current *BackingPostgresRuntimeChangeConfig `json:"current,omitempty" doc:"Acknowledged PostgreSQL runtime configuration"`
}

type BackingPostgresRuntimeSettingsSaveRequest BackingPostgresRuntimeSettings

func (request *BackingPostgresRuntimeSettingsSaveRequest) UnmarshalJSON(data []byte) error {
	invalid := errs.New(errs.KindMalformedRequest, "PostgreSQL runtime settings contain invalid JSON members")
	var fields map[string]json.RawMessage
	if !utf8.Valid(data) || rejectDuplicateJSONMembers(data) != nil ||
		json.Unmarshal(data, &fields) != nil || fields == nil {
		return invalid
	}
	for name, raw := range fields {
		switch name {
		case "revision":
			if bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
				return invalid
			}
		case "settings":
			var settings map[string]json.RawMessage
			if json.Unmarshal(raw, &settings) != nil || settings == nil {
				return invalid
			}
			for field, value := range settings {
				if !validBackingPostgresRuntimeSettingMember(field, value) {
					return invalid
				}
			}
		default:
			return invalid
		}
	}
	if json.Unmarshal(data, (*BackingPostgresRuntimeSettings)(request)) != nil {
		return invalid
	}
	return nil
}
