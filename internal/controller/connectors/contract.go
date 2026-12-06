package connectors

import (
	"unicode/utf8"

	"github.com/AlanD20/groundplane/internal/core"
	connectorrecord "github.com/AlanD20/groundplane/internal/infra/etcd/connectors"

	apiTypes "github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func prepareConnectorCreation(
	connectorID string,
	environmentID string,
	input apiTypes.ConnectorCreateRequest,
) (connectorrecord.Record, map[string]string, error) {
	if input.PathStyle == nil {
		return connectorrecord.Record{}, nil, errs.New(
			errs.KindValidationFailed,
			"Connector path_style decision is required",
		)
	}
	if len(input.Credentials) != 2 {
		return connectorrecord.Record{}, nil, errs.New(
			errs.KindValidationFailed,
			"Connector credentials must contain access_key and secret_key",
		)
	}
	metadata := make(map[core.ConnectorCredentialName]core.ConnectorCredential, 2)
	direct := make(map[string]string, 2)
	for _, name := range []core.ConnectorCredentialName{
		core.ConnectorCredentialAccessKey, core.ConnectorCredentialSecretKey,
	} {
		credential, ok := input.Credentials[string(name)]
		if !ok {
			clearConnectorDirectValues(direct)
			return connectorrecord.Record{}, nil, errs.New(
				errs.KindValidationFailed,
				"Connector credentials must contain access_key and secret_key",
			)
		}
		selected, err := prepareConnectorCredential(credential)
		if err != nil {
			clearConnectorDirectValues(direct)
			return connectorrecord.Record{}, nil, err
		}
		metadata[name] = selected
		if selected.Kind == core.ConnectorCredentialDirect {
			direct[string(name)] = credential.Value
		}
	}
	record, err := connectorrecord.NewRecord(core.Connector{
		ID: connectorID, EnvironmentID: environmentID, Name: input.Name,
		Kind: core.ConnectorKind(input.Kind), Endpoint: input.Endpoint, Bucket: input.Bucket,
		Prefix: input.Prefix, Region: input.Region, PathStyle: *input.PathStyle, Credentials: metadata,
	})
	if err != nil {
		clearConnectorDirectValues(direct)
		return connectorrecord.Record{}, nil, err
	}
	return record, direct, nil
}

func prepareConnectorCredential(input apiTypes.ConnectorCredentialInput) (core.ConnectorCredential, error) {
	switch {
	case input.SecretRef != "" && input.EntryID == "" && input.Value == "":
		return core.ConnectorCredential{Kind: core.ConnectorCredentialSecretRef, SecretRef: input.SecretRef}, nil
	case input.EntryID != "" && input.SecretRef == "" && input.Value == "":
		return core.ConnectorCredential{Kind: core.ConnectorCredentialEntry, EntryID: input.EntryID}, nil
	case input.Value != "" && input.SecretRef == "" && input.EntryID == "" &&
		utf8.ValidString(input.Value) && len(input.Value) <= apiTypes.MaximumSecretValueBytes:
		return core.ConnectorCredential{Kind: core.ConnectorCredentialDirect}, nil
	default:
		return core.ConnectorCredential{}, errs.New(errs.KindValidationFailed,
			"Connector credential requires exactly one valid secret_ref, entry_id or non-empty value")
	}
}

func connectorResponse(record connectorrecord.Record) apiTypes.Connector {
	connector := record.Connector
	credentials := make(map[string]apiTypes.ConnectorCredential, len(connector.Credentials))
	for name, credential := range connector.Credentials {
		credentials[string(name)] = apiTypes.ConnectorCredential{
			Kind:      apiTypes.ConnectorCredentialKind(credential.Kind),
			SecretRef: credential.SecretRef, EntryID: credential.EntryID,
		}
	}
	return apiTypes.Connector{
		ID: connector.ID, EnvironmentID: connector.EnvironmentID, Name: connector.Name,
		Kind: string(connector.Kind), Endpoint: connector.Endpoint, Bucket: connector.Bucket,
		Prefix: connector.Prefix, Region: connector.Region, PathStyle: connector.PathStyle,
		Credentials: credentials,
	}
}

func clearConnectorDirectValues(values map[string]string) {
	for name := range values {
		values[name] = ""
		delete(values, name)
	}
}
