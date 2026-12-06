package connectorentries

import (
	"context"
	"slices"

	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

// DeclarationConditions validates ownership and grants while allowing empty
// placeholders. Both selections are fenced at the same revision.
func DeclarationConditions(ctx context.Context, store EntryCredentialReader, connector core.Connector,
	revision int64,
) ([]keyvalue.Condition, error) {
	var conditions []keyvalue.Condition
	for _, name := range []core.ConnectorCredentialName{core.ConnectorCredentialAccessKey, core.ConnectorCredentialSecretKey} {
		credential := connector.Credentials[name]
		if credential.Kind != core.ConnectorCredentialEntry {
			continue
		}
		evidence, err := ReadEntryCredentialDeclaration(
			ctx,
			store,
			connector.EnvironmentID,
			credential.EntryID,
			revision,
		)
		if err != nil {
			return nil, err
		}
		revision = evidence.ReadRevision
		for _, condition := range evidence.Conditions {
			if !slices.Contains(conditions, condition) {
				conditions = append(conditions, condition)
			}
		}
	}
	return conditions, nil
}
