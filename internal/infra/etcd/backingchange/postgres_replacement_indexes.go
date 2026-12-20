package backingchange

import (
	"context"
	"slices"

	"github.com/AlanD20/groundplane/internal/infra/etcd/attachments"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupplanning"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

type postgresReplacementIndex struct {
	key       string
	attachID  string
	prior     []string
	current   []string
	dependent bool
	remove    bool
}

func (repository *Repository) addPostgresReplacementIndexes(ctx context.Context, revision int64,
	consumers []backupplanning.InstanceRestoreConsumer, projections map[string]postgresReplacementProjection,
	history *postgresReplacementAccessHistory, publication *workqueue.Change,
) error {
	var indexes []postgresReplacementIndex
	for _, consumer := range consumers {
		projection := projections[consumer.AttachID]
		record := projection.prior
		// Ownership remains attached to the original authored identity even for a
		// detached projection, so ordinary reconciliation cannot provision it again.
		for _, key := range []string{
			attachments.AttachNameKey(record.EnvironmentID, record.Name),
			attachments.AttachOwnerKey(record.EnvironmentID, record.ID),
			attachments.AttachServiceKey(record.ServiceID, record.ID),
			attachments.AttachBackingServiceKey(record.BackingServiceID, record.ID),
			attachments.AttachBackingProjectKey(record.BackingProjectID, record.ID),
		} {
			indexes = append(indexes, postgresReplacementIndex{key: key, attachID: record.ID})
		}
		if !record.OwnsCredential() {
			indexes = append(indexes, postgresReplacementIndex{
				key: attachments.AttachCredentialByKey(record.CredentialAttachID, record.ID), attachID: record.ID,
			})
		}
		current := projection.current.GrantAttachIDs
		for _, grantID := range record.GrantAttachIDs {
			indexes = append(indexes, postgresReplacementIndex{key: attachments.AttachGrantedByKey(grantID, record.ID),
				attachID: record.ID, remove: !slices.Contains(current, grantID)})
		}
		if len(record.GrantAttachIDs) != 0 {
			indexes = append(indexes, postgresReplacementIndex{key: attachments.AttachDependentGrantKey(record.ID),
				attachID: record.ID, prior: record.GrantAttachIDs, current: current, dependent: true})
		}
	}
	keys := make([]string, len(indexes))
	for index, spec := range indexes {
		keys[index] = spec.key
	}
	rows, err := repository.readExact(ctx, revision, keys...)
	if err != nil {
		return err
	}
	defer keyvalue.ClearValues(rows)
	for index, row := range rows {
		spec := indexes[index]
		if row == nil || row.Key != spec.key || row.ModRevision <= 0 || row.ModRevision > revision {
			return conflict("logical PostgreSQL publication lost an exact Attach ownership index")
		}
		if spec.dependent {
			saved, err := attachments.DecodeAttachDependentGrantIndex(row.Value, spec.attachID)
			if err != nil || !slices.Equal(saved, spec.prior) {
				return conflict("logical PostgreSQL publication lost the exact dependent grant index")
			}
			if slices.Equal(spec.prior, spec.current) {
				history.add(publication, row, nil, true)
				continue
			}
			var current []byte
			if len(spec.current) != 0 {
				current, err = attachments.EncodeAttachDependentGrantIndex(spec.attachID, spec.current)
				if err != nil {
					return err
				}
			}
			history.add(publication, row, current, false)
			continue
		}
		if string(row.Value) != spec.attachID {
			return conflict("logical PostgreSQL publication changed an Attach index owner")
		}
		history.add(publication, row, nil, !spec.remove)
	}
	return nil
}
