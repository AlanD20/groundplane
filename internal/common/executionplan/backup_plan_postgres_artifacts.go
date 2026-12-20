package executionplan

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"

	"github.com/AlanD20/groundplane/internal/common/backingcatalog"
	"github.com/AlanD20/groundplane/internal/common/backingruntimefact"
	"github.com/AlanD20/groundplane/internal/common/backupservicefact"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func markBackupPostgresArtifacts(
	environmentID string,
	scope *agentpb.BackupPlanScope,
	step *agentpb.BackupStepAuthority,
	artifacts map[string]*agentpb.ComposeArtifact,
	used map[string]bool,
) error {
	databaseID := step.GetCapture().GetPostgres().GetDatabaseServiceId()
	catalog := step.GetCapture().GetPostgres().GetManagedReleaseIndex()
	if restore := step.GetRestore().GetPostgres(); restore != nil {
		databaseID = restore.DatabaseServiceId
		catalog = restore.ManagedReleaseIndex
	}
	if databaseID == "" {
		return nil
	}
	release, err := postgres16protocol.DecodeManagedReleaseIndex(catalog)
	if err != nil {
		return err
	}
	return markBackupDatabaseArtifacts(
		environmentID,
		scope,
		step,
		artifacts,
		used,
		databaseID,
		BackupManagedPostgresPrimary(step),
		func(service *agentpb.ComposeService, fact *agentpb.BackupServiceFact) bool {
			return backupPostgresArtifactImage(service, fact, release)
		},
	)
}

func markBackupMySQLArtifacts(environmentID string, scope *agentpb.BackupPlanScope, step *agentpb.BackupStepAuthority,
	artifacts map[string]*agentpb.ComposeArtifact, used map[string]bool,
) error {
	mysql := step.GetCapture().GetMysql()
	if restore := step.GetRestore().GetMysql(); restore != nil {
		mysql = &agentpb.BackupMySQLCaptureAuthority{DatabaseServiceId: restore.DatabaseServiceId,
			DatabaseImageReferenceSha256: restore.DatabaseImageReferenceSha256}
	}
	if mysql == nil {
		return nil
	}
	return markBackupDatabaseArtifacts(environmentID, scope, step, artifacts, used, mysql.DatabaseServiceId, nil,
		func(service *agentpb.ComposeService, fact *agentpb.BackupServiceFact) bool {
			digest := sha256.Sum256([]byte(service.ImageReference))
			return backupMySQLArtifactImage(service, fact) &&
				bytes.Equal(digest[:], mysql.DatabaseImageReferenceSha256)
		})
}

func markBackupDatabaseArtifacts(
	environmentID string,
	scope *agentpb.BackupPlanScope,
	step *agentpb.BackupStepAuthority,
	artifacts map[string]*agentpb.ComposeArtifact,
	used map[string]bool,
	databaseID string,
	primary *agentpb.ManagedPostgresCommandPrimary,
	databaseImage func(*agentpb.ComposeService, *agentpb.BackupServiceFact) bool,
) error {
	serviceIDs := append([]string{databaseID}, step.ConsumerServiceIds...)
	for _, serviceID := range serviceIDs {
		selectedWorkloadID := serviceID
		if serviceID == databaseID && primary != nil {
			selectedWorkloadID = primary.ServiceId
		}
		fact := backupScopeServiceFact(scope, serviceID)
		if fact == nil || len(fact.LocalImageIdSha256) != sha256.Size {
			return invalidBackupDatabaseArtifact()
		}
		selected := ""
		for id, artifact := range artifacts {
			if serviceID != databaseID && artifact.OwnerId != environmentID {
				continue
			}
			matches := 0
			for _, candidate := range artifact.Services {
				if candidate == nil || candidate.ServiceId != selectedWorkloadID ||
					candidate.ComposeName != fact.CurrentName {
					continue
				}
				if serviceID == databaseID {
					if primary != nil {
						if !backupManagedPostgresWorkload(artifact, candidate, fact, primary) {
							return invalidBackupDatabaseArtifact()
						}
					} else if candidate.Role == agentpb.ComposeServiceRole_COMPOSE_SERVICE_ROLE_UNSPECIFIED {
						if _, err := backingruntimefact.SelectWorkload(artifact, selectedWorkloadID); err != nil {
							return invalidBackupDatabaseArtifact()
						}
					} else if candidate.Role != agentpb.ComposeServiceRole_COMPOSE_SERVICE_ROLE_RECREATE_SINGLETON {
						return invalidBackupDatabaseArtifact()
					}
				} else if candidate.Role != agentpb.ComposeServiceRole_COMPOSE_SERVICE_ROLE_RECREATE_SINGLETON &&
					candidate.Role != agentpb.ComposeServiceRole_COMPOSE_SERVICE_ROLE_WORKLOAD_SLOT {
					continue
				}
				digest, err := backupservicefact.LabelsDigest(candidate.ExpectedLabels)
				imageMatches := backupDatabaseArtifactImage(candidate, fact)
				if serviceID == databaseID {
					imageMatches = databaseImage(candidate, fact)
				}
				if err == nil && imageMatches &&
					uint32(
						len(candidate.ExpectedLabels),
					) == fact.RequiredLabelCount && bytes.Equal(digest, fact.RequiredLabelsSha256) {
					matches++
				}
			}
			if matches == 0 {
				continue
			}
			if matches != 1 || selected != "" {
				return invalidBackupDatabaseArtifact()
			}
			selected = id
		}
		if selected == "" {
			return invalidBackupDatabaseArtifact()
		}
		used[selected] = true
	}
	return nil
}

func backupDatabaseArtifactImage(service *agentpb.ComposeService, fact *agentpb.BackupServiceFact) bool {
	return service.ImageReference != "" && (len(service.ImageConfigDigest) == 0 ||
		bytes.Equal(service.ImageConfigDigest, fact.LocalImageIdSha256))
}

func backupMySQLArtifactImage(service *agentpb.ComposeService, fact *agentpb.BackupServiceFact) bool {
	if service.PostgresToolsImage != "" {
		return false
	}
	if backupDatabaseArtifactImage(service, fact) {
		return true
	}
	return backupRestoredMySQLArtifactImage(service, fact)
}

func backupRestoredMySQLArtifactImage(service *agentpb.ComposeService, fact *agentpb.BackupServiceFact) bool {
	return backupRestoredDatabaseArtifactImage(service, fact, func(reference string) bool {
		return backingcatalog.ValidImage("mysql", "8.4", reference)
	})
}

func backupPostgresArtifactImage(service *agentpb.ComposeService, fact *agentpb.BackupServiceFact,
	release postgres16protocol.ManagedReleaseIndex,
) bool {
	if service.PostgresToolsImage != release.Image {
		return false
	}
	imageID := "sha256:" + hex.EncodeToString(fact.LocalImageIdSha256)
	if backupDatabaseArtifactImage(service, fact) &&
		(postgres16protocol.ValidDatabaseImage(service.ImageReference) || service.ImageReference == imageID) {
		return true
	}
	return backupRestoredDatabaseArtifactImage(service, fact, postgres16protocol.ValidDatabaseImage)
}

func backupRestoredDatabaseArtifactImage(
	service *agentpb.ComposeService,
	fact *agentpb.BackupServiceFact,
	validImage func(string) bool,
) bool {
	// Restore publishes a digest-only Compose reference and retains the catalog
	// tag separately. Docker may report either the selected config or child
	// manifest as the local image ID, as it does at restore admission.
	if service.Role != agentpb.ComposeServiceRole_COMPOSE_SERVICE_ROLE_UNSPECIFIED ||
		!validManagedComposeImage(service) {
		return false
	}
	selected := service.GetImageRepository() + ":" + service.GetImageSelectedTag() + "@sha256:" + hex.EncodeToString(
		service.GetImageChildDigest(),
	)
	return validImage(selected) &&
		(bytes.Equal(fact.LocalImageIdSha256, service.GetImageConfigDigest()) || bytes.Equal(fact.LocalImageIdSha256, service.GetImageChildDigest()))
}

func invalidBackupDatabaseArtifact() error {
	return errs.New(
		errs.KindValidationFailed,
		"database operation requires exact applied database and consumer artifacts",
	)
}
