package etcd

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	entryvalues "github.com/AlanD20/groundplane/internal/infra/etcd/entryvalues"
	releases "github.com/AlanD20/groundplane/internal/infra/etcd/releases"
	scriptexecutions "github.com/AlanD20/groundplane/internal/infra/etcd/scriptexecutions"
	scriptrecord "github.com/AlanD20/groundplane/internal/infra/etcd/scripts"
	scriptsourceevidence "github.com/AlanD20/groundplane/internal/infra/etcd/scriptsourceevidence"
	scriptsourcequeries "github.com/AlanD20/groundplane/internal/infra/etcd/scriptsourcequeries"
	secretrecord "github.com/AlanD20/groundplane/internal/infra/etcd/secrets"
	servicerecord "github.com/AlanD20/groundplane/internal/infra/etcd/services"
	sourceref "github.com/AlanD20/groundplane/internal/infra/scriptsourcereference"

	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

// ReleaseHookSourceMembers derives the immutable ADR 0062 authority for
// candidate-bound Script executions. Candidate intents already exist in the
// sealed staging revision; runner snapshots are the only source bytes created
// by the final owning transaction.
func (ledger *ReleaseLedger) ReleaseHookSourceMembers(
	ctx context.Context,
	manifest releases.VersionedReleaseManifest,
	hooks []ReleaseHookExecutionPublication,
) ([]scriptsourceevidence.ScriptSourcePreparationMember, error) {
	if ctx == nil || ledger == nil || manifest.ReadRevision <= 0 {
		return nil, errs.New(errs.KindValidationFailed, "Blueprint Script source evidence is invalid")
	}
	members := make([]scriptsourceevidence.ScriptSourcePreparationMember, 0, len(hooks)*8)
	for _, hook := range hooks {
		sources, execution := hook.Sources, hook.Execution
		if sources.Revision != manifest.ReadRevision ||
			execution.OperationID != manifest.Record.OperationID {
			return nil, errs.New(
				errs.KindValidationFailed,
				"Blueprint Script source evidence diverges",
			)
		}
		var snapshot agentpb.ResolvedRunnerSnapshot
		if err := proto.Unmarshal(execution.Snapshot, &snapshot); err != nil ||
			snapshot.ScriptExecutionId != execution.ID ||
			snapshot.EnvironmentId != execution.EnvironmentID ||
			snapshot.ServiceId != execution.ServiceID ||
			snapshot.ReleaseId != execution.ReleaseID {
			return nil, errs.New(
				errs.KindValidationFailed,
				"Blueprint Script runner snapshot evidence is invalid",
			)
		}
		if err := scriptsourcequeries.ValidateScriptContextSources(sources, &snapshot); err != nil {
			return nil, err
		}
		base := sourceref.Reference{
			OperationID:       execution.OperationID,
			ScriptExecutionID: execution.ID,
			SourceOwnerID:     execution.EnvironmentID,
		}
		body := base
		body.Source = sourceref.SourceIdentity{
			Kind:                sourceref.SourceBody,
			EnvironmentID:       execution.EnvironmentID,
			ScriptSetGeneration: sources.Script.Record.ScriptSetGeneration,
			ScriptID:            execution.ScriptID,
			BodyGeneration:      execution.ScriptGeneration,
		}
		body.SourceModRevision = sources.BodyGeneration.Revision
		body.SourceDigest = execution.BodySHA256
		members = append(members, scriptsourceevidence.ScriptSourcePreparationMember{
			Reference: body,
			Evidence: scriptsourceevidence.ScriptSourceEvidence{
				Existing: &scriptsourceevidence.ScriptExistingSourceEvidence{
					SourceKey: scriptrecord.ScriptSetBodyGenerationKey(
						execution.EnvironmentID,
						body.Source.ScriptSetGeneration,
						execution.ScriptID,
						execution.ScriptGeneration,
					),
				},
			},
		})

		service := base
		service.Source = sourceref.SourceIdentity{
			Kind:      sourceref.SourceService,
			ServiceID: execution.ServiceID,
		}
		if snapshot.ServiceSource == nil ||
			(snapshot.ServiceSource.Existing == nil) == (snapshot.ServiceSource.Staged == nil) {
			return nil, errs.New(
				errs.KindValidationFailed,
				"Release hook Service source requires exactly one captured authority",
			)
		}
		if snapshot.ServiceSource.Existing != nil {
			// Direct hooks retain the sealed runner snapshot, as manual Script
			// execution does. Desired Service fields are not a standalone mutable
			// record and their head revision is not the runtime sidecar revision.
			service.SourceModRevision, service.SourceDigest = hook.SnapshotRevision, execution.SnapshotSHA256
			members = append(members, scriptsourceevidence.ScriptSourcePreparationMember{Reference: service,
				Evidence: scriptsourceevidence.ScriptSourceEvidence{
					Existing: &scriptsourceevidence.ScriptExistingSourceEvidence{
						SourceKey: scriptexecutions.ScriptRunnerSnapshotKey(execution.SnapshotID),
					},
				}})
		} else {
			serviceValue, err := servicerecord.EncodeServiceRuntimeRecordStorage(sources.Service.Record)
			if err != nil {
				return nil, err
			}
			serviceEvidence, err := releaseHookSourceEvidence(snapshot.ServiceSource,
				servicerecord.ServiceRuntimeKey(execution.ServiceID), serviceValue, execution.EnvironmentID)
			clear(serviceValue)
			if err != nil {
				return nil, err
			}
			members = append(members, serviceEvidence.withReference(service))
		}

		releaseKey := releases.ReleaseIntentStagingKey(
			manifest.Record.PublicationID,
			execution.ReleaseID,
		)
		releaseValue, err := scriptexecutions.ScriptExecutionValueAt(
			ctx,
			ledger.store,
			releaseKey,
			manifest.ReadRevision,
		)
		if err != nil {
			return nil, err
		}
		releaseDigest := sha256.Sum256(releaseValue.Value)
		release := base
		release.Source = sourceref.SourceIdentity{
			Kind:      sourceref.SourceRelease,
			ReleaseID: execution.ReleaseID,
		}
		release.SourceModRevision = releaseValue.ModRevision
		release.SourceDigest = hex.EncodeToString(releaseDigest[:])
		members = append(members, scriptsourceevidence.ScriptSourcePreparationMember{
			Reference: release,
			Evidence: scriptsourceevidence.ScriptSourceEvidence{
				Existing: &scriptsourceevidence.ScriptExistingSourceEvidence{
					SourceKey: releaseKey,
				},
			},
		})

		snapshotValue, err := encodeBlueprintReleaseHookSnapshot(execution)
		if err != nil {
			return nil, err
		}
		snapshotReference := base
		snapshotReference.Source = sourceref.SourceIdentity{
			Kind:       sourceref.SourceRunnerSnapshot,
			SnapshotID: execution.SnapshotID,
		}
		snapshotReference.SourceDigest = execution.SnapshotSHA256
		snapshotReference.SourceModRevision = hook.SnapshotRevision
		clear(snapshotValue)
		if hook.SnapshotRevision <= 0 {
			return nil, errs.New(errs.KindValidationFailed, "Blueprint Script runner snapshot is not prepared")
		}
		members = append(
			members,
			scriptsourceevidence.ScriptSourcePreparationMember{
				Reference: snapshotReference,
				Evidence: scriptsourceevidence.ScriptSourceEvidence{
					Existing: &scriptsourceevidence.ScriptExistingSourceEvidence{
						SourceKey: scriptexecutions.ScriptRunnerSnapshotKey(execution.SnapshotID),
					},
				},
			},
		)

		snapshotKey := scriptexecutions.ScriptRunnerSnapshotKey(execution.SnapshotID)
		seenNetworks := make(map[string]struct{}, len(snapshot.Networks))
		for _, network := range snapshot.Networks {
			if network == nil {
				return nil, errs.New(
					errs.KindValidationFailed,
					"Blueprint Script Network source is invalid",
				)
			}
			if _, duplicate := seenNetworks[network.NetworkId]; duplicate {
				continue
			}
			seenNetworks[network.NetworkId] = struct{}{}
			reference := base
			reference.SourceOwnerID = network.OwnerEnvironmentId
			reference.Source = sourceref.SourceIdentity{
				Kind:      sourceref.SourceNetwork,
				NetworkID: network.NetworkId,
			}
			reference.SourceModRevision = hook.SnapshotRevision
			reference.SourceDigest = execution.SnapshotSHA256
			members = append(members, scriptsourceevidence.ScriptSourcePreparationMember{
				Reference: reference,
				Evidence: scriptsourceevidence.ScriptSourceEvidence{
					Existing: &scriptsourceevidence.ScriptExistingSourceEvidence{
						SourceKey: snapshotKey,
					},
				},
			})
		}
		seenVolumes := make(map[string]struct{}, len(snapshot.Mounts))
		for _, mount := range snapshot.Mounts {
			if mount == nil {
				return nil, errs.New(
					errs.KindValidationFailed,
					"Blueprint Script Volume source is invalid",
				)
			}
			if _, duplicate := seenVolumes[mount.SourceId]; duplicate {
				continue
			}
			seenVolumes[mount.SourceId] = struct{}{}
			reference := base
			reference.Source = sourceref.SourceIdentity{
				Kind:     sourceref.SourceVolume,
				VolumeID: mount.SourceId,
			}
			reference.SourceModRevision = hook.SnapshotRevision
			reference.SourceDigest = execution.SnapshotSHA256
			members = append(members, scriptsourceevidence.ScriptSourcePreparationMember{
				Reference: reference,
				Evidence: scriptsourceevidence.ScriptSourceEvidence{
					Existing: &scriptsourceevidence.ScriptExistingSourceEvidence{
						SourceKey: snapshotKey,
					},
				},
			})
		}

		seenValues := make(map[sourceref.SourceIdentity]struct{}, len(snapshot.EntryBindings))
		for _, binding := range snapshot.EntryBindings {
			encrypted, storageErr := scriptBindingValueEncrypted(binding)
			if storageErr != nil {
				return nil, storageErr
			}
			source := sourceref.SourceIdentity{
				Kind:              sourceref.SourceEntryValue,
				EntryID:           cmp.Or(binding.ValueSourceEntryId, binding.EntryId),
				ValueGenerationID: binding.ValueGenerationId,
			}
			if _, duplicate := seenValues[source]; duplicate {
				continue
			}
			seenValues[source] = struct{}{}
			key := entryvalues.PlainKey(source.EntryID, source.ValueGenerationID)
			sourceDigest := ""
			if encrypted {
				key = entryvalues.SecretKey(source.EntryID, source.ValueGenerationID)
			}
			value, readErr := scriptexecutions.ScriptExecutionValueAt(
				ctx,
				ledger.store,
				key,
				manifest.ReadRevision,
			)
			if readErr != nil {
				return nil, readErr
			}
			if encrypted {
				generation, decodeErr := entryvalues.DecodeSecret(value.Value)
				if decodeErr != nil {
					return nil, decodeErr
				}
				sourceDigest = generation.CiphertextSHA256
				clear(generation.Ciphertext)
			} else {
				generation, decodeErr := entryvalues.DecodePlain(value.Value)
				if decodeErr != nil {
					return nil, decodeErr
				}
				sourceDigest = generation.PlaintextSHA256
				clear(generation.Content)
			}
			reference := base
			reference.Source = source
			reference.SourceModRevision = value.ModRevision
			reference.SourceDigest = sourceDigest
			members = append(members, scriptsourceevidence.ScriptSourcePreparationMember{
				Reference: reference,
				Evidence: scriptsourceevidence.ScriptSourceEvidence{
					Existing: &scriptsourceevidence.ScriptExistingSourceEvidence{
						SourceKey: key,
					},
				},
			})
		}
		for _, secret := range snapshot.SecretValues {
			key := secretrecord.ValueKey(secret.ValueGenerationId)
			value, readErr := scriptexecutions.ScriptExecutionValueAt(
				ctx,
				ledger.store,
				key,
				manifest.ReadRevision,
			)
			if readErr != nil {
				return nil, readErr
			}
			reference := base
			reference.Source = sourceref.SourceIdentity{
				Kind:              sourceref.SourceSecretValue,
				SecretID:          secret.ValueGenerationId,
				ValueGenerationID: secret.ValueGenerationId,
			}
			reference.SourceOwnerID = secret.OwnerId
			reference.SourceModRevision = value.ModRevision
			reference.SourceDigest = hex.EncodeToString(secret.Digest)
			members = append(members, scriptsourceevidence.ScriptSourcePreparationMember{
				Reference: reference,
				Evidence: scriptsourceevidence.ScriptSourceEvidence{
					Existing: &scriptsourceevidence.ScriptExistingSourceEvidence{
						SourceKey: key,
					},
				},
			})
		}
	}
	return members, nil
}

func scriptBindingValueEncrypted(binding *agentpb.ScriptRunnerEntryBinding) (bool, error) {
	if binding == nil {
		return false, errs.New(errs.KindValidationFailed, "Blueprint Script Entry binding is invalid")
	}
	switch binding.ValueStorage {
	case agentpb.ScriptEntryValueStorage_SCRIPT_ENTRY_VALUE_STORAGE_SECRET:
		return true, nil
	case agentpb.ScriptEntryValueStorage_SCRIPT_ENTRY_VALUE_STORAGE_PLAIN:
		return false, nil
	case agentpb.ScriptEntryValueStorage_SCRIPT_ENTRY_VALUE_STORAGE_UNSPECIFIED:
		return binding.Secret, nil
	default:
		return false, errs.New(errs.KindValidationFailed, "Blueprint Script Entry storage is invalid")
	}
}
