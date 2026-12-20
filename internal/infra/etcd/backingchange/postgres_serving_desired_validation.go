package backingchange

import (
	"bytes"
	"slices"
	"strings"

	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func validateInstanceRestoreDesiredPublication(
	compiled environmentprojection.EnvironmentComposeProjection,
	desired workqueue.Change,
	ownerGuards []keyvalue.Condition,
) error {
	return validateInstanceRestoreDesiredVolumePublication(compiled, desired, ownerGuards, false)
}

func validateInstanceRestoreDesiredVolumePublication(
	compiled environmentprojection.EnvironmentComposeProjection,
	desired workqueue.Change,
	ownerGuards []keyvalue.Condition,
	additionalVolumes bool,
) error {
	headKey := blueprints.EnvironmentBlueprintHeadKey(compiled.EnvironmentID)
	effectiveKey := blueprints.EnvironmentBlueprintEffectiveProjectionKey(compiled.EnvironmentID, compiled.RevisionID)
	rootKey := blueprints.EnvironmentBlueprintRootKey(compiled.EnvironmentID, compiled.RevisionID)
	var baseline int64
	for _, condition := range ownerGuards {
		if condition.Key == headKey {
			baseline = condition.ModRevision
			break
		}
	}
	current := false
	for _, condition := range desired.Conditions {
		if condition.Key == headKey && baseline > 0 && condition.ModRevision == baseline {
			current = true
			break
		}
	}
	if !current {
		return conflict("Instance restore desired publication requires its originally reviewed Blueprint head")
	}
	expected, err := environmentprojection.EncodePreparedEnvironmentComposeProjectionStorage(compiled)
	if err != nil {
		return err
	}
	defer clear(expected)
	values := make(map[string][]byte, len(desired.Mutations))
	for _, mutation := range desired.Mutations {
		if mutation.Type != keyvalue.MutationPut || mutation.Prefix {
			return conflict("Instance restore desired publication must preserve the predecessor revision")
		}
		if _, present := values[mutation.Key]; present {
			return conflict("Instance restore desired publication repeats a Blueprint record")
		}
		values[mutation.Key] = mutation.Value
	}
	selected, err := idempotency.DecodeTaskReference(values[headKey])
	if err != nil || selected != compiled.RevisionID || !bytes.Equal(expected, values[effectiveKey]) {
		return conflict("Instance restore desired publication must advance to the exact compiled serving generation")
	}
	return validateInstanceRestoreBlueprint(compiled, baseline, values, rootKey, additionalVolumes)
}

func validateInstanceRestoreBlueprint(compiled environmentprojection.EnvironmentComposeProjection, baseline int64,
	values map[string][]byte, rootKey string, additionalVolumes bool,
) error {
	descriptorKey := blueprints.EnvironmentBlueprintDescriptorKeyByID(strings.TrimPrefix(compiled.RevisionID, "task_"))
	ownedKey := blueprints.EnvironmentBlueprintOwnedIdentitiesKey(compiled.EnvironmentID, compiled.RevisionID)
	seal, err := blueprints.DecodeEnvironmentBlueprintSeal(values[rootKey])
	if err != nil || seal.EnvironmentID != compiled.EnvironmentID || seal.RevisionID != compiled.RevisionID ||
		seal.RenderGeneration != compiled.RenderGeneration || seal.BaselineHeadRevision != baseline {
		return conflict("Instance restore desired publication did not capture the exact reviewed Blueprint seal")
	}
	dependency, _, err := blueprints.EnvironmentBlueprintProjectionEvidence(compiled)
	if err != nil || dependency != seal.DependencyDigest {
		return conflict("Instance restore desired seal differs from the exact approved effective projection")
	}
	descriptor, err := blueprints.DecodeEnvironmentBlueprintStageDescriptor(values[descriptorKey])
	if err != nil || descriptor.State != blueprints.EnvironmentBlueprintStagePublished ||
		blueprints.EnvironmentBlueprintSealFromDescriptor(descriptor) != seal {
		return conflict("Instance restore desired publication did not contain its exact Blueprint descriptor")
	}
	owned, err := environmentprojection.DecodeEnvironmentOwnedIdentities(values[ownedKey])
	if err != nil || owned.EnvironmentID != compiled.EnvironmentID || owned.RevisionID != compiled.RevisionID ||
		owned.RenderGeneration != compiled.RenderGeneration || len(compiled.Volumes) == 0 ||
		(!additionalVolumes && len(compiled.Volumes) != 1) || len(compiled.Volumes) != len(owned.Volumes) {
		return conflict("Instance restore desired publication did not contain the exact owned Volumes")
	}
	for _, compiledVolume := range compiled.Volumes {
		if !slices.ContainsFunc(owned.Volumes, func(identity environmentprojection.OwnedIdentity) bool {
			return identity.ID == compiledVolume.ID && identity.Name == compiledVolume.Key &&
				(!additionalVolumes || identity.Slug == compiledVolume.Slug)
		}) {
			return conflict("Instance restore desired publication changed an owned Volume")
		}
	}
	keys := blueprints.EnvironmentBlueprintChunkKeys(descriptor)
	if len(values) != len(keys)+5 {
		return conflict("Instance restore desired publication contains an unrelated or missing Blueprint record")
	}
	chunks := make([]*keyvalue.KeyValue, len(keys))
	for i, key := range keys {
		chunks[i] = &keyvalue.KeyValue{Key: key, Value: values[key]}
	}
	if err := blueprints.VerifyEnvironmentBlueprintChunks(descriptor, chunks); err != nil {
		return err
	}
	var desiredBytes []byte
	defer func() { clear(desiredBytes) }()
	for _, value := range chunks[descriptor.AuditChunks:] {
		chunk, err := blueprints.DecodeEnvironmentBlueprintChunk(value.Value)
		if err != nil {
			return err
		}
		desiredBytes = append(desiredBytes, chunk.Data...)
		clear(chunk.Data)
	}
	desired, err := environmentprojection.DecodeEnvironmentDesiredInputStorage(desiredBytes)
	if err != nil || desired.EnvironmentID != compiled.EnvironmentID || desired.RevisionID != compiled.RevisionID ||
		desired.RenderGeneration != compiled.RenderGeneration || !bytes.Equal(desired.Input.NormalizedCompose, compiled.NormalizedCompose) {
		return conflict("Instance restore desired input differs from the exact serving configuration")
	}
	return nil
}
