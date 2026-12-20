package agent

import (
	"context"
	"encoding/hex"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingprovision"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
)

// Each preparation stage consumes one dispatch and one recorded observation.
// The dormant verification follows the two layout stages and six Docker stages.
const managedPostgresDormantSequence = 2 * (2 + 6 + 1)

func (session *backingChangeSession) prepareManagedPostgresContainers(
	ctx context.Context,
	attempt workexecution.Attempt,
	plan backingprovision.ManagedPostgresProvision,
	wire []byte,
	storage backingchange.PostgresStorageIdentity,
	sequence uint64,
) (composehelper.ManagedPostgresDormantPreparation, error) {
	var zero composehelper.ManagedPostgresDormantPreparation
	if sequence >= managedPostgresDormantSequence {
		return session.reopenManagedPostgresDormant(ctx, attempt, plan, storage)
	}
	prepared, err := composehelper.PrepareManagedPostgresDormant(
		ctx,
		session.rollback,
		session.volumeRoot,
		attempt,
		attempt.Executor,
		wire,
		func(ctx context.Context, effect composehelper.ManagedPostgresDormantEffect) (composehelper.ManagedPostgresDormantGrant, error) {
			grant, err := session.native.admitManagedPostgresProvision(
				ctx,
				attempt,
				backingprovision.ManagedPostgresStage(effect.Action),
			)
			if err != nil {
				return composehelper.ManagedPostgresDormantGrant{}, managedPostgresProvisionExchangeFailure{err}
			}
			result := composehelper.ManagedPostgresDormantGrant{Revision: grant.revision, ReplayOnly: grant.replayOnly}
			if grant.recorded != nil {
				result.RecordedID, result.RecordedAt = grant.recorded.Object, grant.recorded.ObservedAt
			}
			return result, nil
		},
		func(ctx context.Context, effect composehelper.ManagedPostgresDormantEffectObservation) error {
			if err := session.native.reportManagedPostgresProvision(ctx, attempt, backingprovision.ManagedPostgresObservation{
				Stage: backingprovision.ManagedPostgresStage(effect.Effect.Action), GrantRevision: effect.Revision,
				ObservedAt: effect.ObservedAt, Object: effect.DockerID,
			}); err != nil {
				return managedPostgresProvisionExchangeFailure{err}
			}
			return nil
		},
	)
	if err != nil {
		return zero, managedPostgresLocalFailure(err)
	}
	if prepared.PrimaryStorage != storage {
		return zero, invalidManagedPostgresProvisionAck()
	}
	stage := backingprovision.ManagedVerifyDormant
	grant, err := session.native.admitManagedPostgresProvision(ctx, attempt, stage)
	if err != nil {
		return zero, err
	}
	primaryHash, proxyHash := hex.EncodeToString(
		prepared.PrimaryConfigHash[:],
	), hex.EncodeToString(
		prepared.ProxyConfigHash[:],
	)
	if grant.recorded != nil {
		if grant.recorded.Storage != storage || grant.recorded.PrimaryHash != primaryHash ||
			grant.recorded.ProxyHash != proxyHash {
			return zero, invalidManagedPostgresProvisionAck()
		}
		prepared.ObservedAt = grant.recorded.ObservedAt
		return prepared, nil
	}
	prepared.ObservedAt = time.Now().UTC()
	if err := session.native.reportManagedPostgresProvision(ctx, attempt, backingprovision.ManagedPostgresObservation{
		Stage: stage, GrantRevision: grant.revision, ObservedAt: prepared.ObservedAt, Storage: storage, PrimaryHash: primaryHash, ProxyHash: proxyHash,
	}); err != nil {
		return zero, err
	}
	return prepared, nil
}

func (session *backingChangeSession) reopenManagedPostgresDormant(ctx context.Context, attempt workexecution.Attempt,
	plan backingprovision.ManagedPostgresProvision, storage backingchange.PostgresStorageIdentity,
) (composehelper.ManagedPostgresDormantPreparation, error) {
	var zero composehelper.ManagedPostgresDormantPreparation
	// A container can already be running. Reopen the settled preparation
	// receipts and leave physical verification to the next start or final readback.
	prepared := composehelper.ManagedPostgresDormantPreparation{Input: attempt.Input, PrimaryStorage: storage}
	steps := []struct {
		stage  backingprovision.ManagedPostgresStage
		target string
		object *string
	}{
		{backingprovision.ManagedConsumerBridge, plan.ConsumerID, &prepared.ConsumerNetwork},
		{backingprovision.ManagedUpstreamBridge, plan.UpstreamID, &prepared.UpstreamNetwork},
		{backingprovision.ManagedDataVolume, plan.DataVolumeID, nil},
		{backingprovision.ManagedSocketVolume, plan.PrimaryID, nil},
		{backingprovision.ManagedPrimaryCreate, plan.PrimaryID, &prepared.PrimaryContainer},
		{backingprovision.ManagedProxyCreate, plan.ProxyID, &prepared.ProxyContainer},
	}
	for _, step := range steps {
		grant, err := session.native.admitManagedPostgresProvision(ctx, attempt, step.stage)
		if err != nil {
			return zero, err
		}
		if grant.recorded == nil || grant.recorded.Object == "" {
			return zero, invalidManagedPostgresProvisionAck()
		}
		recorded := grant.recorded
		if step.object != nil {
			*step.object = recorded.Object
		}
		prepared.Effects = append(prepared.Effects, composehelper.ManagedPostgresDormantEffectObservation{
			Effect: composehelper.ManagedPostgresDormantEffect{
				AttemptID: attempt.ID, Input: attempt.Input, Action: composehelper.ManagedPostgresDormantAction(step.stage), TargetID: step.target,
			}, Revision: recorded.GrantRevision, DockerID: recorded.Object, ObservedAt: recorded.ObservedAt,
		})
	}
	grant, err := session.native.admitManagedPostgresProvision(ctx, attempt, backingprovision.ManagedVerifyDormant)
	if err != nil {
		return zero, err
	}
	recorded := grant.recorded
	if recorded == nil || recorded.Storage != storage {
		return zero, invalidManagedPostgresProvisionAck()
	}
	primary, err := hex.Decode(prepared.PrimaryConfigHash[:], []byte(recorded.PrimaryHash))
	if err != nil || primary != len(prepared.PrimaryConfigHash) {
		return zero, invalidManagedPostgresProvisionAck()
	}
	proxy, err := hex.Decode(prepared.ProxyConfigHash[:], []byte(recorded.ProxyHash))
	if err != nil || proxy != len(prepared.ProxyConfigHash) {
		return zero, invalidManagedPostgresProvisionAck()
	}
	prepared.ObservedAt = recorded.ObservedAt
	return prepared, nil
}
