package backingservices

import (
	"context"
	"encoding/base64"
	"slices"
	"strings"
	"testing"
	"time"

	componentsdk "github.com/AlanD20/groundplane-component-sdk/component"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/imagefence"
	"github.com/AlanD20/groundplane/internal/common/imagefetch"
	"github.com/AlanD20/groundplane/internal/common/serviceproxy"
	releasedomain "github.com/AlanD20/groundplane/internal/core/release"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hostbindings"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/localagents"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func TestManagedCreationSealsBothImagesOnTheEnrolledLocalAgent(t *testing.T) {
	host := hostbindings.Binding{HostID: ids.New(ids.KindHost), AgentID: ids.New(ids.KindAgent)}
	agents, err := agentregistration.NewRepository(localCreationImageTestStore(t, host.AgentID))
	if err != nil {
		t.Fatal(err)
	}
	postgres := imagefetch.Plan{
		Repository:     "docker.io/library/postgres",
		ManifestDigest: "sha256:" + strings.Repeat("a", 64),
		ConfigDigest:   "sha256:" + strings.Repeat("b", 64),
		Architecture:   "arm64",
		Variant:        "v8",
	}
	postgres.Requested = postgres.Reference()
	authored := "postgres:16.13-alpine@" + postgres.ManifestDigest
	envoy := releasedomain.ProxyImage{
		Repository:  "docker.io/envoyproxy/envoy",
		SelectedTag: "v1.35.0",
		IndexDigest: strings.Repeat("c", 64),
		Platform: componentsdk.OCIPlatform{
			OS:           "linux",
			Architecture: "arm64",
			ChildDigest:  strings.Repeat("d", 64),
			ConfigDigest: strings.Repeat("e", 64),
		},
	}
	service := &CreationService{
		agents: agents,
		imageRegistry: creationRegistryTestResolver(func(_ context.Context, requested string) (imagefetch.Plan, error) {
			if requested != postgres.Reference() {
				t.Fatalf("PG registry lookup used %q, want exact digest-only child selection", requested)
			}
			return postgres, nil
		}),
	}
	selectProxy := func(implementation serviceproxy.Implementation, os, arch, variant string) (releasedomain.ProxyImage, error) {
		if implementation != serviceproxy.Envoy || os != "linux" || arch != "arm64" || variant != "v8" {
			t.Fatal("Envoy selection lost the PostgreSQL platform")
		}
		return envoy, nil
	}
	var calls int
	var forbidFence, foreignEnvoy bool
	service.images = creationAgentImageTestResolver(
		func(ctx context.Context, agentID string, selectors []*agentpb.WorkloadImageSelector) (*agentpb.WorkloadImageResolutionResult, error) {
			calls++
			if agentID != host.AgentID || len(selectors) != 2 ||
				selectors[0].GetRequestedReference() != postgres.Reference() ||
				selectors[1].GetRequestedReference() != envoy.Reference() {
				t.Fatal("exact PostgreSQL and Envoy child refs were not looked up together on the enrolled Agent")
			}
			if !forbidFence {
				if err := imagefence.Capture(ctx, 19); err != nil {
					return nil, err
				}
			}
			proxyLocalID := "sha256:" + envoy.Platform.ConfigDigest
			if foreignEnvoy {
				proxyLocalID = "sha256:" + strings.Repeat("f", 64)
			}
			return &agentpb.WorkloadImageResolutionResult{
				RequestId: strings.Repeat("1", 32),
				Outcome: &agentpb.WorkloadImageResolutionResult_Success{
					Success: &agentpb.WorkloadImageResolutions{Resolutions: []*agentpb.WorkloadImageResolution{
						{
							Selector:     selectors[0],
							LocalImageId: postgres.ConfigDigest,
						}, {Selector: selectors[1], LocalImageId: proxyLocalID},
					}},
				},
			}, nil
		},
	)
	ctx := imagefence.WithScope(t.Context())
	selected, err := service.selectManagedPostgresCreationImages(ctx, authored, host, selectProxy)
	if err != nil || selected.PostgresReference != authored || selected.PostgresManifest != postgres ||
		selected.EnvoyPlatform != envoy ||
		calls != 1 {
		t.Fatalf("exact Managed image selection failed: %v", err)
	}
	if revision, captured := imagefence.Revision(ctx); !captured || revision != 19 {
		t.Fatal("image fence was lost from the caller's publication scope")
	}
	foreign := host
	foreign.AgentID = ids.New(ids.KindAgent)
	if _, err := service.selectManagedPostgresCreationImages(ctx, authored, foreign, selectProxy); err == nil ||
		calls != 1 {
		t.Fatal("foreign host binding reached authenticated image lookup")
	}
	foreignEnvoy = true
	if _, err := service.selectManagedPostgresCreationImages(imagefence.WithScope(t.Context()), authored, host, selectProxy); err == nil {
		t.Fatal("unapproved Envoy bytes were accepted")
	}
	foreignEnvoy, forbidFence = false, true
	if _, err := service.selectManagedPostgresCreationImages(imagefence.WithScope(t.Context()), authored, host, selectProxy); err == nil {
		t.Fatal("both resolved images escaped without a captured publication fence")
	}
}

type creationRegistryTestResolver func(context.Context, string) (imagefetch.Plan, error)

func (resolve creationRegistryTestResolver) Resolve(ctx context.Context, reference string) (imagefetch.Plan, error) {
	return resolve(ctx, reference)
}

type creationAgentImageTestResolver func(context.Context, string, []*agentpb.WorkloadImageSelector) (*agentpb.WorkloadImageResolutionResult, error)

func (resolve creationAgentImageTestResolver) ResolveWorkloadImages(
	ctx context.Context,
	agent string,
	selectors []*agentpb.WorkloadImageSelector,
) (*agentpb.WorkloadImageResolutionResult, error) {
	return resolve(ctx, agent, selectors)
}

type creationImageTestStore struct {
	keyvalue.Store
	rows   map[string][]byte
	digest string
}

func localCreationImageTestStore(t *testing.T, agentID string) *creationImageTestStore {
	t.Helper()
	now := time.Now().UTC()
	record := localagents.LocalAgentRecord{ID: agentID, EnrollmentTaskID: ids.New(ids.KindTask), Generation: 1,
		Image: "ghcr.io/aland20/groundplane-agent@sha256:" + strings.Repeat(
			"1",
			64,
		), Phase: localagents.LocalAgentPhaseProvisioning,
		Config: localagents.LocalAgentConfig{
			PullIntervalSeconds:          5,
			MaxConcurrentTasks:           4,
			MaxParallelOperationsPerTask: 1,
		},
		EncryptedToken: []byte(
			"test-encrypted-token",
		), TokenDigest: base64.RawURLEncoding.EncodeToString(make([]byte, 32)),
		CreatedAt: now, TokenUpdatedAt: now}
	primary, config, token, reference, err := localagents.EncodeLocalAgentValues(record)
	if err != nil {
		t.Fatal(err)
	}
	digestKey := localagents.LocalAgentDigestKey(record.TokenDigest)
	return &creationImageTestStore{
		digest: digestKey,
		rows: map[string][]byte{localagents.LocalAgentSingletonKey: reference,
			localagents.LocalAgentPrimaryKey(agentID): primary, localagents.LocalAgentConfigKey(agentID): config,
			localagents.LocalAgentTokenKey(agentID): token, localagents.LocalAgentOwnerKey(agentID): reference, digestKey: reference},
	}
}

func (store *creationImageTestStore) value(key string) *keyvalue.KeyValue {
	return &keyvalue.KeyValue{Key: key, ModRevision: 7, Version: 1, Value: slices.Clone(store.rows[key])}
}

func (store *creationImageTestStore) Get(_ context.Context, key string) (*keyvalue.GetResult, error) {
	return &keyvalue.GetResult{ReadRevision: 7, Entry: store.value(key)}, nil
}

func (store *creationImageTestStore) GetMany(
	_ context.Context,
	request keyvalue.GetManyRequest,
) (*keyvalue.GetManyResult, error) {
	values := &keyvalue.GetManyResult{ReadRevision: request.Revision}
	for _, key := range request.Keys {
		values.Values = append(values.Values, store.value(key))
	}
	return values, nil
}

func (store *creationImageTestStore) Range(
	_ context.Context,
	request keyvalue.RangeRequest,
) (*keyvalue.RangeResult, error) {
	return &keyvalue.RangeResult{
		ReadRevision: request.Revision,
		Values:       []keyvalue.KeyValue{*store.value(store.digest)},
	}, nil
}
