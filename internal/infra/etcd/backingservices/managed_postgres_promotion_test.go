package backingservices

import (
	"context"
	"net/netip"
	"slices"
	"strings"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestManagedPostgresPromotionPreservesStableEndpointAndPriorIdentity(t *testing.T) {
	current, record := managedPromotionFixture(t)
	next, err := managedPromotedPostgresTopology(record)
	if err != nil {
		t.Fatal(err)
	}
	old := current.Installation.Topology
	if next.Proxy != old.Proxy || next.ConsumerEndpointID != old.ConsumerEndpointID ||
		next.ConsumerNetwork != old.ConsumerNetwork ||
		next.ConsumerIP != old.ConsumerIP ||
		next.UpstreamNetwork != old.UpstreamNetwork ||
		next.ProxyUpstreamIP != old.ProxyUpstreamIP ||
		next.Primary.ContainerID == old.Primary.ContainerID ||
		next.Primary.AppliedPlanID == next.Proxy.AppliedPlanID ||
		next.Route.Upstream != old.SpareIP ||
		next.Route.Generation != old.Route.Generation+1 ||
		next.SpareIP != old.Route.Upstream {
		t.Fatal("promotion changed the stable listener or failed to advance exactly one primary")
	}
	input := ManagedPostgresPromotionInput{
		AttemptGuard: keyvalue.Condition{Key: workqueue.AttemptKey(record.Terminal.ID), ModRevision: 15},
		SwitchGuard: keyvalue.Condition{
			Key:         "/switch",
			ModRevision: record.SwitchRevision,
		},
		ServingGuard: keyvalue.Condition{Key: "/serving", ModRevision: record.ServingRevision},
		RestartGuard: keyvalue.Condition{Key: "/restart", ModRevision: record.RestartRevision},
	}
	prepared, err := prepareManagedPostgresPromotionChange(current, record, next, input)
	if err != nil {
		t.Fatal(err)
	}
	const committed = 40
	rows := map[string]*keyvalue.KeyValue{}
	for index, mutation := range prepared.Mutations {
		rows[mutation.Key] = &keyvalue.KeyValue{
			Key:         mutation.Key,
			ModRevision: committed,
			Version:     int64(2 - index),
			Value:       mutation.Value,
		}
	}
	installationKey := ManagedPostgresInstallationKey(next.Primary.ProjectID)
	history := ManagedPostgresPromotionKey(next.Primary.ProjectID, record.Terminal.TaskID)
	if !slices.Contains(prepared.Conditions, keyvalue.Condition{Key: installationKey, ModRevision: current.Revision}) ||
		!slices.Contains(
			prepared.Conditions,
			keyvalue.Condition{Key: history},
		) || !slices.Contains(prepared.Conditions, input.ServingGuard) {
		t.Fatal("promotion did not compare the prior topology and committed serving authority")
	}
	store := &managedPromotionTestReader{revision: committed, rows: rows}
	repository, err := NewRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	owner := BackupOwner{Record: Record{ProjectID: next.Primary.ProjectID, EnvironmentID: next.Primary.EnvironmentID,
		ServiceID: next.ServiceID, BackingNetworkID: next.ConsumerNetwork.ID},
		Adapter: "postgres", AdapterVersion: "16", RenderGeneration: next.RenderGeneration, ReadRevision: committed,
		Volumes: []environmentprojection.EnvironmentVolumeIdentity{
			{ID: next.Primary.DataVolumeID, Key: next.Primary.DataVolumeKey},
		},
		Conditions: []keyvalue.Condition{
			{Key: blueprints.EnvironmentBlueprintHeadKey(next.Primary.EnvironmentID), ModRevision: committed},
		}}
	snapshot, err := repository.ReadManagedPostgresInstallation(t.Context(), owner)
	if err != nil || snapshot.Installation.Topology != next || snapshot.Previous == nil ||
		*snapshot.Previous != record.Previous ||
		snapshot.Reference == current.Reference ||
		snapshot.Reference.ID != record.Plan.ID ||
		snapshot.Revision != committed {
		t.Fatalf("promoted topology and rollback predecessor did not reopen: %v", err)
	}
	owner.Conditions[0].ModRevision--
	if _, err := repository.ReadManagedPostgresInstallation(t.Context(), owner); err == nil {
		t.Fatal("promoted topology reopened without its co-published desired head")
	}
	owner.Conditions[0].ModRevision = committed
	rows[history].ModRevision--
	if _, err := repository.ReadManagedPostgresInstallation(t.Context(), owner); err == nil {
		t.Fatal("separately written promotion witness reopened as authoritative")
	}
}

func TestManagedPostgresPromotionRejectsInconsistentPhysicalProof(t *testing.T) {
	_, record := managedPromotionFixture(t)
	for _, test := range []struct {
		name   string
		mutate func(*managedPostgresPromotion)
	}{
		{"foreign proxy", func(record *managedPostgresPromotion) { record.Switch.Proxy.ContainerID = strings.Repeat("d", 64) }},
		{"wrong consumer endpoint", func(record *managedPostgresPromotion) { record.Authority.ConsumerEndpointID = strings.Repeat("d", 64) }},
		{"old switch proof", func(record *managedPostgresPromotion) { record.Serving.SwitchProof.SHA256 = strings.Repeat("d", 64) }},
		{"primary inode substitution", func(record *managedPostgresPromotion) {
			record.Serving.Witness.Observation.Candidate.Prepared.DataInode++
		}},
		{"serving precedes switch", func(record *managedPostgresPromotion) { record.ServingRevision = record.SwitchRevision }},
		{"restart policy was never observed", func(record *managedPostgresPromotion) { record.Serving.RestartProof = workexecution.Input{} }},
		{"temporary startup policy still in effect", func(record *managedPostgresPromotion) { record.Serving.RestartPolicy.Name = "no" }},
		{"lost previous lineage", func(record *managedPostgresPromotion) { record.Previous.Reference.SHA256 = strings.Repeat("d", 64) }},
	} {
		t.Run(test.name, func(t *testing.T) {
			changed := record
			test.mutate(&changed)
			if _, err := managedPromotedPostgresTopology(changed); err == nil {
				t.Fatal("inconsistent physical proof advanced the installed PostgreSQL primary")
			}
		})
	}
}

func TestManagedPostgresPromotionRequiresExactActiveAttemptAndImmutableReceipts(t *testing.T) {
	_, record := managedPromotionFixture(t)
	terminal := record.Terminal
	running := terminal
	running.FinishedAt, running.Result, running.Outcome = nil, nil, ""
	raw, err := workqueue.EncodeAttempt(running)
	if err != nil {
		t.Fatal(err)
	}
	owner := BackupOwner{ReadRevision: 23}
	servingRaw, err := environmentprojection.EncodeBackingPostgresRestoreWitness(record.Serving.Witness)
	if err != nil {
		t.Fatal(err)
	}
	input := ManagedPostgresPromotionInput{
		Terminal:      terminal,
		PriorRevision: 12,
		Cutover:       record.Cutover,
		Serving:       record.Serving,
		AttemptGuard:  keyvalue.Condition{Key: workqueue.AttemptKey(running.ID), ModRevision: 14},
		SwitchGuard: keyvalue.Condition{
			Key:         "/switch",
			ModRevision: 18,
		},
		ServingGuard: keyvalue.Condition{Key: "/serving", ModRevision: 20},
		RestartGuard: keyvalue.Condition{Key: "/restart", ModRevision: 22},
	}
	store := &managedPromotionTestReader{revision: owner.ReadRevision, rows: map[string]*keyvalue.KeyValue{
		input.AttemptGuard.Key: {Key: input.AttemptGuard.Key, ModRevision: 14, Version: 2, Value: raw},
		input.SwitchGuard.Key: {
			Key:         input.SwitchGuard.Key,
			ModRevision: 18,
			Version:     1,
			Value:       []byte("committed switch receipt"),
		},
		input.ServingGuard.Key: {Key: input.ServingGuard.Key, ModRevision: 20, Version: 1, Value: servingRaw},
		input.RestartGuard.Key: {
			Key:         input.RestartGuard.Key,
			ModRevision: 22,
			Version:     1,
			Value:       []byte("committed restart receipt"),
		},
	}}
	repository, err := NewRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	if err := repository.requireManagedPostgresPromotionAttempt(t.Context(), owner, input); err != nil {
		t.Fatal(err)
	}
	input.Terminal.Executor.Generation++
	if err := repository.requireManagedPostgresPromotionAttempt(t.Context(), owner, input); err == nil {
		t.Fatal("promotion accepted another Agent incarnation's success")
	}
	input.Terminal = terminal
	restart := store.rows[input.RestartGuard.Key]
	original := restart.Value
	restart.Value = []byte("substituted restart policy proof")
	if err := repository.requireManagedPostgresPromotionAttempt(t.Context(), owner, input); err == nil {
		t.Fatal("promotion accepted different restart evidence")
	}
	restart.Value = original
	store.rows[input.ServingGuard.Key].Version = 2
	if err := repository.requireManagedPostgresPromotionAttempt(t.Context(), owner, input); err == nil {
		t.Fatal("promotion accepted rewritten serving authority")
	}
	store.rows[input.ServingGuard.Key].Version = 1
	store.rows[input.ServingGuard.Key].Value = []byte("different receipt at the requested revision")
	if err := repository.requireManagedPostgresPromotionAttempt(t.Context(), owner, input); err == nil {
		t.Fatal("promotion accepted serving data that did not match the terminal proof")
	}
}

type managedPromotionTestReader struct {
	backingServiceReader
	revision int64
	rows     map[string]*keyvalue.KeyValue
}

func (store *managedPromotionTestReader) GetMany(
	_ context.Context,
	request keyvalue.GetManyRequest,
) (*keyvalue.GetManyResult, error) {
	result := &keyvalue.GetManyResult{ReadRevision: store.revision}
	for _, key := range request.Keys {
		var value *keyvalue.KeyValue
		if row := store.rows[key]; row != nil {
			copy := *row
			copy.Value = slices.Clone(row.Value)
			value = &copy
		}
		result.Values = append(result.Values, value)
	}
	return result, nil
}

func managedPromotionFixture(t *testing.T) (ManagedPostgresInstallationSnapshot, managedPostgresPromotion) {
	t.Helper()
	at := time.Date(2026, 12, 6, 16, 0, 0, 0, time.UTC)
	oldPlan, restorePlan := ids.New(ids.KindPlan), ids.New(ids.KindPlan)
	oldPrimary, proxy := ids.New(ids.KindService), ids.New(ids.KindService)
	project, environment, service := ids.New(ids.KindProject), ids.New(ids.KindEnvironment), ids.New(ids.KindService)
	oldVolume, newVolume := ids.New(ids.KindVolume), ids.New(ids.KindVolume)
	host := ids.New(ids.KindHost)
	originalRoute := backingendpoint.ManagedRoute{
		ReleaseID:  ids.New(ids.KindDeployment),
		Generation: 1,
		Upstream:   netip.MustParseAddr("10.92.1.3"),
	}
	spare := netip.MustParseAddr("10.92.1.4")
	image := "sha256:" + strings.Repeat("a", 64)
	policy := change.RestartPolicy{Name: "unless-stopped"}
	old := change.ManagedPostgresTopology{ServiceID: service, OwnerHeadRevision: 10, RenderGeneration: 2, HostID: host,
		Proxy: change.ManagedEndpointProxy{
			ContainerID:      strings.Repeat("1", 64),
			ImageID:          image,
			StartedAt:        at.Add(time.Second),
			ServiceID:        proxy,
			ComposeName:      "gp-db-proxy-" + strings.ToLower(proxy),
			AppliedPlanID:    oldPlan,
			RenderGeneration: 2,
		},
		Primary: change.FenceTarget{
			Engine:           change.Postgres,
			ContainerID:      strings.Repeat("2", 64),
			ImageID:          image,
			StartedAt:        at.Add(time.Second),
			ProjectID:        project,
			EnvironmentID:    environment,
			ServiceID:        oldPrimary,
			ComposeName:      "gp-db-instance-" + strings.ToLower(oldPrimary),
			AppliedPlanID:    oldPlan,
			RenderGeneration: 2,
			DataVolumeID:     oldVolume,
			DataVolumeKey:    "db-" + strings.ToLower(oldVolume),
			RestartPolicy:    policy,
		},
		PrimaryStorage: change.PostgresStorageIdentity{Device: 1, Inode: 2}, PrimaryArtifactID: ids.New(ids.KindConfig),
		PrimaryArtifactSHA256: strings.Repeat("a", 64), PrimaryEndpointID: strings.Repeat("3", 64),
		ConsumerNetwork: change.ManagedEndpointNetwork{
			ID:       ids.New(ids.KindNetwork),
			DockerID: strings.Repeat("4", 64),
		},
		ConsumerEndpointID: strings.Repeat("5", 64), ConsumerIP: netip.MustParseAddr("10.92.2.3"),
		UpstreamNetwork: change.ManagedEndpointNetwork{ID: ids.New(ids.KindNetwork), DockerID: strings.Repeat("6", 64)},
		UpstreamSubnet:  netip.MustParsePrefix("10.92.1.0/29"), ProxyUpstreamEndpointID: strings.Repeat("7", 64),
		ProxyUpstreamIP: netip.MustParseAddr(
			"10.92.1.2",
		), SpareIP: spare, Route: originalRoute, Port: 5432, ObservedAt: at.Add(2 * time.Second)}
	manifestDigest := func(route backingendpoint.ManagedRoute) string {
		t.Helper()
		manifest, err := backingendpoint.RenderManagedProxy(route.ReleaseID, route.Generation, old.Port, route.Upstream)
		if err != nil {
			t.Fatal(err)
		}
		return managedPromotionSHA(manifest)
	}
	old.ConfigSHA256 = manifestDigest(old.Route)
	previous, err := old.Reference(oldPlan)
	if err != nil {
		t.Fatal(err)
	}
	newReference := func(id string) workexecution.Input {
		return workexecution.Input{ID: id, SHA256: strings.Repeat("b", 64)}
	}
	artifact := newReference(ids.New(ids.KindPlan))
	plan := change.Plan{
		ID:              restorePlan,
		BackingProject:  project,
		Environment:     environment,
		Service:         service,
		Mode:            change.Managed,
		Operation:       change.RestoreInstance,
		RecoveryPoint:   ids.New(ids.KindRecoveryPoint),
		RestoreArtifact: &artifact,
		PriorRuntime:    &previous,
		PriorVolume:     oldVolume,
		CandidateInput:  newReference(ids.New(ids.KindPlan)),
		CandidateVolume: newVolume,
		Consumers:       newReference(ids.New(ids.KindPlan)),
		EndpointEpoch:   1,
	}
	planRef, err := plan.Reference()
	if err != nil {
		t.Fatal(err)
	}
	replacement, newRoute := ids.New(
		ids.KindService,
	), backingendpoint.ManagedRoute{
		ReleaseID:  ids.New(ids.KindDeployment),
		Generation: 2,
		Upstream:   spare,
	}
	authority := change.ManagedEndpointAuthority{
		Plan:               planRef,
		HostID:             host,
		Original:           change.RuntimeGeneration{Runtime: previous, VolumeID: oldVolume},
		OriginalVolumeKey:  old.Primary.DataVolumeKey,
		CandidateInput:     plan.CandidateInput,
		CandidateVolumeID:  newVolume,
		CandidateServiceID: replacement,
		CandidateComposeName: "gp-db-instance-" + strings.ToLower(
			replacement,
		),
		CandidateRenderGeneration: 3,
		Proxy:                     old.Proxy,
		ConsumerNetwork:           old.ConsumerNetwork,
		ConsumerEndpointID:        old.ConsumerEndpointID,
		ConsumerIP:                old.ConsumerIP,
		UpstreamNetwork:           old.UpstreamNetwork,
		Transition: backingendpoint.ManagedTransition{
			ServiceID: service,
			Port:      old.Port,
			Before:    old.Route,
			After:     newRoute,
		},
	}
	endpoint, err := authority.Reference(plan)
	if err != nil {
		t.Fatal(err)
	}
	physicalNetwork, err := networkname.New(old.UpstreamNetwork.ID)
	if err != nil {
		t.Fatal(err)
	}
	dormant := executionplan.DormantBackingCandidate{
		Input:          plan.CandidateInput,
		ArtifactID:     ids.New(ids.KindConfig),
		ContainerID:    strings.Repeat("8", 64),
		LocalImageID:   image,
		ConfigSHA256:   [32]byte{1},
		DataVolumeID:   newVolume,
		DataDockerName: "gp_vol_" + strings.ToLower(newVolume),
		DataDevice:     1,
		DataInode:      4,
	}
	candidate, err := dormant.Generation()
	if err != nil {
		t.Fatal(err)
	}
	switchProof := workexecution.Input{ID: restorePlan, SHA256: managedPromotionSHA([]byte("committed switch receipt"))}
	attemptID := ids.New(ids.KindAttempt)
	serving := ManagedPostgresCommittedServing{ArtifactSHA256: strings.Repeat("d", 64), RestartPolicy: policy,
		RestartProof: workexecution.Input{
			ID:     restorePlan,
			SHA256: managedPromotionSHA([]byte("committed restart receipt")),
		},
		SwitchProof: switchProof, Witness: environmentprojection.BackingPostgresRestoreWitness{AttemptID: attemptID, GrantRevision: 19,
			Observation: executionplan.PostgresServingObservation{ServerVersion: "16.13",
				Candidate: executionplan.StartedBackingPostgresCandidate{
					Prepared:   dormant,
					StartedAt:  at.Add(10 * time.Second),
					Network:    physicalNetwork,
					NetworkID:  old.UpstreamNetwork.DockerID,
					EndpointID: strings.Repeat("9", 64),
					Address:    spare.String(),
				},
				PostmasterStartedAt: at.Add(11 * time.Second), ObservedAt: at.Add(13 * time.Second)}}}
	servingProof, err := serving.Reference(planRef)
	if err != nil {
		t.Fatal(err)
	}
	cutover, err := plan.NewCutover(planRef)
	if err != nil {
		t.Fatal(err)
	}
	for index := 0; index < 6; index++ {
		cutover, err = cutover.Begin(plan)
		if err != nil {
			t.Fatal(err)
		}
		effect := *cutover.Pending
		receipt := change.Receipt{
			Effect:                effect,
			Observed:              effect.Target,
			Proof:                 newReference(ids.New(ids.KindPlan)),
			ObservedEndpointEpoch: effect.EndpointEpoch,
		}
		switch effect.Step {
		case change.VerifyCandidate:
			receipt.Observed, receipt.Proof = candidate, candidate.Runtime
		case change.SwitchEndpoint:
			receipt.Proof = switchProof
		case change.VerifyServing:
			receipt.Proof = servingProof
		}
		cutover, err = cutover.Acknowledge(plan, receipt)
		if err != nil {
			t.Fatal(err)
		}
	}
	newAttempt := func(input, result workexecution.Input, started, finished time.Time) workexecution.Attempt {
		return workexecution.Attempt{
			ID:         ids.New(ids.KindAttempt),
			TaskID:     ids.New(ids.KindTask),
			WorkItemID: ids.New(ids.KindWorkItem),
			Number:     1,
			Executor: workexecution.Identity{
				Executor:   workexecution.Agent,
				HostID:     host,
				AgentID:    ids.New(ids.KindAgent),
				Generation: 1,
			},
			Direction:  workexecution.Forward,
			Input:      input,
			AssignedAt: started,
			StartedAt:  &started,
			FinishedAt: &finished,
			Deadline:   finished.Add(time.Hour),
			Outcome:    workexecution.Succeeded,
			Result:     &result,
		}
	}
	current := ManagedPostgresInstallationSnapshot{Installation: ManagedPostgresInstallation{Topology: old,
		InstalledBy: newAttempt(
			newReference(oldPlan),
			previous,
			at,
			at.Add(3*time.Second),
		)}, Reference: previous, Revision: 12, Version: 1,
		Conditions: []keyvalue.Condition{{Key: ManagedPostgresInstallationKey(project), ModRevision: 12}}}
	record := managedPostgresPromotion{
		Previous: ManagedPostgresPreviousInstallation{
			Topology:  old,
			Reference: previous,
			Revision:  12,
			Version:   1,
		},
		Plan:            plan,
		Authority:       authority,
		Cutover:         cutover,
		Serving:         serving,
		Terminal:        newAttempt(planRef, servingProof, at.Add(5*time.Second), at.Add(14*time.Second)),
		HeadRevision:    10,
		SwitchRevision:  18,
		ServingRevision: 20,
		RestartRevision: 22,
		Switch: change.ManagedEndpointSwitchReport{
			GrantRevision:    16,
			DispatchRevision: 17,
			Authority:        endpoint,
			Original:         authority.Original,
			Candidate:        candidate,
			Proxy:            old.Proxy,
			Observation: backingendpoint.ManagedObservation{
				ActiveGeneration:  2,
				RestartGeneration: 2,
				SavedGeneration:   2,
			},
			ConfigSHA256: manifestDigest(newRoute),
			ObservedAt:   at.Add(12 * time.Second),
		},
	}
	record.Terminal.ID = attemptID
	return current, record
}
