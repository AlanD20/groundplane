package app

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"

	"github.com/AlanD20/groundplane/internal/app/controllerbackup"
	"github.com/AlanD20/groundplane/internal/app/gitdeliveryplatform"
	"github.com/AlanD20/groundplane/internal/app/hostplatform"
	"github.com/AlanD20/groundplane/internal/app/operatorchatplatform"
	"github.com/AlanD20/groundplane/internal/app/publicingressplatform"
	"github.com/AlanD20/groundplane/internal/app/servicereadplatform"
	"github.com/AlanD20/groundplane/internal/app/softwareplatform"
	commonrunner "github.com/AlanD20/groundplane/internal/common/runner"
	channeltransport "github.com/AlanD20/groundplane/internal/controller/agentchannel/transport"
	"github.com/AlanD20/groundplane/internal/controller/attachments"
	"github.com/AlanD20/groundplane/internal/controller/blueprint"
	"github.com/AlanD20/groundplane/internal/controller/blueprintrelease"
	"github.com/AlanD20/groundplane/internal/controller/environmentdns"
	"github.com/AlanD20/groundplane/internal/controller/handlers"
	"github.com/AlanD20/groundplane/internal/controller/hierarchydeletion"
	"github.com/AlanD20/groundplane/internal/controller/hostterminal"
	"github.com/AlanD20/groundplane/internal/controller/imagedelivery"
	networkcontroller "github.com/AlanD20/groundplane/internal/controller/network"
	"github.com/AlanD20/groundplane/internal/controller/releaseoperation"
	"github.com/AlanD20/groundplane/internal/controller/remotehost"
	"github.com/AlanD20/groundplane/internal/controller/scheduler"
	"github.com/AlanD20/groundplane/internal/controller/secretvalue"
	"github.com/AlanD20/groundplane/internal/controller/serviceterminal"
	"github.com/AlanD20/groundplane/internal/controller/taskalerts"
	"github.com/AlanD20/groundplane/internal/controller/taskdependencies"
	"github.com/AlanD20/groundplane/internal/controller/taskinspection"
	taskoperations "github.com/AlanD20/groundplane/internal/controller/tasks"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentoperations"
	"github.com/AlanD20/groundplane/internal/infra/etcd/componentwork"
	"github.com/AlanD20/groundplane/internal/infra/etcd/controllersoftware"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprovision"
	"github.com/AlanD20/groundplane/internal/infra/etcd/etcdconfiguration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/executiondiagnostics"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hostbindings"
	"github.com/AlanD20/groundplane/internal/infra/etcd/imageoperations"
	"github.com/AlanD20/groundplane/internal/infra/etcd/runnerwork"
	activationrecord "github.com/AlanD20/groundplane/internal/infra/etcd/softwareactivation"
	preparationrecord "github.com/AlanD20/groundplane/internal/infra/etcd/softwarepreparation"
)

type controllerHTTPDependencies struct {
	acceptedPreparations    []taskdependencies.Registration
	bootstrap               controllerBootstrapComposition
	store                   etcd.EnvironmentBlueprintStore
	authority               controllerAuthorityComposition
	dataServices            controllerDataComposition
	execution               controllerExecutionComposition
	platform                *hostplatform.Platform
	software                *softwareplatform.Composition
	images                  *imagedelivery.Service
	agentRuntime            *channeltransport.Runtime
	blueprintReleases       *blueprintrelease.Service
	runner                  *controllerRunnerComposition
	backup                  *controllerBackupComposition
	hierarchy               *controllerHierarchyMutations
	connectors              *controllerConnectorComposition
	backingServiceMutations handlers.BackingServiceMutator
	componentReads          handlers.ComponentReader
	componentMutations      handlers.ComponentMutator
	network                 *networkcontroller.Service
	serviceMutations        handlers.ServiceMutator
	releaseGroupMutations   handlers.ReleaseGroupMutator
	releaseOperations       *releaseoperation.Service
	scriptMutations         handlers.ScriptMutator
	entryMutations          handlers.EntryMutator
	secretMutations         handlers.SecretMutator
	secretDeletions         handlers.SecretDeleter
	volumeMutations         handlers.VolumeMutator
	environmentBlueprints   *blueprint.Service
	hierarchyDeletions      *hierarchydeletion.Service
	attachMutations         *attachments.MutationService
	remoteHosts             *remotehost.Service
	registration            *remotehost.RegistrationService
	registrationOrigin      string
	registrationPin         string
}

func newControllerHTTPComposition(
	ctx context.Context,
	dependencies controllerHTTPDependencies,
) (controller *Controller, _ error) {
	// Before ownership transfers to the Controller and its HTTP server,
	// unwind acquired resources in reverse order on initialization failure.
	defer func() {
		if controller == nil {
			_ = dependencies.platform.Close()
		}
	}()
	alerts, alertWorker, err := taskalerts.NewRuntime(
		dependencies.store,
		dependencies.authority.idempotency,
		dependencies.authority.intentCoordinator,
		secretvalue.NewControllerKeyCipher(dependencies.authority.controllerKey),
		dependencies.bootstrap.logger,
	)
	if err != nil {
		return nil, fmt.Errorf("controller: initialize Task alerts: %w", err)
	}
	environmentDNS, err := environmentdns.NewService(dependencies.authority.environmentBlueprintRecords,
		dependencies.authority.idempotency, dependencies.authority.intentCoordinator)
	if err != nil {
		return nil, fmt.Errorf("controller: initialize Environment DNS: %w", err)
	}
	edgeChecks, err := newControllerEdgeCheckService(dependencies)
	if err != nil {
		return nil, fmt.Errorf("controller: initialize Tunnel connection checks: %w", err)
	}
	dnsChecks, err := newControllerDNSCheckService(dependencies)
	if err != nil {
		return nil, fmt.Errorf("controller: initialize DNS connection checks: %w", err)
	}
	backingChecks, err := newControllerBackingCheckService(dependencies)
	if err != nil {
		return nil, fmt.Errorf("controller: initialize Backing access checks: %w", err)
	}
	terminalInactivity, err := dependencies.bootstrap.config.ParsedHostTerminalInputInactivity()
	if err != nil {
		return nil, fmt.Errorf("controller: initialize host terminal policy: %w", err)
	}
	hostTerminals, err := hostterminal.New(commonrunner.New(dependencies.bootstrap.logger), terminalInactivity)
	if err != nil {
		return nil, fmt.Errorf("controller: initialize host terminal service: %w", err)
	}
	defer func() {
		if controller == nil {
			_ = hostTerminals.Close()
		}
	}()
	authority, bootstrap, software := dependencies.authority, dependencies.bootstrap, dependencies.software
	gitRuntime, err := gitdeliveryplatform.NewRuntime(ctx, gitdeliveryplatform.RuntimeDependencies{
		Config: bootstrap.config, Store: dependencies.store, Admission: dependencies.platform.Upgrades,
		Cipher:  secretvalue.NewControllerKeyCipher(dependencies.authority.controllerKey),
		Intents: dependencies.authority.intentCoordinator, Replays: dependencies.authority.idempotency,
		Accepted: dependencies.authority.acceptedActions, Images: dependencies.images,
		Releases: dependencies.releaseOperations, Ledger: dependencies.authority.releaseLedger,
		Runner: dependencies.runner.lifecycle, Maintenance: dependencies.runner.maintenance,
		Logger: dependencies.bootstrap.logger, Interval: dependencies.bootstrap.tick,
	})
	if err != nil {
		return nil, fmt.Errorf("controller: initialize GitHub deployment and Runner access: %w", err)
	}
	backingRestore, err := controllerbackup.NewBackingRestore(dependencies.store, bootstrap.config,
		dependencies.dataServices.backupRuntimeRecords, dependencies.agentRuntime.Registry, authority.intentCoordinator,
		authority.acceptedActions, authority.idempotency, dependencies.execution.attachFactValues.ResolveBackupIdentity,
		dependencies.execution.planResolver.SelectServiceProxyImageForPlatform)
	if err != nil {
		return nil, fmt.Errorf("controller: initialize Backing Service restore: %w", err)
	}
	acceptedPreparations := slices.Concat(dependencies.acceptedPreparations, edgeChecks.AcceptedPreparations(),
		dnsChecks.AcceptedPreparations(), backingChecks.AcceptedPreparations(), backingRestore.Preparations,
		backingRestore.DatabaseReplacementPreparations)
	publicIngress, err := publicingressplatform.NewController(
		bootstrap.publicIngress, bootstrap.componentCatalog, dependencies.store, authority.releaseLedger,
		authority.acceptedActions, authority.idempotency, authority.intentCoordinator, bootstrap.logger,
		dependencies.agentRuntime.Registry, dependencies.blueprintReleases, gitRuntime.AuthorizeGitForward,
	)
	if err != nil {
		return nil, fmt.Errorf("controller: initialize public ingress: %w", err)
	}
	remote, managedGit, err := gitRuntime.ConfigureDeployment(publicIngress, gitdeliveryplatform.DeploymentOwners{
		Store:     dependencies.store,
		Hosts:     dependencies.remoteHosts,
		Submitter: authority.acceptedActions,
		Intents:   authority.intentCoordinator,
		Replays:   authority.idempotency,
		Ledger:    authority.releaseLedger,

		Releases:      dependencies.releaseOperations,
		VolumeRoot:    bootstrap.config.Storage.VolumeRoot,
		Registry:      bootstrap.managedGitRegistry,
		RemoteTLS:     bootstrap.config.RemoteAgent,
		Sessions:      dependencies.agentRuntime.Registry,
		PreviewValues: dependencies.execution.materializationResolver,
		Preview: gitdeliveryplatform.PreviewOwners{
			Hierarchy:    authority.hierarchyRecords,
			Deletions:    dependencies.hierarchyDeletions,
			Environments: dependencies.hierarchy.environmentMutations,
			Services:     dependencies.serviceMutations,
			Routes:       dependencies.network,
		},
	})
	if err != nil {
		return nil, fmt.Errorf("controller: %w", err)
	}
	acceptedPreparations, extensions := hostplatform.DeploymentWork(
		gitRuntime, publicIngress, remote, dependencies.agentRuntime, acceptedPreparations,
	)
	workRuntime, err := dependencies.platform.NewWorkExecution(hostplatform.ExecutionDependencies{
		AcceptedPreparations: acceptedPreparations,
		Extensions:           extensions,
		BackupSecrets:        dependencies.execution.backupSecrets,
		Hierarchy:            dependencies.hierarchyDeletions,
		AttachFacts:          dependencies.execution.attachFactValues,
		BackupRemoval:        dependencies.backup.cleanup,
		Keys:                 dependencies.backup.keys,
		ScriptArtifacts:      dependencies.execution.scriptArtifacts,
		Releases:             dependencies.blueprintReleases,
		CapturedFiles:        dependencies.execution.materializationResolver,
		Blueprints:           dependencies.environmentBlueprints,
		Entries:              dependencies.environmentBlueprints,
		Definitions:          dependencies.environmentBlueprints,
		Images:               dependencies.images, RunnerChecks: dependencies.runner.checkExecutor, RunnerSoftware: dependencies.runner.softwareExecutor,
		RunnerLifecycle: dependencies.runner.lifecycle,
	})
	if err != nil {
		return nil, fmt.Errorf("controller: initialize execution storage: %w", err)
	}
	executionQueue := workRuntime.Queue
	taskMutations, err := taskoperations.NewRetryService(executionQueue, workRuntime.Retries,
		dependencies.authority.idempotency, dependencies.authority.intentCoordinator)
	if err != nil {
		return nil, fmt.Errorf("controller: initialize execution Retry: %w", err)
	}
	taskAborts, err := taskoperations.NewAbortService(executionQueue)
	if err != nil {
		return nil, fmt.Errorf("controller: initialize Task abort service: %w", err)
	}
	imageRecords, err := imageoperations.NewRepository(dependencies.store)
	if err != nil {
		return nil, fmt.Errorf("controller: initialize image execution inspection: %w", err)
	}
	executionDiagnostics, err := executiondiagnostics.New(dependencies.store, executionQueue)
	if err != nil {
		return nil, fmt.Errorf("controller: initialize execution diagnostics: %w", err)
	}
	hierarchyInspection, err := etcd.NewHierarchyDeletionRepository(dependencies.store)
	if err != nil {
		return nil, fmt.Errorf("controller: initialize removal inspection: %w", err)
	}
	componentInspection, err := componentwork.NewInputRepository(dependencies.store)
	if err != nil {
		return nil, fmt.Errorf("controller: initialize Component inspection: %w", err)
	}
	runnerInspection, err := runnerwork.NewRepository(dependencies.store)
	if err != nil {
		return nil, fmt.Errorf("controller: initialize Runner inspection: %w", err)
	}
	etcdInspection, err := etcdconfiguration.New(dependencies.store)
	if err != nil {
		return nil, fmt.Errorf("controller: initialize etcd activation inspection: %w", err)
	}
	preparationInspection, err := preparationrecord.NewRepository(dependencies.store)
	if err != nil {
		return nil, fmt.Errorf("controller: initialize software preparation inspection: %w", err)
	}
	controllerInspection, err := controllersoftware.New(dependencies.store)
	if err != nil {
		return nil, fmt.Errorf("controller: initialize Controller activation inspection: %w", err)
	}
	agentInspection, err := agentoperations.New(dependencies.store)
	if err != nil {
		return nil, fmt.Errorf("controller: initialize Agent lifecycle inspection: %w", err)
	}
	activationInspection, err := activationrecord.NewRepository(dependencies.store)
	if err != nil {
		return nil, fmt.Errorf("controller: initialize software staging inspection: %w", err)
	}

	environmentInspection, err := environmentprovision.NewRepository(dependencies.store)
	if err != nil {
		return nil, fmt.Errorf("controller: initialize Environment provisioning inspection: %w", err)
	}
	taskInspection, err := taskinspection.New(
		executionQueue,
		imageRecords,
		executionDiagnostics,
		workRuntime.Retries,
		hierarchyInspection,
		componentInspection,
		runnerInspection,
		etcdInspection,
		preparationInspection,
		controllerInspection,
		agentInspection,
		activationInspection,
		environmentInspection,
	)
	if err != nil {
		return nil, fmt.Errorf("controller: initialize Task inspection: %w", err)
	}
	serviceReads, err := servicereadplatform.New(ctx, servicereadplatform.Dependencies{
		Hierarchy: dependencies.authority.hierarchyRecords, Services: dependencies.dataServices.serviceRecords,
		Zones: dependencies.dataServices.zoneRecords, Releases: dependencies.authority.releaseLedger,
		Agents: dependencies.authority.agents, Channel: dependencies.agentRuntime.Registry,
		Backing: dependencies.dataServices.backingServiceReads, Consumers: dependencies.execution.attachRecords,
		Logger: dependencies.bootstrap.logger,
	})
	if err != nil {
		return nil, fmt.Errorf("controller: initialize Service reads: %w", err)
	}
	defer func() {
		if controller == nil {
			_ = serviceReads.Close()
		}
	}()
	remoteHostOperator := remote.HostOperator(dependencies.registration, dependencies.registrationOrigin,
		dependencies.registrationPin, dependencies.agentRuntime.Registry)
	operatorChat, operatorReference, chatResources, err := operatorchatplatform.Open(
		ctx,
		operatorchatplatform.Dependencies{
			Origin: dependencies.bootstrap.config.OperatorChat.Origin, Store: dependencies.store,
			Console: dependencies.bootstrap.console.Store,
			Host:    dependencies.platform.Host, Remote: remoteHostOperator,
			Key: dependencies.authority.controllerKey, Logger: dependencies.bootstrap.logger,
			Disk:      dependencies.agentRuntime.Registry,
			Hierarchy: dependencies.authority.hierarchyService, Environments: serviceReads.Environments,
			Services: serviceReads.Services, Observations: serviceReads.Observations,
			Logs: serviceReads.Logs, Tasks: taskInspection,
			ReleaseReads: dependencies.authority.releaseLedger, Releases: dependencies.releaseOperations,
			MoveReview: serviceReads.Services, Blueprints: dependencies.environmentBlueprints,
			Preparations: dependencies.software.Preparations, Activation: dependencies.software.Activations,
		},
		dependencies.agentRuntime.Registry,
	)
	if err != nil {
		return nil, fmt.Errorf("controller: initialize operator chat: %w", err)
	}
	defer func() {
		if controller == nil {
			_ = chatResources.Close()
		}
	}()
	options := handlers.Options{
		OperatorChat:               operatorChat,
		RemoteAgentSetup:           bootstrap.agentSetup.WithSoftware(dependencies.platform.AgentReads, software),
		GitDelivery:                gitRuntime.HTTPGitDelivery(),
		GitHubAppRegistration:      gitRuntime.Registration,
		PublicIngress:              publicIngress.Operator,
		RunnerScopedMigration:      gitRuntime.Migration,
		RunnerCLIGrants:            gitRuntime.CLIGrants,
		RemoteHosts:                remoteHostOperator,
		RemoteImages:               remote.Fetch,
		RunnerListener:             gitRuntime.RunnerAPI,
		RunnerRegistryListener:     gitRuntime.Registry,
		ManagedGitRegistryListener: managedGit,
		GitHubWebhookListener:      gitRuntime.Webhooks,
		HostIdentity: func(ctx context.Context) (string, error) {
			identity, err := hostbindings.ReadLocalIdentity(ctx, dependencies.store, 0)
			return identity.Record, err
		},
		Host: dependencies.platform.Host, HostTerminals: hostTerminals, Monitoring: serviceReads.Monitoring,
		ServiceTerminals: serviceterminal.New(
			serviceReads.Services,
			dependencies.authority.releaseLedger,
			dependencies.agentRuntime.Registry,
			hostTerminals,
		),
		ControllerConfig: dependencies.bootstrap.controllerConfig,
		EtcdConfig:       dependencies.bootstrap.etcdLifecycle.Configuration(), EtcdConfigApplier: dependencies.platform.EtcdConfig,
		ControllerUpdates: dependencies.platform.Upgrades,
		SoftwarePreparer:  dependencies.software.Preparations, SoftwareReleases: dependencies.software.Releases,
		SoftwareActivator: dependencies.software.Activations,
		Images:            dependencies.images,
		OnHTTPReady: func() {
			gitRuntime.MarkHTTPReady()
			dependencies.platform.Readiness.MarkHTTPReady()
		},
		MutationAdmission: dependencies.platform.Upgrades,
		StorageAdmission:  dependencies.bootstrap.storageMaintenance,
		Agents:            dependencies.platform.AgentReads, AgentMutations: dependencies.platform.AgentMutations,
		Tenants:                 dependencies.authority.hierarchyService,
		Projects:                dependencies.authority.hierarchyService,
		ProjectMutations:        dependencies.hierarchy.projectMutations,
		ProjectChanges:          dependencies.hierarchy.projectChanges,
		BackingServices:         dependencies.dataServices.backingServiceReads,
		BackingServiceMutations: dependencies.backingServiceMutations,
		Components:              dependencies.componentReads,
		ComponentMutations:      dependencies.componentMutations,
		Environments:            serviceReads.Environments,
		Services:                serviceReads.Services,
		ServiceObservations:     serviceReads.Observations,
		ServiceMutations:        dependencies.serviceMutations,
		Zones:                   dependencies.network,
		ZoneMutations:           dependencies.network,
		Routes:                  dependencies.network,
		RouteMutations:          dependencies.network,
		ReleaseGroups:           dependencies.authority.releaseGroups,
		ReleaseGroupMutations:   dependencies.releaseGroupMutations,
		Releases:                dependencies.authority.releaseLedger,
		ReleaseOperations:       dependencies.releaseOperations,
		Scripts:                 dependencies.dataServices.scriptReads,
		ScriptMutations:         dependencies.scriptMutations,
		Entries:                 dependencies.dataServices.entryReads,
		EntryMutations:          dependencies.entryMutations,
		Secrets:                 dependencies.dataServices.secretReads,
		SecretMutations:         dependencies.secretMutations,
		SecretDeletions:         dependencies.secretDeletions,
		Connectors:              dependencies.dataServices.connectorReads,
		ConnectorMutations:      dependencies.connectors.mutations,
		ConnectorDeletions:      dependencies.connectors.deletions,
		ConnectorChecks:         dependencies.connectors.checks,
		Runners:                 dependencies.authority.runnerRecords,
		RunnerProvisioning:      dependencies.runner.provisioning,
		RunnerChecks:            dependencies.runner.checks, RunnerSoftware: dependencies.runner.software,
		RunnerMutations:        dependencies.runner.mutations,
		RunnerRemovals:         dependencies.runner.removals,
		BackupPolicies:         dependencies.backup.policies,
		BackupPolicyMutations:  dependencies.backup.policies,
		BackingBackupPolicies:  dependencies.backup.policies,
		BackingInstanceRestore: backingRestore.Routes, BackingPostgresRollback: backingRestore.Rollback,
		BackingDatabaseReplacement:   backingRestore.DatabaseReplacement,
		BackingPostgresRuntimeChange: backingRestore.RuntimeChange,
		ManagedPostgresAdoption:      backingRestore.ManagedAdoption,
		RecoveryPoints:               dependencies.backup.points,
		BackingRecoveryPoints:        dependencies.backup.points,
		RecoveryPointRemover:         dependencies.backup.retention,
		BackupRuns:                   dependencies.backup.runs,
		BackupRestores:               dependencies.backup.restores,
		BackupRestorePreviews:        dependencies.backup.restores,
		BackupKeyMutations:           dependencies.backup.keys,
		BackupKeyExports:             dependencies.backup.keys,
		Volumes:                      dependencies.dataServices.volumeReads,
		VolumeMutations:              dependencies.volumeMutations,
		EnvironmentMutations:         dependencies.hierarchy.environmentMutations,
		EnvironmentChanges:           dependencies.hierarchy.environmentChanges,
		EnvironmentBlueprints:        dependencies.environmentBlueprints,
		HierarchyDeletions:           dependencies.hierarchyDeletions,
		AttachMutations:              dependencies.attachMutations,
		AttachFacts:                  dependencies.execution.attachFactReads,
		BackingChecks:                backingChecks,
		EdgeChecks:                   edgeChecks,
		DNSChecks:                    dnsChecks,
		EnvironmentDNS:               environmentDNS,
		TaskMutations:                taskMutations,
		TaskAborts:                   taskAborts,
		TaskInspection:               taskInspection,
		TaskAlerts:                   alerts,
		AgentTaskWake:                dependencies.agentRuntime.Registry.WakeTaskDispatch,
		TenantMutations:              dependencies.hierarchy.tenantMutations,
		TenantChanges:                dependencies.hierarchy.tenantChanges,
		Console:                      dependencies.bootstrap.console.Assets,
		Logs:                         serviceReads.Logs,
	}
	options = publicIngress.WithServiceMove(options, remote, serviceReads.Services, dependencies.releaseOperations)
	server := handlers.New(dependencies.store, dependencies.bootstrap.logger, options)
	if operatorReference != nil {
		raw, err := json.Marshal(server.API.OpenAPI())
		if err == nil {
			err = operatorReference.AddOpenAPI(raw)
		}
		if err != nil {
			return nil, fmt.Errorf("controller: initialize operator chat API reference: %w", err)
		}
	}
	if err := dependencies.platform.BindConsole(ctx, server.BindConsole); err != nil {
		return nil, fmt.Errorf("controller: bind verified Console release: %w", err)
	}
	maintenanceScheduler := scheduler.New(
		dependencies.bootstrap.logger, dependencies.platform.Upgrades, dependencies.bootstrap.tick,
		dependencies.authority.tasks, dependencies.authority.idempotency.Retention,
		dependencies.dataServices.serviceDesiredRevisionRecords,
		dependencies.backup.schedules, dependencies.backup.retention, dependencies.backup.orphans,
	)
	maintenanceScheduler.ConfigureMaintenance(dependencies.bootstrap.storageMaintenance)
	maintenanceScheduler.ConfigureStorageAdmission(dependencies.bootstrap.storageMaintenance)
	return &Controller{
		Config:          dependencies.bootstrap.config,
		Logger:          dependencies.bootstrap.logger,
		server:          server,
		agent:           dependencies.agentRuntime,
		scheduler:       maintenanceScheduler,
		monitoring:      serviceReads,
		workExecution:   workRuntime,
		gitDelivery:     gitRuntime.Run,
		taskAlerts:      alertWorker,
		localAgent:      dependencies.platform,
		attachMutations: dependencies.attachMutations,
		container:       dependencies.platform,
		etcdContainer:   dependencies.bootstrap.etcdLifecycle,
		store:           dependencies.store,
		chatResources:   chatResources,
	}, nil
}
