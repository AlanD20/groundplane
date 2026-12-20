// Package handlers owns the Controller's HTTP boundary: request validation,
// public response projection, streaming and Console asset delivery. Capability
// services own the operations invoked by these routes.
package handlers

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"

	environmentcapability "github.com/AlanD20/groundplane/internal/controller/environment"
	"github.com/AlanD20/groundplane/internal/controller/hostterminal"
	servicelogs "github.com/AlanD20/groundplane/internal/controller/servicelogs"
	"github.com/AlanD20/groundplane/internal/controller/serviceterminal"
	"github.com/AlanD20/groundplane/internal/controller/taskalerts"
	"github.com/AlanD20/groundplane/internal/controller/taskinspection"
	etcdstore "github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/danielgtaylor/huma/v2"
	"github.com/danielgtaylor/huma/v2/adapters/humago"
)

// Server holds everything a request handler needs. Construct once in
// cmd/controller and pass down; handlers are methods on *Server so they
// share the store/logger without globals.
type Server struct {
	Store                      etcdstore.Store
	Logger                     *slog.Logger
	Mux                        *http.ServeMux
	API                        huma.API
	onHTTPReady                func()
	mutationAdmission          MutationAdmission
	storageAdmission           StorageAdmission
	runnerListener             *RunnerListener
	runnerRegistryListener     *RunnerListener
	managedGitRegistryListener *RunnerListener
	githubWebhookListener      *RunnerListener
	hostIdentity               func(context.Context) (string, error)

	host                    HostReader
	hostTerminals           *hostterminal.Manager
	controllerConfig        NativeConfigStore
	remoteAgentSetup        RemoteAgentSetup
	taskAlerts              *taskalerts.Service
	etcdConfig              NativeConfigStore
	etcdConfigApplier       EtcdConfigApplier
	controllerUpdates       ControllerUpdater
	softwarePreparer        SoftwarePreparer
	softwareActivator       SoftwareActivator
	softwareReleases        SoftwareReleaseReader
	images                  ImageFetcher
	agents                  AgentReader
	agentMutations          AgentMutator
	tenants                 TenantReader
	tenantMutations         TenantMutator
	tenantChanges           TenantChanger
	projects                ProjectReader
	projectMutations        ProjectMutator
	projectChanges          ProjectChanger
	backingServices         BackingServiceReader
	backingServiceMutations BackingServiceMutator
	components              ComponentReader
	componentMutations      ComponentMutator
	environments            *environmentcapability.Reader
	services                ServiceReader
	serviceObservations     ServiceObserver
	serviceMutations        ServiceMutator
	releaseGroups           ReleaseGroupReader
	releaseGroupMutations   ReleaseGroupMutator
	releases                ReleaseReader
	releaseGitProvenance    releaseGitProvenanceReader
	releaseOperations       ReleaseOperator
	serviceMoves            ServiceMover
	serviceMoveReviews      ServiceMoveReviewer
	zones                   ZoneReader
	zoneMutations           ZoneMutator
	routeReads              RouteReader
	routeMutations          RouteMutator
	scriptReads             ScriptReader
	scriptMutations         ScriptMutator
	entries                 EntryReader
	entryMutations          EntryMutator
	secrets                 SecretReader
	secretMutations         SecretMutator
	secretDeletions         SecretDeleter
	connectors              ConnectorReader
	connectorMutations      ConnectorMutator
	connectorDeletions      ConnectorDeleter
	connectorChecks         ConnectorChecker
	runners                 RunnerReader
	runnerProvisioning      RunnerProvisioner
	runnerMutations         RunnerMutator
	runnerRemovals          RunnerRemover
	runnerChecks            RunnerChecker
	runnerSoftware          RunnerSoftware
	backupPolicies          BackupPolicyReader
	backupPolicyMutations   BackupPolicyMutator
	backingBackupPolicies   BackingBackupPolicyService
	recoveryPoints          RecoveryPointReader
	backingRecoveryPoints   BackingRecoveryPointReader
	recoveryPointRemover    RecoveryPointRemover
	backupRuns              BackupRunMutator
	backupRestores          BackupRestorer
	backupRestorePreviews   BackupRestorePreviewer
	backupKeyMutations      BackupKeyMutator
	backupKeyExports        BackupKeyExporter
	volumes                 VolumeReader
	volumeMutations         VolumeMutator
	environmentMutations    EnvironmentMutator
	environmentChanges      EnvironmentChanger
	environmentBlueprints   EnvironmentBlueprintService
	hierarchyDeletions      HierarchyDeletionService
	attachMutations         AttachMutator
	attachFacts             AttachFactReader
	backingChecks           BackingChecker
	edgeChecks              EdgeChecker
	dnsChecks               DNSChecker
	environmentDNS          EnvironmentDNSService
	taskMutations           TaskRetrier
	taskAborts              TaskAborter
	taskInspection          *taskinspection.Service
	controllerTaskWake      func()
	agentTaskWake           func()
	console                 ConsoleAssets
	logs                    *servicelogs.Service
	monitoring              MonitoringReader
	serviceTerminals        *serviceterminal.Service
	routePolicies           map[string]routePolicy
}

type Options struct {
	OperatorChat                 OperatorChatOptions
	OnHTTPReady                  func()
	MutationAdmission            MutationAdmission
	StorageAdmission             StorageAdmission
	Host                         HostReader
	HostTerminals                *hostterminal.Manager
	ServiceTerminals             *serviceterminal.Service
	ControllerConfig             NativeConfigStore
	RemoteAgentSetup             RemoteAgentSetup
	TaskAlerts                   *taskalerts.Service
	EtcdConfig                   NativeConfigStore
	EtcdConfigApplier            EtcdConfigApplier
	ControllerUpdates            ControllerUpdater
	SoftwarePreparer             SoftwarePreparer
	SoftwareActivator            SoftwareActivator
	SoftwareReleases             SoftwareReleaseReader
	Images                       ImageFetcher
	Agents                       AgentReader
	AgentMutations               AgentMutator
	Tenants                      TenantReader
	TenantMutations              TenantMutator
	TenantChanges                TenantChanger
	Projects                     ProjectReader
	ProjectMutations             ProjectMutator
	ProjectChanges               ProjectChanger
	BackingServices              BackingServiceReader
	BackingServiceMutations      BackingServiceMutator
	Components                   ComponentReader
	ComponentMutations           ComponentMutator
	Environments                 *environmentcapability.Reader
	Services                     ServiceReader
	ServiceObservations          ServiceObserver
	ServiceMutations             ServiceMutator
	ReleaseGroups                ReleaseGroupReader
	ReleaseGroupMutations        ReleaseGroupMutator
	Releases                     ReleaseReader
	ReleaseOperations            ReleaseOperator
	ServiceMoves                 ServiceMover
	ServiceMoveReviews           ServiceMoveReviewer
	Zones                        ZoneReader
	ZoneMutations                ZoneMutator
	Routes                       RouteReader
	RouteMutations               RouteMutator
	Scripts                      ScriptReader
	ScriptMutations              ScriptMutator
	Entries                      EntryReader
	EntryMutations               EntryMutator
	Secrets                      SecretReader
	SecretMutations              SecretMutator
	SecretDeletions              SecretDeleter
	Connectors                   ConnectorReader
	ConnectorMutations           ConnectorMutator
	ConnectorDeletions           ConnectorDeleter
	ConnectorChecks              ConnectorChecker
	Runners                      RunnerReader
	RunnerProvisioning           RunnerProvisioner
	RunnerMutations              RunnerMutator
	RunnerRemovals               RunnerRemover
	RunnerChecks                 RunnerChecker
	RunnerSoftware               RunnerSoftware
	BackupPolicies               BackupPolicyReader
	BackupPolicyMutations        BackupPolicyMutator
	BackingBackupPolicies        BackingBackupPolicyService
	BackingInstanceRestore       BackingInstanceRestoreOptions
	BackingDatabaseReplacement   BackingDatabaseReplacementOptions
	BackingPostgresRollback      BackingPostgresRollbackOperator
	BackingPostgresRuntimeChange BackingPostgresRuntimeChangeOperator
	ManagedPostgresAdoption      BackingPostgresManagedAdoptionOperator
	RecoveryPoints               RecoveryPointReader
	BackingRecoveryPoints        BackingRecoveryPointReader
	BackupRuns                   BackupRunMutator
	RecoveryPointRemover         RecoveryPointRemover
	BackupRestores               BackupRestorer
	BackupRestorePreviews        BackupRestorePreviewer
	BackupKeyMutations           BackupKeyMutator
	BackupKeyExports             BackupKeyExporter
	Volumes                      VolumeReader
	VolumeMutations              VolumeMutator
	EnvironmentMutations         EnvironmentMutator
	EnvironmentChanges           EnvironmentChanger
	EnvironmentBlueprints        EnvironmentBlueprintService
	HierarchyDeletions           HierarchyDeletionService
	AttachMutations              AttachMutator
	AttachFacts                  AttachFactReader
	BackingChecks                BackingChecker
	EdgeChecks                   EdgeChecker
	DNSChecks                    DNSChecker
	EnvironmentDNS               EnvironmentDNSService
	TaskMutations                TaskRetrier
	TaskAborts                   TaskAborter
	TaskInspection               *taskinspection.Service
	ControllerTaskWake           func()
	AgentTaskWake                func()
	Console                      ConsoleAssets
	Logs                         *servicelogs.Service
	Monitoring                   MonitoringReader
	RunnerListener               *RunnerListener
	RunnerRegistryListener       *RunnerListener
	ManagedGitRegistryListener   *RunnerListener
	GitHubWebhookListener        *RunnerListener
	HostIdentity                 func(context.Context) (string, error)
	GitDelivery                  GitDeliveryOperator
	GitHubAppRegistration        GitHubAppRegistrationOperator
	GitGroupRuns                 GitGroupRunOperator
	ProjectPreview               ProjectPreviewOperator
	PublicIngress                PublicIngressOperator
	RemoteHosts                  RemoteHostOperator
	RemoteImages                 RemoteImageFetcher
	RunnerScopedMigration        RunnerScopedMigrationOperator
	RunnerCLIGrants              RunnerCLIGrantOperator
}

func New(store etcdstore.Store, logger *slog.Logger, options Options) *Server {
	configureProblemResponses()
	mux := http.NewServeMux()
	// API identity follows the wire namespace, independently from software releases.
	config := problemAPIConfig("Groundplane API", "1")

	s := &Server{
		Store:                      store,
		runnerListener:             options.RunnerListener,
		runnerRegistryListener:     options.RunnerRegistryListener,
		managedGitRegistryListener: options.ManagedGitRegistryListener,
		githubWebhookListener:      options.GitHubWebhookListener,
		hostIdentity:               options.HostIdentity,
		Logger:                     logger,
		Mux:                        mux,
		API:                        humago.NewWithPrefix(mux, "/api/v1", config),
		onHTTPReady:                options.OnHTTPReady,
		mutationAdmission:          options.MutationAdmission,
		storageAdmission:           options.StorageAdmission,
		host:                       options.Host,
		hostTerminals:              options.HostTerminals,
		serviceTerminals:           options.ServiceTerminals,
		controllerConfig:           options.ControllerConfig,
		remoteAgentSetup:           options.RemoteAgentSetup,
		taskAlerts:                 options.TaskAlerts,
		etcdConfig:                 options.EtcdConfig,
		etcdConfigApplier:          options.EtcdConfigApplier,
		controllerUpdates:          options.ControllerUpdates,
		softwarePreparer:           options.SoftwarePreparer,
		softwareActivator:          options.SoftwareActivator,
		softwareReleases:           options.SoftwareReleases,
		images:                     options.Images,
		agents:                     options.Agents,
		agentMutations:             options.AgentMutations,
		tenants:                    options.Tenants,
		tenantMutations:            options.TenantMutations,
		tenantChanges:              options.TenantChanges,
		projects:                   options.Projects,
		projectMutations:           options.ProjectMutations,
		projectChanges:             options.ProjectChanges,
		backingServices:            options.BackingServices,
		backingServiceMutations:    options.BackingServiceMutations,
		components:                 options.Components,
		componentMutations:         options.ComponentMutations,
		environments:               options.Environments,
		services:                   options.Services,
		serviceObservations:        options.ServiceObservations,
		serviceMutations:           options.ServiceMutations,
		releaseGroups:              options.ReleaseGroups,
		releaseGroupMutations:      options.ReleaseGroupMutations,
		releases:                   options.Releases,
		releaseGitProvenance:       options.GitDelivery,
		releaseOperations:          options.ReleaseOperations,
		serviceMoves:               options.ServiceMoves,
		serviceMoveReviews:         options.ServiceMoveReviews,
		zones:                      options.Zones,
		zoneMutations:              options.ZoneMutations,
		routeReads:                 options.Routes,
		routeMutations:             options.RouteMutations,
		scriptReads:                options.Scripts,
		scriptMutations:            options.ScriptMutations,
		entries:                    options.Entries,
		entryMutations:             options.EntryMutations,
		secrets:                    options.Secrets,
		secretMutations:            options.SecretMutations,
		secretDeletions:            options.SecretDeletions,
		connectors:                 options.Connectors,
		connectorMutations:         options.ConnectorMutations,
		connectorDeletions:         options.ConnectorDeletions,
		connectorChecks:            options.ConnectorChecks,
		runners:                    options.Runners,
		runnerProvisioning:         options.RunnerProvisioning,
		runnerMutations:            options.RunnerMutations,
		runnerRemovals:             options.RunnerRemovals,
		runnerChecks:               options.RunnerChecks, runnerSoftware: options.RunnerSoftware,
		backupPolicies:        options.BackupPolicies,
		backupPolicyMutations: options.BackupPolicyMutations,
		backingBackupPolicies: options.BackingBackupPolicies,
		recoveryPoints:        options.RecoveryPoints,
		backingRecoveryPoints: options.BackingRecoveryPoints,
		recoveryPointRemover:  options.RecoveryPointRemover,
		backupRuns:            options.BackupRuns,
		backupRestores:        options.BackupRestores,
		backupRestorePreviews: options.BackupRestorePreviews,
		backupKeyMutations:    options.BackupKeyMutations,
		backupKeyExports:      options.BackupKeyExports,
		volumes:               options.Volumes,
		volumeMutations:       options.VolumeMutations,
		environmentMutations:  options.EnvironmentMutations,
		environmentChanges:    options.EnvironmentChanges,
		environmentBlueprints: options.EnvironmentBlueprints,
		hierarchyDeletions:    options.HierarchyDeletions,
		attachMutations:       options.AttachMutations,
		attachFacts:           options.AttachFacts,
		backingChecks:         options.BackingChecks,
		edgeChecks:            options.EdgeChecks,
		dnsChecks:             options.DNSChecks,
		environmentDNS:        options.EnvironmentDNS,
		taskMutations:         options.TaskMutations,
		taskAborts:            options.TaskAborts,
		taskInspection:        options.TaskInspection,
		controllerTaskWake:    options.ControllerTaskWake,
		agentTaskWake:         options.AgentTaskWake,
		console:               options.Console,
		logs:                  options.Logs,
		monitoring:            options.Monitoring,
		routePolicies:         make(map[string]routePolicy),
	}
	s.routes()
	s.registerLogOpenAPI()
	s.registerOperatorChat(options.OperatorChat)
	s.registerTenants()
	s.registerProjects()
	s.registerBackingServices()
	s.registerControllerConfig()
	s.registerRemoteAgentSetup()
	s.registerTaskAlerts()
	s.registerEtcdConfig()
	s.registerControllerUpdate()
	s.registerSoftwarePreparation()
	s.registerSoftwareActivation()
	s.registerImageFetch()
	s.registerComponents()
	s.registerEnvironments()
	for _, path := range []string{"DELETE /api/v1/tenants/{id}", "DELETE /api/v1/projects/{id}", "DELETE /api/v1/environments/{id}"} {
		s.setRoutePolicy(path, routePolicy{body: jsonBody})
	}
	registerHierarchyDeletionRoutes(s.API, s.hierarchyDeletions, s.Logger)
	s.registerEnvironmentBlueprints()
	s.registerServices()
	s.registerReleaseGroups()
	s.registerReleases()
	s.registerServiceMove()
	s.registerZones()
	s.registerRoutes()
	s.registerScripts()
	s.registerEntries()
	s.registerSecrets()
	s.registerConnectors()
	s.registerRunners()
	s.registerBackupPolicies()
	s.registerBackingBackupPolicies()
	s.registerBackingInstanceRestore(options.BackingInstanceRestore)
	s.registerBackingDatabaseReplacement(options.BackingDatabaseReplacement)
	s.registerBackingPostgresRollback(options.BackingPostgresRollback)
	s.registerBackingPostgresRuntimeChange(options.BackingPostgresRuntimeChange)
	s.registerBackingPostgresManagedAdoption(options.ManagedPostgresAdoption)
	s.registerRecoveryPoints()
	s.registerBackingRecoveryPoints()
	s.registerBackupRuns()
	s.registerRecoveryPointRemoval()
	s.registerBackupRestore()
	s.registerBackupKeyRoutes()
	s.registerVolumes()
	s.registerAttaches()
	s.registerBackingChecks()
	s.registerEdgeChecks()
	s.registerDNSChecks()
	s.registerEnvironmentDNS()
	s.registerTasks()
	s.registerHost()
	s.registerMonitoring()
	s.registerHostTerminal()
	s.registerGitDelivery(options.GitDelivery)
	s.registerGitDeliveryFeatures(options)
	s.registerGitHubAppRegistration(options.GitHubAppRegistration)
	s.registerPublicIngress(options.PublicIngress)
	s.registerRemoteHosts(options.RemoteHosts)
	s.registerRemoteImage(options.RemoteImages)
	s.registerRunnerScopedMigration(options.RunnerScopedMigration)
	s.registerRunnerCLIGrant(options.RunnerCLIGrants)
	return s
}

// HTTPHandler returns the complete Controller HTTP surface without opening a
// listener. Release validation uses it to exercise the production dispatcher
// and embedded Console through the same server assembled by application DI.
func (s *Server) HTTPHandler() http.Handler {
	return s.withRequestReference(s.requestHandler())
}

// routes registers every endpoint from api-cli.md's resource map. Method
// + pattern routing (Go 1.22 net/http). Unimplemented resources remain
// explicit 501 handlers until their vertical is delivered; typed Huma routes,
// such as GET /host, register alongside this table.
func (s *Server) routes() {
	mux := s.Mux

	// OpenAPI is serialized from this Server's registered Huma operations; it
	// is never loaded from a generated file or maintained as a parallel route table.
	mux.HandleFunc("GET /openapi.json", s.openAPI)

	// environment (?project=). Typed list/show/create/rename operations are
	// registered through Huma after the legacy mux surface is assembled.
	// environment singleton sub-resources
	// router: READ-ONLY projection grouping ingress components — GET only,
	// never PUT (api-cli.md, section 4). Managed entirely through /components.

	// service (?environment=) — deploy/rollback/start/stop/destroy return a task
	// Release Group metadata is registered as typed Huma operations.

	// Zone reads and synchronous creation are typed Huma operations. Task-backed
	// removal remains explicit; Zone fields are immutable and have no PATCH.

	// Route reads, mutations, and task-backed removal are typed Huma operations.

	// Volume reads, protected identity mutations, fixed-revision impact, and
	// confirmed removal are registered as typed Huma operations below.
	// Entry reads, protected mutations, and explicit reveal are typed Huma operations.

	// component (?environment= or ?platform=true) — one resource across both owners

	// backing-service

	// Secret reads, protected create/delete, and explicit reveal are typed
	// Huma operations.

	// Runner list, detail, create, retry, edit, and removal are typed Huma operations.

	// host / agents
	s.registerAgents()
}

// writeProblem serializes err as RFC 7807 problem+json at its own
// descriptor-owned HTTPStatus; call sites cannot override the Kind's public
// Code, Class, or status.
func (s *Server) writeProblem(w http.ResponseWriter, err *errs.Error) {
	w.Header().Set("Content-Type", "application/problem+json")
	w.WriteHeader(err.HTTPStatus())
	if encodeErr := json.NewEncoder(w).Encode(err.ToProblem()); encodeErr != nil {
		s.Logger.Error("controller: write problem response", slog.Any("error", encodeErr))
	}
}
