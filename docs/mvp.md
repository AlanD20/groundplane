# Product scope

Groundplane lets a trusted operator organization run multiple projects through
a Console, CLI and API. The Controller owns decisions and durable state. Agents
execute planned workload operations on their own Hosts.

This document owns shared product rules. The [feature guides](README.md#features)
own feature-specific behavior; [capability status](capabilities.md) distinguishes
implementation from qualification.

## Supported deployment and trust boundary

The default installation runs on one Linux host. Groundplane also supports
opt-in [remote Agent registration](features/platform.md#add-an-agent), explicit
placement of eligible stateless Services, and
[operator-initiated Service Move](features/services-and-releases.md#move-a-serving-service).
The default includes a Controller and its local Agent. Deployment targets
`linux/amd64` and `linux/arm64` without emulation, on Ubuntu 24.04/26.04 or
Debian 13. Each combination needs its own qualification.

The human API has no authentication. It defaults to loopback and may bind
explicitly configured trusted private or Tailscale IPv4 interfaces. A separate
private internal endpoint serves Runner API access and selects the managed
registry address; operator Tailscale listeners do not select those endpoints.
Public addresses, wildcard
listeners and application-Tunnel exposure are forbidden until an authentication
design is accepted.

Host terminal access uses that same trusted-operator boundary: anyone who can
reach the Console/API may open a root shell, without a separate login or token.
Same-origin checks and session ownership protect browser connections; they do
not authenticate operators. See [Host terminal](features/platform.md#host-terminal)
for session lifetime and cleanup behavior.

The opt-in AI Operator Chat follows the trusted private HTTPS Console boundary.
It opens directly and scopes model connections and saved conversations to the
browser's own AI Chat identity. Saved transcripts survive Controller restart.
Provider authorization grants model inference. Chat starts
read-only and uses typed tools for inspections. Groundplane mutations and
privileged host operations require separate operator approval of the exact
target and inputs. Restricted host commands use the operator's per-chat review
policy on selected hosts. A named Secret check or disclosure requires its own
one-use operator approval, independent of host command review. See
[AI Operator Chat](features/operator-chat.md).

Tenant and credential ownership is enforced, but shared backing bridges permit
peer reachability. The MVP makes no hostile-tenant network-isolation guarantee.
Runners use dedicated rootless Docker engines but execute trusted workflows with
GP operator authority; they are not a hostile-workflow sandbox. See their guide.

The native Controller is the only persistent Groundplane systemd service. It owns
the local Agent and private etcd containers without depending on Agent Tasks to
bootstrap them. A normal Controller restart may restart the Agent, but must not
restart etcd or interrupt application requests, held connections or data.
Host reboot necessarily interrupts the host; recovery must restore operation
without manual repair. GP software upgrades must preserve application service.

etcd configuration has separate Save and Apply actions. Save never activates
settings through a Controller restart. Explicit Apply restarts etcd independently
without restarting application containers; failed activation restores its
predecessor settings while retaining the same data directory.

## Resource model

| Resource | Meaning |
| --- | --- |
| Tenant | Ownership and credential scope for a group of applications |
| Tenant Project | An application belonging to one Tenant |
| Environment | One instance of a Project, with its own desired state, network pool and storage |
| Service | A declared workload with separate desired configuration, runtime intent and observed health |
| Backing Service | A Platform-owned Project containing one `main` Environment and shared Service |
| Attach | One Service's connection to a Backing Service, optionally owning or reusing provisioning facts |
| Zone | An Environment-owned Docker network; not a DNS zone |
| Route | An Environment's declared HTTP match and Service target |
| Volume | Managed persistent storage with stable identity |
| Entry | An explicitly exposed environment variable or file |
| Secret | Reusable Project- or Platform-owned confidential input |
| Connector | An Environment-owned S3-compatible destination that can use credentials from protected Entries in the same Environment |
| Script | A Service-associated manual action or deployment hook |
| Release / Release Group | Immutable deployment history / an explicitly ordered group operation |
| Task | Durable asynchronous work, including progress, failure, Retry and Abort |

Task alerts have independently configured Discord destinations for each
Environment and for the Platform. Environment-scoped Tasks use only their
Environment destination; the Platform destination receives only Tasks without an
Environment scope. New failure and needs-attention transitions queue notifications
durably without making Task execution depend on Discord availability. Webhook
credentials are encrypted and write-only. [Task alerts](features/tasks-and-logs.md#discord-task-alerts)
defines delivery, retries and operator checks.
| Runner | A Tenant-, Project- or Environment-owned isolated GitHub Actions runtime |
| Component | A compiled integration using granted GP capabilities; not the Controller or Agent |

Stable ids are references. Slugs and Environment names are scoped human labels;
rename must not move data, rewrite descendants or retain old-label aliases.
Project display-name editing is separate from slug rename. Project description
is supplied at creation; Tenant description may be edited.

A consumer Environment owns its database Backup Policy. A managed database
Backing Service owns its instance Backup Policy and recovery history. Recovery
and changes to the database runtime preserve the Backing Service identity and
settle on one writable primary. See [Backing Service recovery](features/backups.md#backing-service-recovery).
Destroy removes runtime while retaining desired state and
data; it is not permanent Backing deletion. Delete permanently removes an unused
Backing Service and its owned hierarchy, including persistent data. Consumer
Attaches block deletion and must be removed separately. The Console requires
typed confirmation; CLI/API deletion requests are definitive.

## Shared behavior

### One backend and three surfaces

Every operator-facing Controller capability has one Console action, CLI command
and API endpoint. [Surface conventions](api-cli.md) owns the closed exceptions.
Clients display Controller decisions rather than inventing health, permissions or
operation success. Loading, failures and unavailable observations stay visible.

### Resource monitoring

Monitoring is read-only and scoped to the Host, Tenant, Project, Environment,
Service or Backing instance. Host utilization includes infrastructure outside GP.
Tenant, Project and Environment totals include their owned workloads. Shared
Backing usage remains Platform-owned. Environment monitoring shows those totals
alongside Service health. Individual Service and Backing views show container
and persistent storage details.

Metric history is derived data outside etcd. Missing, stale or unsupported
readings remain distinguishable from zero, and monitoring failures cannot become
prerequisites for workload execution or application serving. The
[monitoring guide](features/monitoring.md) owns metric meanings, inspection,
retention and current implementation limits.

### Desired, applied and observed state

Blueprints contain operator decisions only. They do not contain generated
credentials, filesystem paths derived by GP, runtime observations or execution
history. Canonical export reconstructs desired state rather than preserving
uploaded formatting.

Saving Service configuration does not deploy it.
Saving Entry values or exposure also changes desired state only; it does not
rewrite mounted files, recreate containers or acknowledge runtime configuration.
An explicit Deploy or Blueprint Apply activates the saved selection.
Runtime intent is separate: Start selects running, Stop selects stopped, and Destroy selects absent while
retaining configuration. Blueprint edits preserve existing runtime intent.
Removal remains dependency-checked whether requested directly or by Blueprint
omission.

A Blueprint is the Environment's foundational desired configuration. Adding or
removing an operator-managed resource in it changes the Environment after Apply;
Validate previews the change without writing. Persistent Volumes are the
exception: omission is rejected until the protected Volume Remove action has
completed. A Backing Zone serving external Attaches also requires its separate
impact-approved Remove action before omission; the Blueprint's Environment
revision cannot approve effects on those consumers.

Platform DNS references protect their Service, selected Zone and containing
hierarchy. Removal requires a successful DNS update first; a saved or failed
replacement cannot release references still applied by the resolver.
Environment-owned named DNS targets retain their authored record after Service
removal, but must first withdraw the active answer successfully. A same-named
replacement can bind only in that owning Environment and selected Zone.
See [capability status](capabilities.md) for the recorded Environment DNS
lifecycle journeys and remaining qualification limits.

Reusable Project and Platform Secrets are separate resources; an Environment
Blueprint declares their Entry references, never their values.
Secret literal Entries carry a key and empty value in authored YAML.
Environment-specific Component credentials may reference those protected Entries
through an explicit closed Component-only grant; they do not require Project
ownership or application Service exposure. Accepted
work captures exact inputs; Retry and recovery cannot silently use later desired
state. [Current limitations](capabilities.md) distinguish this contract from
behavior that has not yet been qualified.

Resource-level latest-wins reconciliation is locally implemented, not a qualified
runtime capability. It must not be advertised as production-proven automatic
cancellation before interruption and recovery qualification. See [Blueprints](features/blueprints.md).

### Execution and failure

#### Accepted Task execution redesign

The replacement Task model is implemented, with partial [qualification](qa-matrix.md).
It separates resource
state, execution and diagnostic history, with one operator Task containing typed
work items and execution attempts. Resource reads must not depend on completed
Tasks or retained diagnostics. A host-bound Work item names its Host and is
assigned only to that Host's authorized Agent. The operator selects placement
before Groundplane prepares an eligible remote Release or Move.

The [replacement contract](decisions/task-execution-redesign.md) owns the
execution protocol and clean-cutover design. It preserves feature semantics,
typed authority and unknown-effect protection. There is no legacy execution
fallback; this decision does not authorize deletion of workload
data. The following rules still apply to current execution and its replacement.

Agent execution has two independent configured limits: **Concurrent Tasks** bounds
distinct in-flight Task IDs, while **Parallel operations per Task** bounds native
operations belonging to each Task. Both are integers from 1 to 256, and their
product cannot exceed 256. Defaults are three Tasks and three operations per Task,
allowing at most nine operations in total. Sequential stages of one operation do
not consume extra slots; dependencies and resource authority can further restrict
parallel execution.

An operator Task may name up to 16 existing whole Tasks as immutable
prerequisites. Acceptance preserves only pure authored intent and request identity.
Until every prerequisite succeeds and fully settles, the dependent Task cannot
capture mutable execution inputs, claim resources or consume execution capacity.
A prerequisite failure prevents dependent effects. These dependencies are distinct
from operation dependencies inside a Task; request replay preserves the exact list.

Simple actions have an immutable 24-hour acceptance deadline for dependency
waiting and preparation. Their native work keeps its existing feature timeout,
measured from actual capture and clamped to the Task deadline. Release actions
retain their configured whole-Task deadline. Waiting does not extend a deadline
or reserve an execution slot. Expiry, cancellation and preparation failure retain
an explicit operator-facing reason.

Workload effects run through typed Agent Tasks. Native Controller Tasks own
bootstrap, Runner, connection-check and persistence orchestration. Bootstrap
and persistence-only operations do not require an Agent; a Backing access check
uses the authenticated Agent to run its fixed, bounded consumer-network helper.
DNS checks also use the authenticated Agent, querying only the exact acknowledged
resolver configuration without changing it.
An executor never derives permission from a Task label alone.

Protected retries preserve operation identity and captured inputs. A lost response
or cancellation is not proof that an external effect did not occur. Unknown
effects retain their ownership restrictions until resolved. Recovery preserves
the original failure and restores only explicitly captured authority; it does not
restore databases or reverse arbitrary migrations.

Automatic recovery retries are finite and scoped to one operation. Deterministic
failures and ambiguous side effects stop automatic execution; safe transient
restoration failures use backoff within their captured deadline. Exhaustion
survives restarts and requires an explicit operator Retry. Stopped work retains
unproven recovery ownership but must not consume unrelated Agent capacity.
Diagnostic expiry cannot alter an immutable outcome or delete required recovery
authority. GP compacts etcd history only behind a concurrency-safe protected
revision floor; maintenance never redeploys application containers.

Workload Deploy resolves an image already present in the host Docker daemon.
GP neither pulls nor builds workload images during Deploy. Historical operations
use the captured local image id, not a mutable tag resolved again. Managed GP
images are installation/release assets with their own immutable selection.
Service Git delivery prepares an immutable workload image through either a
scoped GitHub Actions workflow or an opt-in Groundplane repository builder.
The build is separate from native Fetch and Deploy. The repository builder uses
the captured commit and excludes runtime credentials and the host Docker socket.
See [GitHub delivery](features/runners.md#deploy-a-service-from-github).

Software preparation builds Groundplane source refs in Docker on this host or
imports verified component releases. Controller, Agent and Both selections retain
digest-pinned native outputs in GP's registry; a separate Apply activates them.
Console assets have independent published releases, with exact API compatibility;
All prepares and activates the matching Controller, Agent and Console together.
Both updates qualify the prepared Controller/Agent pair together and restore both
predecessors if qualification fails. Single-component updates must retain channel
compatibility; persistent-format incompatibility still rejects activation. Host-built
development versions remain distinct from qualified published releases. See
[update safety](features/upgrade-safety.md#prepare-software-then-apply).
Retained recovery ownership is distinct from executing work. A compatible software
update may preserve that ownership only through a supported, fresh execution
quiescence check under closed assignment admission; uncertainty blocks activation.
Updates never discard claims or replay application actions to manufacture success.
Explicit image Fetch accepts public registries and GP's managed private registry
before Deploy; it is not an implicit Deploy side effect. Host image inventory and
protected removal are available through the Console, CLI and API. Removal must
not invalidate container use, retained runtime, rollback or recovery authority,
including a concurrent operation selecting that image. External private-registry
credentials are out of scope. See [host images](features/platform.md#images).

Services publish no host ports. Communication uses explicit Zone memberships,
backing Attaches and declared Routes. Application DNS/provider policy and
certificate issuance remain operator responsibilities.

Proxy selection belongs to the Environment: Caddy is HTTP-only; Envoy supports
HTTP, TCP and UDP. At most one choice may be enabled, and switching must preserve
Environment-owned Routes and exact recovery authority. Selected HTTP-only
switching is qualified; other switching and recovery variants remain open. See
[Components](features/components.md).

Native Caddy Service proxies preserve forwarding headers only from the
Environment-owned Zones shared by that Service and its captured enabled Caddy
router. Those Zones are the forwarding trust boundary; attached backing networks
and other Environments never grant that authority. The policy is sealed with the
Release. Applications remain responsible for trusting their own proxy peers.

### Credentials and configuration

Environment, Project and Platform Configuration have independent confidentiality
and storage choices. A variable or file may be classified as secret; secret values are
hidden until explicitly revealed. Values choose `age` encryption or
explicit `none`, including unencrypted secrets. Encryption failure never falls
back to plaintext. Secret and encrypted value bytes are excluded from metadata
and Task events in either mode. Environment Entries retain immutable subordinate value generations
with the selected storage mode. Confidential Attach facts remain encrypted.
Attach facts are not reusable Secrets and are never injected automatically;
operators choose Entry mappings and exposure. A Task that needs an exact Secret
for recovery blocks deletion until that use is released.

An Environment variable may alias a literal variable in the same Environment.
The alias has its own destination key and Service exposure, inherits the
source's confidentiality and encryption, and never stores a second value.
Only a references-only source can grant aliases access without also injecting
its own key. Otherwise an alias cannot widen the source's Service exposure.
Component and Backup Connector credentials cannot be aliased. Accepted Tasks
pin the resolved source identity and value generation. Reject edits or removals
that would break a remaining alias.

Accepted Component configuration also protects its selected credential before
execution input or runtime metadata exists. Replace or remove that selection
before deleting the credential. Recreating the same key creates a new identity
and never changes the input of an existing Task. Missing captured credentials
fail preparation explicitly instead of waiting for a different credential.

Valkey creation requires an explicit immutable authentication choice:
`username_password`, `password` or `none`. There is no default.
Shared keyspace and Pub/Sub are not isolated by those credentials.

Custom backing hooks and Scripts are explicit operator-authored execution, not
runtime plugins. Their declared context, timeout and output rules limit GP's
authority. Authors remain responsible for safe commands and migration semantics.

## Acceptance gates

Gate A qualifies hosting: bootstrap; resource ownership; first Blueprint Apply
and exact reapply; supported backing authentication and facts; configuration and
storage; ordered hooks; deployment and rollback; current Service observations;
logs; HTTP and held WebSocket routing; restart/reboot recovery; and GP upgrades
without application interruption. Failure, Abort, reconnect and unknown-outcome
cases must preserve data and unrelated resources.

Recreate must reach the declared replica count but does not promise zero downtime.
Blue-green supports one replica and requires an enabled explicit healthcheck
before Task publication; replicated blue-green is rejected. Rolling supports
1–16 replicas with an enabled explicit healthcheck, replacing one at a time with
at most one extra candidate. A ready candidate receives traffic before the old
replica drains and is removed. The configurable per-replica budget cannot extend
the Task deadline. Overlapping application versions must support shared data;
GP does not reverse database migrations. PostgreSQL and MySQL Backing Service
changes follow their reviewed database change plan and selected connection mode.
Other Backing Services use recreate.
Saving desired Service settings does not change running processes. Deploy and
Blueprint Apply must honor each affected Service's declared release strategy;
an incompatible disruptive change is rejected, never silently recreated.
Release Groups must preserve declared order, hook selection and failure behavior.

Gate B adds source-specific Backup, verified Restore to original surviving targets,
retention and recovery. PostgreSQL or MySQL Attach, Environment config and Volume are the
accepted source kinds. Valkey recovery still needs a safe source/artifact decision;
reject unsupported sources before Task publication. Backup/Restore requires
separate qualification; hosting evidence does not declare it complete.

Backing Service recovery adds instance capture and replacement under a stable
service identity. A managed switchover qualifies real database traffic, fencing,
and restart recovery. These requirements are independent of the existing
Environment Restore qualification.

Applicable CI, generated artifacts, security and surface parity remain release
requirements. The [QA matrix](qa-matrix.md) owns behavioral cases; historical
evidence does not qualify the post-restructuring build.

## GitHub runner application updates

Each Runner has an operator-controlled automatic-update policy and an explicit
exact-version update action for its upstream GitHub runner application. GP uses
one pinned, checksummed, architecture-matched update path, preserves registration
and job data, waits for an idle activation window, and retains recovery authority
until completion or exact predecessor restoration is proved. The installed
upstream application version is distinct from the GP Runner image/tooling version.
GP image/tooling replacement remains outside this update action.

## Outside the MVP

General multi-host scheduling, automatic failover, shared workload networks
and volumes across Hosts, human-API public authentication, hostile-tenant
network isolation, external registry management, build-on-deploy, replicated
blue-green deployment, runtime Component plugins, automatic provider
DNS/certificate setup, scheduled Scripts, Runner autoscaling, GP Runner
image/tooling updates in place, and automatic empty-host disaster recovery are
outside the current scope.
Accepted but unimplemented Backup and Runner requirements remain documented.
