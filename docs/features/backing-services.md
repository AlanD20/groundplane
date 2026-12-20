# Backing services and Attaches

Backing services provide shared datastores and caches without creating a second
resource model. A Backing Service is the facade over one Platform-owned
hierarchy:

```text
backing Project -> Environment named main -> adapter-backed Service
```

Backing Services run shared workloads. Built-in adapters add convenient
provisioning; provisioning is not what makes a workload a Backing Service.
The supported families are PostgreSQL, Valkey, MySQL, and Custom. The initial
server catalog contains PostgreSQL 16, Valkey 9, and MySQL 8.4. Custom runs an
operator-selected container image under GP. Without hooks, an Attach only
connects its consumer Service to the backing network. It creates no credentials
or facts. Custom does not inherit database grants or managed Backup support.

Create a Backing Service through the provisioning action. The existing
PostgreSQL 16 instance's [Blueprint editor](blueprints.md#backing-service-settings)
reviews changes to its runtime. Existing-Zone selection
is deferred post-MVP; [Backing Service provisioning](../decisions/backing-service-provisioning.md#network-selection-is-intentionally-narrow)
records the constraints that a future decision must resolve without making
that path current behavior.

The exact public operations are owned by [the API and CLI
contract](../api-cli.md). Desired-state Attach syntax is owned by [the
Blueprint contract](../blueprint.md).

## Operating a backing service

### Containers and logs

Overview shows the current workload containers, image, runtime state and
healthcheck status. These are live Agent observations, not the saved runtime
intent; an expired or unavailable report is not proof that the container stopped.

The Logs tab uses the same tail/follow viewer as ordinary Services. It reads
only this Backing Service's container stdout/stderr, not its consumers' output.
For automation, use `groundplane service show SERVICE_ID --id --output json`
and `groundplane service logs SERVICE_ID --id`. Reopen a stream after Start or
runtime replacement to select the current containers. Workloads must not print
credentials; GP does not redact arbitrary container output.

Overview → Containers also offers **Open shell** for exact running containers.
It shares the Service shell selector, command/user options and terminal tabs;
see [container shells](platform.md#container-shells). Automation can use
`groundplane backing-service exec SLUG -- /bin/sh`.

### Creation and lifecycle

The display name describes the shared instance, not its consumers. For example,
use `Staging PostgreSQL` for a database shared by staging Projects and
`Primary ClamAV` for one scanner shared by staging and production. These labels
do not restrict which Environments can Attach.

Choose **Edit name** on the Backing Service to change its display name without
restarting it or changing its stable references. Automation uses
`groundplane project edit SLUG --kind backing --name "Primary ClamAV"` or
`PATCH /projects/{id}` with a `name` field. This does not rename the slug.

Backing creation is one protected atomic operation. The operator supplies the
Project slug, name and optional description, one adapter family and its server
version for a managed database,
the `main` Environment network pool, and one new Zone's name, subnet, and
`internal` decision. Valkey also requires an explicit immutable authentication mode.
Managed adapters accept an upstream image matching their selected server line;
omitting it selects the catalog's readable family tag. Fetch the chosen image
on Host → Images first. Creation captures the selected content, preserves the
tag alongside its digest, and never silently substitutes the installation's
database build. Custom requires an image. It does not invent a data Volume, credentials, exposed
ports, or a healthcheck for an arbitrary image. Its Service name is the Project
slug; the display name remains independent.

Creation can include optional CPU/RAM limits, enforced in the first sealed
container configuration. Custom can also declare one initial persistent Volume
with an explicit slug and absolute container mount path; it still invents no
storage when that choice is omitted. These creation controls are implemented;
their live qualification remains pending.

For example, after fetching the upstream image, a Custom scanner can be authored
with `--memory 1536m --cpus 1 --volume-slug signatures --mount-path /var/lib/clamav`
on `groundplane backing-service create` (along with its image, name and network
arguments). The API fields are `resources` and `custom_volume`; the Console's
creation form offers the same choices. Managed adapters reject `custom_volume`
because they own their database storage layout.

New instances use **Direct** connections by default. For PostgreSQL 16, choose
**Managed switchover** in the Console, pass `--connection-mode managed` on
`groundplane backing-service create`, or send `"connection_mode": "managed"`
to `POST /backing-services`. This reserves a private upstream network and
places a compiled Envoy proxy at the stable consumer address. Both pinned
images must be present on the selected Host.

For a running Direct PostgreSQL 16 instance, **Runtime & image → Adopt
Managed endpoint** opens an adoption review. The review shows the stable
consumer address, affected consumers, private subnet, and selected Envoy
image. Apply uses the exact review until it expires. Connections briefly
reconnect to the same address during cutover. The reviewed operation retains
the existing PostgreSQL data volume and checks the replacement before it
publishes the new connection mode.

Use `groundplane backing-service adopt-managed review SLUG` to get the review
ID and approval SHA-256. When Apply is available, pass both to
`groundplane backing-service adopt-managed apply SLUG --review-id ID
--approval-sha256 SHA256`. The equivalent API actions are POST requests to
`/backing-services/{project_id}/postgres-managed-adoption/review` and
`/backing-services/{project_id}/postgres-managed-adoption`. The Apply request
requires an `Idempotency-Key`. Installed recovery qualification is pending.

The Controller publishes one backing Project, one `main` Environment, one
consumer Zone, one logical adapter Service, the adapter-defined data Volume
for built-in database adapters, and one Agent Task. PostgreSQL
uses the selected, digest-pinned upstream PostgreSQL 16 Alpine image. Its
Backup/Restore clients are a separate authenticated tool bundle, mounted
read-only. A GP software update does not patch a running database. The Zone
subnet must be canonical IPv4, inside the new Environment pool, and globally
unreserved. A conflict commits none of the
aggregate; protected replay returns the original ids and response.

Start, Stop, and Destroy change only the adapter Service's runtime intent under
the current MVP and API contract. Destroy removes runtime, not the Project,
Environment, Zone, Volume, Entries, Attach history, credentials, or data. There
is a separate permanent deletion action.

**Start** brings up a stopped instance using its last acknowledged
configuration. To apply saved runtime, healthcheck or other Service settings
while the instance is running, choose **Redeploy**.
Redeploy recreates the containers and retains persistent Volumes. Connected
applications can lose access while the containers are replaced.

Choose **Wait for Tasks** inside Start, Stop or Redeploy to wait for prerequisites.
To queue a start while the service is still running, use the menu beside Stop
and choose **Start after a Task**. The reverse action is available beside Start.

### Permanent deletion

Open the Backing Service's **Runtime & image** page and choose **Delete Backing Service**.
Disconnect all consumers first. Type the instance slug to confirm deletion of
the containers, owned network, configuration and all persistent Volume data.
The returned Task removes children before releasing their parent records and
reservations. Images and consumer-owned backup archives are not deleted.

Use `groundplane backing-service delete SLUG` or
`DELETE /backing-services/{project_id}` with `Idempotency-Key` for automation.
An existing consumer returns `resource.in_use` before deletion is accepted; a
concurrent Attach cannot bypass the check. An accepted instance leaves the
Backing Services list while cleanup proceeds. Follow its Task for completion,
failure or Retry; interruption does not reopen a partially deleted instance.
For a Custom instance with a before-stop hook, complete **Remove containers**
first so its hook can run through the existing protected lifecycle Task. Then
delete the instance. Permanent cleanup does not bypass that hook or an active
runtime Task. Provisioning must also finish before deletion is accepted.

### Reviewed database changes

Open **Runtime & image → Edit** on PostgreSQL 16. **Save settings** records pending
settings on the Controller and leaves the running primary unchanged. Choose
**Redeploy** to compare the replacement with the current primary, or choose
**Discard saved settings** to cancel. For Direct, choose **Accept window and
review** only when a maintenance interruption is acceptable. On a Managed
instance, applications keep the same
endpoint and may need to reconnect during the switch.
Successful cutover clears the pending settings. A failed preparation leaves
them available for correction. Fetch a new image on the owning
Agent first and select its tag and digest together. Review shows the current
primary and planned configuration, affected consumers, and the cutover mode.
Apply requires an Agent that supports the runtime change and submits a Task for
the exact reviewed settings. See [qualified paths and limits](../capabilities.md#postgresql-16-runtime-rollback).

For PostgreSQL 16, runtime changes and whole-instance restores can also change
these settings on the replacement primary. The same fields are available in
the Console and as CLI flags on review and apply.

| Setting | CLI flag | Accepted override |
| --- | --- | --- |
| Container shared memory | `--shm-size-mib` | 1–65536 MiB for `/dev/shm` |
| Health check interval, timeout, start period | `--health-interval-seconds`, `--health-timeout-seconds`, `--health-start-period-seconds` | 1–300 seconds each |
| Health check retries | `--health-retries` | 1–100 |
| PostgreSQL parameters | `--parameters` | One assignment per line, up to 8192 bytes |
| Managed configuration | `--config-file` | Local file path or `-` for stdin, up to 8192 bytes |

Omit a field to retain its current value. Use zero to reset a numeric override
or an empty string to clear a text override. The health check command stays
unchanged. Shared memory does not increase the container memory limit.

Use simple assignments such as `work_mem = 8MB` and `jit = off`. Groundplane
combines both inputs into one reviewed configuration that includes the data
directory's original `postgresql.conf` first. The file editor also accepts
whole-line `#` comments, which are discarded. Each setting may appear only
once. Keep secrets out of both inputs because review displays their values.
Supported names are `shared_buffers`, `work_mem`, `maintenance_work_mem`,
`effective_cache_size`, `random_page_cost`, `effective_io_concurrency`,
`statement_timeout`, `lock_timeout`, `idle_in_transaction_session_timeout`,
`log_min_duration_statement`, `checkpoint_completion_target`, `autovacuum`
and `jit`. PostgreSQL settings already in `postgresql.auto.conf` can override
the managed file. Review shows the requested configuration.

PostgreSQL 16 runtime change and whole-instance restore plans can also review
changes to additional named Volumes, including their container paths and
read-only access. Edit
**Additional Volume mounts** when reviewing a runtime change or whole-instance
restore. Select Volumes owned by the Backing Service. Groundplane manages the
database data Volume separately and rejects a plan if either runtime would have
writable access to a shared Volume.

To stage changes from the CLI, read the revision with
`groundplane backing-service runtime-change settings DATABASE`, then use
`groundplane backing-service runtime-change save DATABASE --revision REVISION --cpus 2`.
Use the latest revision and `--discard` instead of settings to clear them.
The API uses GET and PUT on `/backing-services/{project_id}/runtime-settings`.
PUT takes the revision and the complete set of pending overrides in `settings`.
Omit `settings` to discard. Review and apply must match any saved overrides.

Run the same review from the CLI with
`groundplane backing-service runtime-change review DATABASE --cpus 2`.
Include `--maintenance` for a Direct maintenance cutover. The CLI's `apply`
command takes the same settings, the review ID, and the approval hash. Runtime
change and instance restore accept `--additional-volumes` with a JSON array
of objects containing `volume_id`, `target`, and `read_only`. Omit the flag
to keep the current mounts, or pass `[]` to clear the additional mounts.

The corresponding runtime-change API operations post to
`/backing-services/{project_id}/runtime-changes/review` and
`/backing-services/{project_id}/runtime-changes`. Review is read-only. Apply
requires an `Idempotency-Key`.

The Controller verifies the replacement before switching traffic and publishes
the approved configuration on successful cutover. A PostgreSQL runtime change
carries the current data forward. A [restore](backups.md#backing-service-recovery)
uses the selected recovery point and can bring up a missing primary. Reviewed
runtime changes for MySQL 8.4 remain deferred.

### Roll back a PostgreSQL replacement

Open the successful backing runtime-change or restore Task and choose
**Review runtime change rollback** or **Review restore rollback**. Eligibility
requires the original primary and its retained Volume, and the reviewed
replacement must still be the current primary. The review identifies the
original and replacement Volumes. If the replacement may have accepted
writes, Groundplane requires explicit consent to discard them before it
approves the rollback. Applying brings the retained data and configuration
back into service and requires clients to reconnect.

For automation, run `groundplane backing-service backup restore rollback review
SLUG --restore-task TASK --discard-candidate-writes=false` to review without
consenting to write loss. Use `--discard-candidate-writes=true` only when that
loss is acceptable. Pass the same Task and consent flag to
`groundplane backing-service backup restore rollback apply SLUG` with the
returned `--review-id` and `--approval-sha256`. The API uses POST on
`/backing-services/{project_id}/restores/{restore_task_id}/rollback/review`
and the same path without `/review` to apply with an `Idempotency-Key`. Follow
the new Task to confirm the outcome before scheduling another cutover.

If a Task has unresolved effects or a fenced replacement remains, inspect its
recorded steps before retrying or attempting a different change. Preserve the
retained Volume and any recovery point while checking the outcome. See
[rollback qualification and limits](../capabilities.md#postgresql-16-runtime-rollback).

### PostgreSQL patch updates

Fetch the desired upstream `postgres:16.x-alpine` image in **Host → Images**.
In **Runtime & image → Edit**, select the fetched tag and digest, choose
**Save settings**, then use the [reviewed Redeploy](#reviewed-database-changes).
Check the image difference and affected consumers before applying. For CLI or
API runtime changes, supply the combined tag and digest from the completed
Fetch, for example `postgres:16.13-alpine@sha256:…`. The digest identifies the
exact image the Agent will use. This workflow supports PostgreSQL 16 Alpine
patches. Major-version migration and switching distribution families remain
unsupported. Updating GP leaves the selected database and backup tools in place.
This pre-release change advances GP's storage epoch. Installations with the old
wrapped database format reject an in-place update before activation; no legacy
runtime conversion or compatibility path is provided.

### Unified provisioning and optional Custom hooks

You can disconnect an Attach before the consumer's first Deploy. Required
credential cleanup and Custom Detach hooks still run; an undeployed consumer
does not need a fabricated container or network transition. If GP records an
active deployment but lacks its acknowledged runtime, it refuses the Detach
rather than treating that missing evidence as an undeployed Service.
Connection declarations can also be removed while a failed initial Blueprint
Apply has not rendered runtime configuration. GP preserves unrelated desired
state and checks for concurrent rendering or deployment before committing.

Built-in adapters and Custom hooks implement the same logical input/output
contract. Compiled adapters consume typed inputs; commands receive their
environment-variable representation. Results are declared string facts with
sensitivity metadata, not text scraped from diagnostic logs.

Custom hooks are optional: `attach`, `detach`, `before-stop`, and `after-start`.
Use Stop followed by Start when restarting a Backing Service; there is no
standalone Restart action. These hooks belong to GP-requested
operations, not autonomous container restarts or host boot. An omitted hook is
a no-op. A hook failure blocks its operation. The operator owns command
correctness and idempotency; GP owns targeting, time bounds, recording, and
result validation. An interrupted custom command must not be silently executed
again; retry is an explicit operator action. For an interrupted Blueprint Detach,
select the affected work item in the visible Apply's
[Retry action](tasks-and-logs.md#retry-and-cancellation). It retains that work's
captured command and inputs, not a separate hidden Task.
Operators are responsible for whether that command can safely run again.

Configuration uses `attach`, `detach`, `before_stop`, and `after_start` fields,
each with a literal `command` argument array and an explicit `timeout_seconds`
from 1 to 900. The image must provide `/bin/sh`, `timeout` with kill-after
support, `mktemp`, `chmod`, `cat`, and `rm` for bounded execution and private
result-file handling. These requirements do not install software into the image.

`inputs` declares keyed plain values, Secret references, or generated Attach
passwords; exactly one source is required per key. GP supplies `HOST` as the
stable backing endpoint, so operators cannot override it. Generated inputs are
Attach-scoped; configurations with lifecycle hooks cannot declare them.
`facts` declares the exact output keys and their `secret` classifications.
There is no inferred custom port, username, database or connection URL.
Secret references resolve in the backing Project's scope, not the consumer's.
Their exact values follow the existing [Secret pin and deletion
rules](secrets-and-connectors.md): a hook cannot introduce an untracked retained
copy that survives permitted deletion of its source Secret.

Inputs use `GP_EVENT` and `GP_BACKING_SERVICE_ID`. Attach/detach also receive
`GP_ATTACH_ID`, `GP_TENANT_ID`, `GP_PROJECT_ID`, `GP_ENVIRONMENT_ID`, and
`GP_SERVICE_ID`. These are stable consumer identities, not mutable slugs.
Lifecycle hooks have no consumer context. Resolved provisioning inputs use
`GP_INPUT_<KEY>`; previous facts use `GP_FACT_<KEY>`. GP must not inject the
consumer's complete configuration or secrets. Values enter the process
environment, never interpolated command source. Hook commands run inside the
selected backing container, not on the host.

The command writes its result to `GP_RESULT_FILE`. GP reads each line and
splits at its first `=`. The key precedes it; every remaining character is the
literal value. Blank lines are skipped, empty values are allowed, and quotes,
comments, substitutions, and escapes have no special interpretation. Keys must
be declared and unique; missing separators, missing declared facts, and
undeclared keys fail the result. Values are single-line. Result size is bounded
to 64 KiB. The result file is never sourced as shell code.

Fact declarations, not command output, determine sensitivity. Only successful
attach provisioning may publish new facts, after the complete result validates.
Secret values remain outside public Task events and diagnostic output; the
Controller encrypts stored fact values. Detach receives the saved provisioning
facts. Lifecycle hooks cannot rotate consumer credentials by returning facts.
GP removes its private temporary result files on success and failure.

A Blueprint Apply can create a hook-based credential owner and its dependent
configuration together. GP waits for the hook's validated facts before building
dependent files and deploying Services. Independent Zones and Volumes can proceed
while those Services wait. Existing ready Attach facts remain usable. See
[Blueprint hooks and partial failure](blueprints.md#hooks-and-partial-failure).

### Attach identity and credential reuse

An Attach connects exactly one consumer Service to exactly one Backing Service
network. Each consumer Service needs its own Attach record, even when several
Services intentionally share a credential. Create makes an explicit choice:

- `credential.mode: new` creates one credential-owning Attach and may include
  up to eight grants;
- `credential.mode: existing` names a ready credential owner in the same
  consumer Environment and Backing Service, rejects grants, and cannot point
  through another dependent.

The credential owner stores adapter identity, encrypted fact values, grants,
and any eligible database Backup-source identity. A dependent stores a direct
owner reference, resolves facts through that owner, and contributes only its
own Service/network edge. A dependent detach removes only that edge. An owner
cannot detach while a dependent references it; after dependents are gone, its
detach revokes grants and deprovisions through the adapter.

Every Backing Service owns a dedicated Zone and physical network. PostgreSQL
and Valkey do not share one backing network. A Service attached to both joins
both. Rendered network membership is a sorted, deduplicated union, but the
Attach records remain distinct durable facts.

Managed backing creation publishes a stable network alias: `gp-` plus the
lowercase backing Service id with `_` replaced by `-`. Owner and grant HOST/URL
facts use this alias, not the adapter-wide Service name. Joining two same-name
backing networks must not make endpoint selection ambiguous. Slug changes do
not change the endpoint.

### Facts, grants, and reveal

If a connection value cannot be read, the Console shows the error on that
connection. Its metadata and the rest of the Environment remain available;
this does not bypass credential ownership or make the missing value usable.

Attach facts are not reusable Secret resources and are never injected
automatically. A managed credential owner stores its fact schema separately
from an encrypted fact-value envelope. Its provisioned database and role
identity is the exact Service name plus `_` and the first six characters of
the Attach id's random tail. A credential-backed Attach rejects Service names
longer than 56 bytes rather than truncating the resulting 63-byte-bounded
adapter identity.

New PostgreSQL databases accept connections only after provisioning has removed
default public database privileges and granted their owner access. Another
credential owner needs an explicit grant to connect. Retrying provisioning
preserves explicit grants. This does not migrate previously provisioned databases.
Detach disables the departing role's login and transfers its owned database
objects to the backing administrator before removing the role; it retains data.
Revoking a connection grant blocks new connections, not already-open sessions.

A grant exposes an additional prefixed fact set for another owner-selected
Attach. Omitting a grant in an Entry fact reference selects the credential
owner's own set; naming a grant selects that granted set. Credential reuse and
grants are independent relationships.

Attach list results expose stable backing ownership and fact keys with their
secret classification, never fact values. The explicit fact-reveal operation
returns selected values; an access-check result shows only its non-secret tested
host, port, database and user. The Controller derives Environment scope from
the durable Attach and requires ready facts; the caller cannot override scope.
Non-secret database and role facts may be used for labels. Password and
credential-bearing URL facts remain masked until explicit reveal. Plaintext
secret facts must not enter Attach primaries, Tasks, Activity, list responses, or
desired-state projections.

Use `groundplane attach fact api-db pg_HOST` to read one ready fact, or
`--grant <attach>` to select a granted fact set. Replace the Attach and key
with your own. This explicitly reveals the selected value, including confidential
facts; keep its output out of logs and public artifacts.

### Check consumer access

For a ready built-in Attach, open its **Test access** section. Deploy the consumer
first: the check uses its exact running container's network context, not the
Controller's network. Select the credential owner's own access or one of its
grants. Custom hooks do not have a built-in access probe.

The check reports network, authentication and database-access stages separately.
PostgreSQL and MySQL execute `SELECT 1`; Valkey uses the selected authentication
mode and `PING`. It does not write application data or certify every permission.
Save, Deploy and container healthchecks remain separate actions.

```sh
groundplane attach check api-db
groundplane attach check-result --latest api-db
```

Add `--grant <attach>` to either command to select granted access. The result
shows the tested endpoint, database/user, time and stage outcomes, but never a
password or credential-bearing URL. Changed Attach, credential, grant, consumer
runtime or Agent versions mark the saved result stale. A pass is historical
evidence, not a permanent availability guarantee.

GP removes its temporary helper after the check. If cleanup cannot be proved,
the result identifies the retained helper and blocks removal of its protected
resources. **Retry cleanup** only removes that helper; it does not run the probe
again. After interruption, submit a new check to obtain new access evidence.

PostgreSQL and password-only Valkey checks passed on deployed consumers in
[H114](../acceptance.md#historical-evidence-register), with independent helper
absence checks. MySQL, other Valkey modes and interrupted cleanup remain unqualified.

This capability is implemented locally but has not completed live qualification;
see [current limitations](../capabilities.md).

### Adapter behavior and Valkey authentication

The managed create keys are `postgres`, `valkey`, and `mysql`. Select the server
version separately with `adapter_version` in the API or `--adapter-version` in
the CLI; the Console lists the Controller's supported versions. Use
`groundplane backing-service adapters` to read that same catalog. Adapter
defaults are compiled product behavior and the operator cannot override their
managed image, mount, bootstrap, health, or procedure decisions through the
Backing Service create request. Adding a supported version does not create a
second adapter implementation or authorize changing an existing database's
major version over its data directory. Managed fact prefixes are `pg_`,
`valkey_`, and `mysql_`; old version-bearing keys and prefixes are not accepted.

MySQL uses the upstream `mysql:8.4` image and a persistent data Volume. Each
credential-owning Attach gets a separate database and user; grants add access
only to explicitly selected databases. Detach removes that user's access, not
its database. MySQL account and database statements are not one transactional
operation: GP keeps the account locked until its database grant is ready, and
publishes facts only after the complete operation succeeds. MariaDB is not
included. MySQL Backup/Restore is approved but not yet qualified in this
implementation batch.

Valkey authentication is required, explicitly selected, immutable instance policy:

- `username_password` gives each credential owner a named
  ACL identity and password;
- `password` gives each owner an independent password on the shared `default`
  user;
- `none` explicitly enables access without AUTH and produces HOST, PORT, and a
  credential-free URL, but no ROLE, PASSWORD, or consumer credential.

No mode is selected by default. The Console starts unselected; API and CLI
creation reject omission. Missing, empty, null or unknown values cannot publish
resources or Tasks. Every Attach inherits the selected mode. No Attach can weaken it. All modes
share one instance keyspace and Pub/Sub channels; an ACL identity is not tenant
or data isolation. The Console must explain the reachability risk before a
no-auth instance is created.

ACL state is persistent data. Management must use authenticated, discrete
commands, carry the final secret token through stdin rather than argv or the
environment, save ACL changes to the owned data Volume, and prove success
before publishing ready facts. Existing ACL state is retained on restart; it
must not be regenerated in a way that erases Attach users. Consumer identities
must not receive administrative commands. The exact accepted modes and fact
forms remain in [Networks, Connectors, and shared access](../decisions/network-and-shared-access.md#valkey-authentication).

## Limits and design

Valkey shares one instance keyspace across Attaches. Removing a password blocks
future authentication with it; it does not terminate already established
application connections. Grants are a PostgreSQL provisioning feature, not
generic Custom or Valkey access controls.

Valkey Backup/Restore has no accepted safe per-Attach artifact and restore
contract. A live data-directory archive is not a substitute; unsupported requests
fail with `strategy.not_implemented`. Custom has no managed Backup support.
PostgreSQL credential-owning Attaches can be selected by a consumer Environment's
Backup Policy. See [Backups](backups.md) for implemented capture/Restore and its
remaining qualification limits.

[Backing-service provisioning](../decisions/backing-service-provisioning.md)
explains why credential ownership, network edges and hook results are separate.
[Network decisions](../decisions/network-and-shared-access.md) explain dedicated
backing networks and authentication. [Resource deletion](../decisions/resource-deletion.md)
explains protected permanent deletion.

A new Custom hook owner and its fact-derived consumer configuration passed one
same-Apply journey in [H117](../acceptance.md). Reuse, secret outputs and interrupted
hooks remain unqualified; see the [QA matrix](../qa-matrix.md).
