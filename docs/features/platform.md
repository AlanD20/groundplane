# Host, Controller and Agent

Use **Infrastructure → Host** for host capacity, Controller and etcd settings,
image inventory and Host monitoring. Open **Infrastructure → Agents** to manage
the local Agent or enroll remote hosts. CoreDNS is under **Host → Components**.

## Host health

The Host Overview identifies the host and shows its architecture, OS, uptime,
CPU load, memory, swap, root disk usage and Docker/Compose version under **Live
status**. Capacity uses binary units. Check Controller and etcd status under
**Control plane**, and Agent readiness under **Infrastructure → Agents**.
Unavailable observations appear as unavailable or degraded.

A healthy Controller row means that the Controller served the request. It does
not prove application health. Likewise, container presence and socket keepalive
do not prove that an Agent is accepting work; its authenticated Ready reports do.

Agent details expose the last acknowledged installed image separately from a
desired update image. During provisioning or replacement, installed identity is
unavailable until that generation is accepted; a prepared candidate is not an
installed version. A degraded Agent can still have a recorded installed identity,
which does not prove that its container is currently running.

The Agent's accepted version and source commit survive Controller restarts;
health still requires a fresh authenticated report. Source builds lead with their
recorded short commit, while release builds lead with their version. Full commits
and immutable artifact identities remain available in details. CoreDNS, Caddy and
Tunnel images come from their retained runtime acknowledgements, not a new desired
configuration or the current image catalog. Optional version/build labels are
read only from that exact immutable local image configuration. A tag captured at
installation remains visible as “Installed from tag” even after the registry tag
moves. It describes the installed selection; it does not claim the tag still
resolves to those bytes. Missing tags and version labels use a compact digest.
An unavailable metadata lookup retains the acknowledged image and captured tag.
etcd's image, captured installation tag and optional image-version label
come from its owned container and immutable local image configuration. Its reported
server version is a separate status observation, unavailable when that response
cannot establish it. Neither comes from the next selected bootstrap image.

## Task alert destination

**Operations → Settings → Console preferences** includes the Platform Discord
destination for failed Tasks and Tasks needing attention that have no Environment
scope. Configure Environment destinations in their own settings.
See [Task alerts](tasks-and-logs.md#discord-task-alerts) for
delivery status, retries, credential handling and the CLI/API equivalents.

## Controller configuration

Open Host → Controller and select **View settings** to see its startup YAML.
Read the current content and revision before replacing it. Saving validates the
complete document and atomically replaces the file, preserving supplied comments
and formatting. Stale writes conflict.

Saving does not hot-reload the process. `restart_required` remains true until
restart or exact revert. The startup file and host key are bootstrap state outside
Environment Blueprints and need separate operational protection.

Use `controller config show` and `controller config set --file PATH` from the
CLI. The matching API is `GET/PUT /controller/config`.
See [installation](../deployment.md) before changing listeners or host paths.

## Host workspace

Host Overview brings together capacity, Controller and etcd health, and CoreDNS.
Open each resource for settings. Configure Route exposure under **Public ingress**
on the Overview. See [Host public ingress](components.md#host-public-ingress).

Open **Operations → Settings → Software updates** to check installed Controller,
Agent and Console identities. Source builds show the recorded commit. Use
**Prepare software** to stage a release or supported source ref. Open an entry
under **Preparations** to inspect its selected components and recorded revisions,
then use **Review & apply**. Follow the activation Task to check the outcome for
each selected component. The same workspace provides direct updates of staged Controller releases
and immutable Agent images. See [Software updates](upgrade-safety.md).

Host Components lists CoreDNS. Environment routers and tunnels remain in their
Environment workspace. CoreDNS has Overview, DNS records and Resolver settings
sections, with configuration drafts retained when switching sections.

On hosts using dhcpcd, GP installs a passive DNS hook without restarting DHCP or
the network link. It prevents DHCP from replacing GP's active resolver file;
DHCP addressing and routes remain unchanged. Restoring the captured DNS baseline
when CoreDNS is disabled lets DHCP manage DNS again. Uninstall removes the owned
hook after restoring host DNS. This integration does not configure other DNS
managers such as NetworkManager or systemd-resolved.

## CoreDNS connection checks

Open CoreDNS → Overview → Test DNS. The check queries the running resolver and
each upstream in its acknowledged configuration; unsaved settings are not tested.
Saving configuration remains separate. CoreDNS must be enabled and its
configuration Task settled before a check can start.

Default queries use root NS for the default upstream and an A lookup of each
forwarding domain. Optional query names can override one query per domain, using
A or NS. The name must select that domain under the configured longest-suffix
rules. GP chooses the endpoints; operators cannot inject arbitrary servers.

The result records the queried name, server, answer samples, total answer count,
elapsed time and whether the query passed through CoreDNS or went directly to an
upstream. NXDOMAIN and an empty answer differ from refusal, timeout and connection
failure. The Console provides search, sorting and pagination; execution details
identify the exact applied configuration and Agent generation checked.

Each query is limited to two seconds, within a one-minute query budget. The
check does not change configuration or reload CoreDNS. GP records the result
under its Task and marks it stale when its captured sources change. Opening a
page or refreshing results only reads stored evidence. An interrupted check is
not replayed by Task Retry: start a new check explicitly.

CLI: `component check COMPONENT_ID`, optionally with repeated
`--query domain=name:A` or `--query domain=name:NS`; `component check-result
COMPONENT_ID` reads the latest retained check, or `--task TASK_ID` selects one.
The matching API is `POST/GET /components/{id}/dns-checks`. These surfaces are
implemented locally; live DNS and interruption qualification is still pending.

## Host terminal

The Console's top-bar Terminal action opens a root shell on the Controller host.
Anyone who can reach the Console can use it; there is no separate login or token.
Keep Console/API listeners restricted to trusted private clients. This is host
access, not a container shell or a Task log.

If you serve the Console through a local HTTPS proxy, preserve the browser's
Host and Origin, forward WebSocket upgrades, and set a single
`X-Forwarded-Proto: https` header. The Controller accepts that header only
from a loopback connection. For example, Tailscale Serve can forward to
`http://127.0.0.1:8080` on the Controller host.

Drag the top edge of the bottom panel to resize it, or focus **Resize terminal**
and press Up or Down. **Maximize terminal in this tab** fills the tab. Use
**Restore terminal panel** to return it to the bottom. The tabs hold independent
shells. Use **New terminal tab** to open another, and right-click a tab (or
long-press on touch) for **Rename**, **Close tab**, and **Terminate session**.
The host permits four active sessions total, shared by host and container shells
from Console and CLI operators.

The panel's Close terminal button offers Keep in background or Terminate all
sessions. The latter ends all shells in this browser's terminal panel and closes
their tabs after acknowledgment; it does not affect other operators' sessions.

Clear screen clears the active terminal display locally. It does not stop the running command.

Switching tabs or hiding the panel keeps shells and their output running. Closing
an active tab asks to terminate its shell and removes the tab only after the
session ends. Terminate session asks for confirmation and ends only that tab's
shell and its owned foreground/background processes, retaining its output until
the tab is closed. Closing an already-ended tab needs no confirmation.
Reloading the Console reconnects available tabs for the owning browser session;
it never silently opens replacement shells. A Controller restart terminates
these transient sessions. Open a new tab explicitly to start a new shell.

Under **Operations → Settings → Console preferences**, find **Host terminal** to
set the inactivity timeout from 1 minute to 8 hours. The default is 15 minutes.
Saving takes effect after the next Controller restart.
Shell output does not refresh the timeout. Commands and output are not logged;
only a bounded in-memory output buffer supports reconnect.

CLI: `groundplane host terminal` requires an interactive TTY. It uses the same
terminal backend. The API's Open request returns its WebSocket continuation;
see [request replay](../api-cli.md#protected-requests-and-uncertain-outcomes) for its transient boundary.

### Container shells

Service and Backing Service Overview → Containers offers **Open shell** when a
running container is observed. Choose the exact container, user (default `root`),
working directory and command. The command defaults to `/bin/sh`; each item in
the argument editor is passed literally, without implicit shell parsing.
The selected image must contain that executable, and its `/tmp` must be writable
and allow execution of the temporary GP supervisor. A missing executable, user
or directory fails startup rather than leaving a connected empty terminal.

Container shells use the same bottom panel, independent tabs, owner session,
output buffer and inactivity setting as host shells. The Agent validates the
selected container against captured Service runtime identity. A redeploy never
moves an existing shell into a replacement container; open a new shell explicitly.
Host/shared PID namespaces cannot be selected. Termination ends the shell and
its descendant processes, not the application container.

CLI: `groundplane service exec NAME --container FULL_ID --user root -- /bin/sh`
or `groundplane backing-service exec SLUG -- /bin/sh`. The container flag may be
omitted only when exactly one running container is observed. `--workdir PATH`
overrides the container default. The API uses `POST /services/{id}/terminal`;
both host and container sessions return `/api/v1/terminals/{id}/stream`.

## etcd configuration

Open Host → etcd to edit its YAML. Save validates and atomically stores the
document without restarting anything. Apply is a separate action against the
saved revision; unsaved text is not applied. It creates a native Controller Task
and briefly restarts only etcd. Control-plane requests may reconnect; application
containers are left running. A normal Controller restart does not apply pending
etcd edits.

The editor accepts quota, snapshot count, heartbeat/election timing and log
level. GP owns history compaction; etcd's independent auto-compactor is not
configurable because it cannot honor GP's protected capture revisions.
Node identity, listeners, data path, image
and GP's transaction capacity remain bootstrap-owned; unknown keys are rejected.
The document is limited to 8 KiB. Defaults and bounds live in the
[configuration schema](../../internal/common/config/etcd.go).

If activation fails, GP restores the exact predecessor settings using the same
data directory. An interrupted activation has an independent local receipt so
bootstrap can restore etcd before reading the Task store. Failed Apply requires
a new explicit Apply, not Task Retry. Local recovery checks are not live workload
continuity qualification.

CLI: `controller etcd config show`, `set --file PATH`, and `apply`.
API: `GET/PUT /etcd/config` and `POST /etcd/config/apply`.

### Storage maintenance

Host → etcd reports database quota headroom, backend usage, reusable space,
current key/value payload and separate WAL size. It also reports due cleanup
counts, the last cleanup pass, compaction/defragmentation results and any
protected revision with its owning operation. Due counts include records still
held by recovery or request replay; they are not permission to delete them.
`host show` and `GET /host` expose the same status.
Quota headroom uses the whole backend size: reusable pages are not additional
quota capacity until defragmentation returns them to the filesystem.

Configure the `maintenance` block in Controller startup YAML through its existing
Console editor, CLI or API. Save validates; a Controller restart activates the
policy without restarting etcd. The default diagnostic lifetime is 90 days, the
recent-history window is one hour, and cleanup runs every minute with a two-second
work budget shared across independent pruning owners. Scans retain their progress
across interruptions and rotate past held records without weakening their guards.
See the [maintenance schema](../../internal/common/config/maintenance.go) for
supported settings and bounds.

For example, retain disposable diagnostics for one day while preserving the
default Task/replay lifetime:

```yaml
maintenance:
  diagnostic_retention: 24h
  cleanup_interval: 1m
  history_retention: 1h
  defrag_start_utc: "03:00"
  defrag_window: 15m
```

The Console refreshes this status every 15 seconds while the page is visible.
Refresh does not replace an unsaved configuration draft. If the API is temporarily
unavailable, the last observation remains visible with a refresh warning.

Compaction discards eligible historical versions, not current application records.
Unfinished captures and Blueprint/deletion preparation protect their required old
views. Defragmentation reclaims the resulting reusable file space only above its
configured byte and percentage thresholds, within a UTC maintenance window.
The default window starts at 03:00 UTC and lasts 15 minutes. Each pass is bounded
to 30 seconds; etcd requests may briefly pause, but application containers and
their data stay untouched. Local implementation is not live qualification.

## Agent enrollment and settings

`agent join` creates the local Agent through a Controller Task. GP generates
and delivers the local channel token privately; the operator does not exchange
certificates or tokens, and there is no separate approval state.

The Agent detail at `/platform/agents/{id}` owns local runtime settings.
**Concurrent Tasks** limits distinct in-flight Tasks, and **Parallel operations per
Task** limits each Task's native operations. Each is 1–256; their product must be
at most 256. The default 3 × 3 allows up to nine operations, subject to dependencies
and resource authority. Pull interval remains the idle Ready heartbeat interval.

The CLI replaces the complete runtime configuration with `agent config set`,
using `--max-concurrent-tasks`, `--max-parallel-operations-per-task`,
`--pull-interval` and repeatable `--label key=value`. For example:

```sh
groundplane agent config set AGENT_ID --id --pull-interval 2 --max-concurrent-tasks 3 --max-parallel-operations-per-task 3
```

Configuration changes drain existing work and apply at an idle Ready without
restarting running Tasks. The Controller owns Agent container creation,
replacement, removal and recovery after Docker returns. The Agent never updates
itself.

Removing an Agent stops new assignments, cancels active work, revokes its identity
and removes its owned runtime. Updating an Agent requires an explicit immutable
image and idle-work admission; it must not silently abort application work.

### Add an Agent

Open **Infrastructure → Agents → Add Agent**. Choose **Current host** to join a local
Agent on the Controller machine. Choose **Register Agent** to enroll an Agent on
a separate machine. Enter the destination host name and select **Get install
command**. On a fresh Controller with a usable private address and default
Agent image, Groundplane configures its listeners before issuing the command.
The Controller restarts to activate them while Docker workloads continue serving.

Select **Copy enrollment command** and paste it into a shell on the
destination. The command includes the one-time registration secret and can
prompt for the destination's sudo password. It installs Docker and Compose
as needed on supported hosts, verifies release archives, and starts the Agent.
The installer verifies the Controller's pin and generates the Agent's private
key on the destination. Check **Connected** in the Console after the Agent
authenticates and reports readiness.

In **Registrations**, select a pending Host and choose **Show install details**
to copy its command or reveal its secret again before use or expiry. Anyone
with access to the private operator Console can retrieve these details.

Use **Remote setup** if the Controller needs a specific private or Tailscale
IPv4 address reachable from the destination. The Controller provisions
registration HTTPS on port 8444 and Agent mTLS on port 8443. An optional DNS
name must resolve to the selected address. Under **Agent version**, choose the
Controller default, a verified published Agent tag such as `agent/v0.0.2`, or a
custom pinned image from a registry the destination can reach. After a published
Agent update, the Controller default uses the original published image recorded
by the preparation for the installed Agent. This keeps the image available for
remote hosts of either supported architecture. If that image cannot be verified,
choose a release or supply a pinned image. An enabled setup keeps the image it
already selected.

To issue a registration from the CLI, run `groundplane remote-host create HOST_NAME`
then `groundplane remote-host issue-registration HOST_ID --id --generation 0`
for a new Host. Use the current generation when re-enrolling an existing Host.
The CLI can retrieve them with
`groundplane remote-host reveal-registration HOST_ID --id --registration-id REGISTRATION_ID`.
The CLI exposes the same setup through
`groundplane controller remote-agent-setup show` and
`groundplane controller remote-agent-setup enable --listen-address IP`.

A registration expires after ten minutes. Choose **Remove registration** to
remove a Host that has never enrolled and invalidate its outstanding command.
The CLI equivalent is `groundplane remote-host remove HOST_ID --id`. For a Host
with previous enrollments, **Cancel registration** invalidates the pending
command and keeps the Host record. The CLI accepts
`remote-host cancel-registration HOST_ID --id --registration-id REGISTRATION_ID`.
Retry a lost install response on the same destination with the same command
so the installer can recover the exact certificate for its original key.
An enrolled Agent renews its mTLS credential over the authenticated channel.

#### Manually provision the listeners

Use manual provisioning to supply your own TLS credentials or listener ports.
Remote registration requires two private listeners. The installation operator
configures the runtime mTLS endpoint in `controller.yaml.remote-agent.yaml`.
Use a Controller server certificate with the configured hostname and a dedicated
Agent enrollment CA. Keep both private keys owned by the Controller account
with mode `0600` or `0400`.

```yaml
listen: "10.20.0.5:8443"
certificate: /etc/groundplane/remote/controller.pem
private_key: /etc/groundplane/remote/controller-key.pem
enrollment_ca_certificate: /etc/groundplane/remote/agent-ca.pem
enrollment_ca_private_key: /etc/groundplane/remote/agent-ca-key.pem
```

Configure the registration-only endpoint in
`controller.yaml.remote-agent-bootstrap.yaml`. Set the exact HTTPS origin that
the destination can reach, the runtime address and trust root, and the immutable
Agent image from the verified release. Use the certificate and private key for
the registration origin and keep the listener restricted to the private
network or overlay. Restart the Controller to load the companions. Use **Check setup** in the Console
to refresh its status.

```yaml
listen: "10.20.0.5:8444"
origin: "https://register.example.net:8444"
certificate: /etc/groundplane/remote/registration.pem
private_key: /etc/groundplane/remote/registration-key.pem
controller_endpoint: "10.20.0.5:8443"
controller_server_name: controller.example.net
controller_ca_certificate: /etc/groundplane/remote/controller-ca.pem
agent_image: "ghcr.io/aland20/groundplane-agent@sha256:DIGEST"
```

### Recover a remote Agent runtime

If the Agent container is missing and the destination still has its original
configuration and Agent state, use the matching CLI and verified Agent release
bundle on that Host. Run this command as root from the unpacked bundle.

```sh
groundplane remote-host recover
```

The command reads the stored Host identity and immutable image selection. The
installer verifies the currently selected credential, including a rotated
certificate when one exists, and recovers the owned Agent container. It leaves
application containers and their data in place. Check **Connected** or run
`groundplane remote-host show HOST_ID --id` from an authenticated operator CLI
to verify the reconnect.

### Managed Git registry on a remote Host

Installed qualification for remote Git deployment is pending. Its managed
registry uses a dedicated private listener and the remote Agent's active
enrollment. The Controller authorizes each image read against an approved Git
run and an active Fetch attempt on the selected Host.

For qualification, opt in with the owner-only Controller companion
`controller.yaml.managed-git-registry.yaml`. Choose a private IPv4 address on
the Controller for TCP 5000 and a TLS server certificate for
`registry.groundplane.internal`.

```yaml
listen: 10.24.0.10:5000
certificate: /etc/groundplane/remote/managed-git.pem
private_key: /etc/groundplane/remote/managed-git-key.pem
```

On the enrolled destination, configure the Engine's DNS view so
`registry.groundplane.internal` resolves to that exact address. From the
verified Agent release bundle, run the installer as root with the CA that
issued the registry server certificate.

```sh
python3 install_agent.py --remote-config-dir /etc/groundplane/remote-agent \
  --remote-git-gateway 10.24.0.10 --remote-git-registry-ca /path/to/registry-ca.pem
```

This prepares per-registry Docker trust. The Agent selects the current
credential and must pass a fresh Docker registry probe before advertising
Git Fetch readiness. A certificate rotation requires a new proof. The setup
leaves application containers and Docker running. Keep the listener private
and restrict network access to enrolled Hosts.

## Images

**Host → Images**, also linked from the Agent detail, lists the local Agent's
Docker images, tags, digests, size and container count. This is a live daemon
observation, not the registry catalog. Counts include stopped containers; zero
does not mean an image can safely be removed. Images can share layers, so the
sum of reported sizes does not estimate space freed by removal.

Each row represents one image ID. Search by image, tag, digest, container
name or owning workload path. Filter by container usage or removability. Open a
row or its usage badge to see all containers on the image page. Expand **Tags,
image ID and digests** or
**Fetch history** for more detail. The URL retains the image and expanded section. Links to
Services and Environments provide a return to the image; returning to the image
list preserves its search and usage filters. Several tags or repository names can point to that same image.
Matched Services and Environments link to their current Console
pages; containers outside GP are identified separately. Missing GP resource
records do not hide a container or imply that removal is safe. Other removal
protection, such as retained rollback inputs, appears separately from container use.
An unfinished Environment Apply does not hide image inventory. If GP cannot
verify image protection, the inventory remains visible but removal is disabled;
listing an image is not permission to delete it.
Sort images by name, creation date or size; the date is the image's creation time,
not when it was fetched. Pages default to five rows, with 5/10/25/50 choices.
An untagged platform image belonging to one index appears inside that index's
details rather than as a duplicate table row. Independently tagged or shared
platform images remain separate. Each exact image retains its protected removal
action. A pinned Service reference may supply a readable **Selected as** label;
it does not claim that the Docker tag currently points to that content.

Fetch accepts an explicit tag or SHA-256 digest from a public registry or GP's
managed private registry. For example, `groundplane image fetch nginx:latest`.
Public registries use anonymous access over HTTPS. Only GP's registry receives
its installer-managed credentials; external private-registry logins are not
supported.

Fetch returns a Task ID; a mutable tag is resolved only when the accepted action
is prepared, after any whole-Task prerequisites succeed and settle. Wait for Task
completion, then select the current local tag or its observed exact reference
when creating a Service or deploying it. A successful tagged Fetch assigns that local Docker tag to its verified
content; a new successful Fetch can move the tag. It does not change a Service
or start containers. After content is captured, Retry retains it and cannot move a tag
backward over a newer accepted selection. Deploy's optional `--image` chooses a
reference for that Release without editing the Service; it cannot accompany
`--tag`. Service forms and Deploy offer the images currently on the host.

The inventory also shows Fetch history: the requested tag, exact manifest digest,
request time and Task status. Only completed Tasks confirm a successful Fetch;
a failed attempt can leave downloaded content on the host without changing the
previous local tag. History records which digest each Fetch selected; it does
not imply that an older image still owns a tag moved by a later Fetch. This
history lasts as long as its Task record. Current tags appear separately, with
one inventory row and picker choice per image. Older content remains selectable
by digest. Running containers and retained Releases keep their exact images.

If Docker's tag-write outcome cannot be verified, GP blocks a new selection of
that tag until the original Fetch Task is retried and its outcome is resolved.
It never treats an uncertain write as proof that the previous tag survived.

Fetch Task details show the requested image, selected platform, current
checking/download/verification stage and the recorded failure explanation.
Download counts cover layers reported by Docker so far, not a fixed overall
percentage; cached layers need no download. Progress survives Console reloads.
Expand the Fetch Task details for the full image digest and operation IDs. Completion
means the image was verified locally, not that a Service was deployed.

For an enrolled remote host, open **Infrastructure → Agents → Registrations**,
select the host, then choose **Fetch image**. Supply the exact platform manifest
digest from Docker Hub, GitHub Container Registry or Quay. Follow the Fetch Task
before using the image on that host. Use `groundplane remote-host fetch-image
HOST REFERENCE` or `POST /hosts/{id}/images/fetch` for the same action.

Use `groundplane image ls` to inspect the same inventory. Removal uses
`groundplane image remove sha256:...` and creates a Task for that exact local
image ID, never a mutable name. The API exposes `GET /images`, `POST /images/fetch`
and `DELETE /images/{id}` under its ordinary version prefix.

Removal rechecks containers and retained Release/runtime material, including
child images inside an OCI index. Terminal Component and Blueprint attempts
protect their captured candidate and predecessor images, not unrelated images.
Terminal Runner creation retains its Runner's exact image; retry requires a fresh
registration token. Active work, or a Task whose complete image dependencies
cannot be determined, still blocks removal. Missing or corrupt retained inputs
never authorize deletion.
The Remove action deletes the selected image and its local tags together.
Select inventory rows to **Remove selected**; the header checkbox selects removable
images on the current page, and selections persist across pages and filters.
**Remove unused** reviews images without containers across the entire inventory,
not just the current page or filter. The review captures exact image IDs and skips
protected images; it does not include images added afterward. Both bulk controls
submit ordinary protected removal requests, one Task per image, with individual
Task links and partial submission results. Submitted does not mean removed.
Retrying an uncertain request retains its original idempotency key; already
accepted Tasks are not submitted again. Failed execution is handled through its
original Task. Closing the review does not cancel accepted Tasks.
Multiple tags alone do not block removal. GP resolves each repository through
Docker's exact content descriptor, removes those references without force, and
requires final exact-ID deletion to succeed. It never removes by mutable tag.
An interrupted operation may remove some references before failing; Retry
continues against the same image ID, not whatever a tag points to later.

Protected images keep a disabled Remove action; open their details for the reason.
Docker still rejects container/dependency conflicts. If Docker does not expose
the content descriptor needed to remove aliases safely, only its ordinary
exact-ID deletion is available. There is no force removal, bulk prune or registry
garbage collection. Registry content and application data are untouched.

During removal, new image selections are rejected and pre-removal selections
cannot publish stale work. If Docker's deletion result is uncertain, GP keeps
the durable fence. Retry that removal Task to settle the operation; do not reset
history or delete its fence manually.

## Restart and update boundaries

Normal Controller restart may restart the Agent but must leave etcd running.
Application requests, held connections and data must survive.
After a host reboot, GP must restore service without manual repair; reboot itself
cannot be interruption-free.

Software updates use [the update workflow](upgrade-safety.md), not application
Scripts. The Console may reconnect during Controller replacement while the
update Task retains its identity and result.

## Design and qualification

See [architecture](../architecture.md#processes-and-data-flow) for bootstrap
ownership and [technical decisions](../decisions/README.md) for channel identity.
[Capability status](../capabilities.md) owns current qualification limits.
Historical host readings are not evidence of today's host health.
