# Services and Releases

The Environment Deploy action selects either one Service or a deployment group.
Group deployment uses its configured member order and each Service's release
strategy. Environment deployment history groups Service releases by the Task
that triggered them, newest first, including unfinished or failed attempts.
Open a deployment to see its Task's overall result and choose an operation to
inspect its attempts, steps and recorded evidence. Service releases link to their
image, strategy and release result. Filters match Service releases while retaining
the complete matching Task group, and pagination counts groups. A Service's own
history lists its releases and opens the same run with that Service in context.

A Service is an Environment's declared workload. Saving its configuration changes
desired state; it does not prove that the workload has been deployed. A Release
records the exact inputs and outcome of a Deploy or Rollback. Live workload health
is reported separately from both.

## Runtime actions

- **Deploy** applies the selected Service's configuration and image using the
  chosen strategy. Explicit selection also permits a configured-only Service
  whose Compose profile was not enabled; it does not start other profile members.
- **Start** and **Stop** operate on the whole logical workload set.
  Stopped intent must survive unrelated configuration changes.
- **Destroy** (**Manage → Remove containers** in the Console) removes the
  runtime and container-local files. Configuration and persistent Volumes remain.
- **Remove** (**Manage → Delete Service** in the Console) checks dependencies
  and performs its own cleanup Task. It leaves the
  Service visible until cleanup succeeds and does not delete Volumes or Release
  history. Resolve Route, Attach, group and other reported references first.

Start, Stop and Destroy use the configuration GP last acknowledged for that
workload, including a workload first started through Blueprint Apply. Pending
Service edits are not deployed by these actions; use Deploy to apply them.
A Service without an acknowledged runtime can record running intent through
Start without creating containers. Deploy or Blueprint Apply creates its first
runtime. There is no standalone Restart action; the `restart` configuration
field controls Docker's automatic restart policy.

A candidate that exits or restarts before readiness, or whose Docker healthcheck
exhausts its retries, fails the deployment with its container identity and exit
code when available. Inspect Service logs for the startup error. A container that
is still starting continues within the captured deployment deadline.

## Editing configuration

The Console, CLI and API edit the same authored desired state. Command and
entrypoint are literal argument arrays, not shell snippets. Reset clears the
override and uses the image default; an empty argument within an array remains
an argument. Working directory and container user also have explicit resets.
Network aliases, dependency conditions/phases and log rotation are editable
alongside the existing runtime, networking and storage settings.

Save does not restart containers. Use Deploy, or
[apply the selected Service from its Blueprint](blueprints.md#apply-one-service),
to run the saved settings. Both honor the declared release strategy; a Deploy
may explicitly override it for that Release. Entries, file configuration and
Secrets keep their dedicated actions rather than a second raw environment editor.

In API PATCH requests, omitting a new setting preserves its authored value.
An empty `command` or `entrypoint` array resets to the image default; empty
`working_dir` or `user` clears that override. Empty `aliases`, `depends_on` or
`logging` objects clear those settings. Use CLI `service edit --help` for its
argument, reset and structured-file flags.

## Selecting an image

The image must already exist on the host. GP does not pull or build an application
image during Deploy. Use [Host Images](platform.md#images) to fetch missing
content first. Deploy accepts either a complete image reference (`--image` in
the CLI) or a tag within the configured repository (`--tag`), never both.
Without an override, it uses the Service image and current tag. Selecting an
image for one Deploy does not edit the Service's saved configuration. GP resolves
the reference once and pins the local image identity for the accepted operation.

Redeploying the same tag can apply configuration changes. If that local tag has
been moved to different bytes, a new Deploy can select those bytes; an existing
Release never changes with the tag. Retry retains its original image and inputs.

To build a new image from a repository before deploying, configure
[GitHub delivery](runners.md#deploy-a-service-from-github) on the Service.
The deployment uses its saved runtime settings and release strategy.

### Deploy to an enrolled Host

This workflow describes the unreleased implementation. Isolated QA verified
remote Deploy and reviewed HTTPS Host ingress Apply. Remote placement requires
an enrolled Agent, an opted-in Host ingress installation and a working private
mTLS path between the managed edge and origin. The Environment must be
provisioned and isolated, with one stateless Service, one replica, private
bridges and public HTTP Routes served through Host ingress. Use the recreate
strategy.

For a new remote Service, create an internal Zone without Groundplane DNS,
save the Service with its exposed TCP port, and add the public Route. Leave
the Environment's Caddy and Tunnel components disabled. Saving these
definitions leaves the Route unserved until Host ingress publishes it.

Fetch the workload and Service proxy images on the destination using their
platform manifest digests. In Deploy, choose that Host and enter the workload
image reference. The CLI
accepts `service deploy SERVICE --host-id HOST_ID --image IMAGE@sha256:DIGEST --strategy recreate`.
The Service Deploy API accepts `host_id` for the same action.

The Deploy Task prepares the destination directory and bridges, starts the
Release, then prepares its private origins. After it succeeds, review and
apply the new Routes through Host ingress. The edge needs an acknowledged
Caddy listener before it can publish remote Routes. See the
[qualification limits](../capabilities.md).

### Deploy a first image

Open **Deploy an image** from the Project or Environment. Select a target and
an OCI image. For a new Service, set its private Zone, container port and
readiness path. The image needs `curl` for the generated health check. Fetch the
image if it is missing on the host.

Add mounted storage, Backing connections and a pre-deploy migration only when
the application needs them. A mount can use an existing Environment Volume
or declare a new one. For supported Backing Services, you can map the
connection URL to a variable exposed to the new Service. The migration runs
with that Service's image and captured configuration before the Service
starts. Use the Environment's existing configuration actions to manage mounts,
connections and Scripts for an existing Service.

Review the Blueprint before applying. New shared resources require an
Environment-wide Apply. Review its complete change list and release strategies.
The backup panel reports the Environment's current destination and whether it
can see verified Recovery Points for existing sources. Check the individual
source before relying on a restore. Add new sources to the backup policy after
deployment where supported. Deployment rollback restores an earlier image.
Restore data separately if a migration changed it.

### Promote a tested image

In Deploy, choose **Promote a Release** and review the source Release ID. The
source must be a successful, retained application Release in a sibling Environment
of the same Project. The destination host needs the exact image ID recorded by
that Release. If the image is missing, fetch the original digest-pinned registry
reference before trying again. A tag that now points to different bytes cannot
supply the source image.

Use `groundplane service deploy SERVICE --source-release RELEASE_ID` or pass
`source_release_id` to the Service Deploy endpoint. Promotion applies the
destination's saved configuration, rollout strategy and hooks. It carries only
the image identity across Environments. Review the destination's storage,
Backing Service Attaches and migration hooks before Deploy. Use `--after` to
require successful prerequisite Tasks such as a backup. Deployment rollback
changes the image and does not reverse a migration or restore data.

The new Release links to its promotion source. This action currently uses the
local managed host and supports one destination Service at a time.

## Move a serving Service

Use **Move Service** on the Service overview to relocate its serving Release.
The Console offers the action when the Controller can identify an eligible
source Release and the managed ingress Host that currently serves its Routes.
The source, destination and ingress must be distinct Hosts. Move uses the
[remote placement requirements](#deploy-to-an-enrolled-host) above and the
captured settings of an unchanged, stateless, single-replica recreate Release.
The Environment needs an acknowledged Host ingress configuration. Move requires
an isolated Environment without volumes, file entries, Backing connections or
deployment hooks.

1. Fetch the serving workload image and the Service proxy image by platform
   manifest digest on the destination Host.
2. Review the serving Release, source Host and ingress Host. Select a connected
   destination. Reopen the review if the serving Release or ingress changes.
3. Choose **Move Service** and follow the resulting [Task](tasks-and-logs.md#follow-an-operation).
   Groundplane starts and verifies the destination, switches new traffic through
   the same ingress Host and waits for existing source connections to drain
   before retiring the original workload.

The CLI accepts `groundplane service move SERVICE --destination-host HOST --edge-host EDGE --source-release RELEASE_ID`.
The equivalent endpoint is `POST /api/v1/services/{id}/move`. Both accept Task
prerequisites. Abort is available before the edge is authorized to switch
traffic. After that point, follow the original Task through source retirement
and use its Retry action if the Task reports that recovery can be retried.
If the edge restores the incumbent, the Task drains and removes the destination
before settling as failed. The incumbent continues to serve.

Isolated QA verified HTTPS cutover, a held source WebSocket through the switch,
and retirement after the source Agent or its network link became reachable
again. Retry after an interrupted retirement attempt, separate physical Hosts,
and the installed upgrade remain to be qualified. See
[current capability status](../capabilities.md).

## Strategies and replicas

The strategy chosen for a Deploy overrides the declared default for that Release
only. An omitted authored replica count means one; accepted execution captures an
explicit positive count.

| Strategy | Behavior and limits |
| --- | --- |
| `blue-green` | One replica, an addressable internal TCP port and an enabled explicit healthcheck are required before a Task can be published. GP starts the inactive slot, waits for candidate health and switches the stable proxy. The old healthy slot is retained. Live and restart proxy configuration must agree. |
| `recreate` | Stops the previous set before starting the requested replica count. Downtime is expected. Every selected container must be running; configured healthchecks must also pass. Without a healthcheck, GP reports running, not healthy. |
| `rolling` | Requires 1–16 replicas and an enabled explicit healthcheck. GP starts one extra candidate, waits for health, moves traffic to the ready set, drains the replaced replica for up to 30 seconds, then removes it before starting the next candidate. The stable proxy and its reserved addresses remain. Portless workers use the same readiness and replacement sequence without a proxy. |

Set the rolling per-replica timeout in the Service runtime form, CLI
`--rolling-replica-timeout`, API or Blueprint `x-gp-release`. An omitted edit
preserves it; 0 restores the 300-second default. Values above 86400 are rejected.
This budget covers startup, health, switching, drain and removal for one change;
it never extends the overall Task deadline. It does not affect recreate or
blue-green timing. Backing Services do not support rolling.

Old and new versions overlap during rolling. Their commands, configuration and
shared data must support that overlap; GP does not reverse database migrations.
Task steps identify the replica and action. An interrupted rollout retains its
original recovery authority rather than replaying completed forward steps.
Rolling qualification remains partial; see [capability status](../capabilities.md).

After a blue-green switch, both slots remain running. The next Deploy replaces
only the inactive slot, then switches traffic after candidate health passes.
An existing connection can finish on the previous slot until that slot is
replaced by a later Deploy. On the first switch from recreate to blue-green,
GP removes the obsolete singleton instead of retaining a third workload.

Switching between blue-green and recreate is accepted only when both the previous
and candidate counts are one. Replicated blue-green is outside the MVP. Start,
Stop, Destroy and recovery must address the complete captured set.

An existing blue-green proxy cannot change its Zones, network aliases, ports or
restart policy during a traffic switch. Save may record those settings, but Deploy
and Blueprint Apply reject that rollout rather than recreating the proxy silently.
Keep its topology unchanged or explicitly choose recreate with its expected downtime.

## Rollback

By default GP selects the newest successful Release that actually served and has
a different tag from the currently serving Release. A same-tag redeploy does not
advance that rollback point. An explicit tag selects an eligible historical
Release, not today's image bytes under that tag.

Rollback creates a new Release using only the selected historical image. It uses
the current Service configuration, replica count, release strategy and failure
policy, including the current healthcheck. It does not restore old configuration,
rewrite history or reverse database migrations. Missing or expired historical
image authority is an error; GP never resolves today's bytes under the old tag.

## Release Groups

A group contains an explicit ordered list of 2–32 Services, which may be grouped
before their first deployment. Creating or editing a group
changes configuration only. During Deploy, members run serially,
not as an atomic simultaneous traffic switch. All required pre-deploy hooks must
finish and clean up before the first member starts.

For group Deploy, a request tag overrides the saved group tag. If neither exists,
GP rejects the request; it does not fall back to each Service's current tag.
Each member resolves that tag against its own image before publication.

For group Rollback, the saved group tag is ignored. An omitted request tag selects
each member's newest eligible different-tag Release. A supplied tag must be
nonblank and have no surrounding whitespace. Every member needs an eligible
source or the whole request is rejected.

The Console previews the selected Service, Release and tag in group order before
confirmation. Changing the input invalidates that preview. A stale preview must
be refreshed and confirmed again; clients do not infer eligibility from history.
API and CLI callers can select against current state without a preview revision.

Both Deploy and group execution default to `switch_back` on failure. This restores
the exact captured predecessor; already-switched group members are restored in
reverse order. `leave_active` leaves completed switches for an explicit operator
decision. Neither policy undoes a migration or other Script side effect.

### Deploy a Release Group from Git

Each Service needs a configured GitHub deployment binding. Services using
GitHub Actions also need an eligible scoped Runner. Open the Release Group and
choose **Deploy from Git**. Select **Review commits** to resolve each Service's
source in release order. Check the commits before starting the run. Groundplane
rejects a stale review if the group, desired configuration, source binding or
selected branch has changed.

The run shows each build and image Fetch. Groundplane submits the native Group
Task once every reviewed image is ready. The Task uses the Group's existing
hook sequence and failure policy. Stop preparation from the Git run before
native Task acceptance. After acceptance, use the linked Task's Abort or Retry
when that action is available.

The CLI exposes the same actions under `gp release-group git-run`. `review`
accepts ordered `--source` choices and can write a JSON review with `-o json`.
Pass that review to `start --review`, then use the returned run ID with `show`
or `stop`. Follow [Runner setup](runners.md) to configure repository access.

## Failure and recovery

Recovery belongs to the original Task and preserves its primary failure. Its
targets follow the captured failure policy, never a later desired revision.
`switch_back` restores the captured serving predecessor or first-candidate absence,
including that Task's pinned pre-operation files. `leave_active` keeps a completed,
proved switch and its configuration; an incomplete rollout still needs cleanup.
Neither restores databases or a machine snapshot. A failure hook's own failure
does not replace the original deployment failure; its cleanup must still be proved.
Secret values needed by a recoverable Task cannot be deleted.

Unknown ownership or missing proof can prevent safe completion even when the
Agent is connected. GP must report the conflict instead of declaring success or
touching unrelated workloads. See [Task status](tasks-and-logs.md).

## Reading health

The shared Service editor offers HTTP, TCP, Process, Custom command and None.
HTTP requires an explicit container port, HTTP/HTTPS and path; TCP requires a
host and container port. These run inside the workload, not against its proxy.
Custom checks use either literal executable/arguments or one shell command.
Exit 0 means ready. None emits native `test: [NONE]`, disabling image checks too.

Blueprints use native Compose `healthcheck`. Direct API edits use the same
`test`, `disable`, `interval`, `timeout`, `start_period`, `start_interval` and
`retries` fields. Importing a Blueprint retains these fields for later editing.
CLI `service add` and `service edit` accept `--healthcheck-file` with a JSON
object (or `-` for stdin), for example:

```json
{"test":["CMD","curl","-fsS","--","http://127.0.0.1:8080/health"],"interval":"15s","timeout":"3s","start_period":"20s","retries":3}
```

Omitted or zero interval, timeout and startup interval values use Docker defaults.
Durations must be nonnegative and are bounded to 24 hours. Startup grace may be
zero. Retries accept 0 for Docker's default or 1–100. These fields
change desired state only; Deploy applies them using the selected strategy.

GP's built-in process, HTTP and TCP checks run inside the workload container and
require `pgrep`, `curl` and `nc`, respectively. GP does not install these tools into
your image. A recorded command-not-found or non-executable check fails the wait
step rather than waiting for its full deadline; the Task keeps a safe failure
reason even after recovery. Choose a check supported by the image or include its
required tool. Ordinary failed readiness checks may still recover during the
bounded startup wait. Raw check output is not published because it can contain
secrets.

Observed counts describe the serving workload and its expected replicas. A running
container without a healthcheck is not evidence of application health. Addressable
Services also require their stable proxy. Observations become stale after 15
seconds from the request's start; disconnection or identity mismatch is reported
as unavailable. Route reachability is a separate observation.

Backing Services use their acknowledged provisioning configuration rather than a
Deploy Release. Their containers are observed with the same freshness and exact
ownership checks; a saved definition alone cannot produce a healthy status.

## Design and qualification

The [release and recovery decisions](../decisions/service-release-and-recovery.md)
explain immutable selection, runtime ownership and recovery proof. The
[observation decisions](../decisions/platform-runtime.md) explain live reporting.
Use the [Blueprint reference](../blueprint.md) for authored fields.

The production restructuring is not freshly qualified. Historical results do not
prove every strategy, replica count, reboot or failure combination on current
source. Remaining cases are tracked in the [QA matrix](../qa-matrix.md) and
[current limitations](../capabilities.md).
