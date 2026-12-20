# Capability status and limits

**0.0.1 has selected installation and upgrade qualification on Ubuntu 24.04
amd64.** Public release publication, a tagged Controller/Agent upgrade, and
released-candidate fresh/repeat installation passed. Image/bundle builds and anonymous
downloads passed for amd64 and arm64; other installed-host platforms and broader
failure variants remain unqualified. Earlier operator journeys apply only to
their recorded builds and cases.

The [QA matrix](qa-matrix.md) owns behavioral cases and variants.
[Acceptance](acceptance.md#historical-evidence-register) owns historical results. This page summarizes gaps;
it does not redefine the [product contract](mvp.md) or authorize implementation.

## Available implementation and remaining proof

The [Task execution redesign](decisions/task-execution-redesign.md) has native
scheduling and execution. Partial-Apply cleanup now includes native Detach input
preparation, retained declarations, Entry file cleanup and pre-input settlement.
These repairs still need their combined installed qualification; see
[partial-Apply cleanup](issues/runtime-qualification.md#partial-apply-cleanup).
Native scheduling, typed work/attempt storage, protocol cutover
guards and the replacement viewer have partial local and installed qualification;
the QA matrix records candidate-specific limits. Low-reserve admission has local
boundary qualification (TASK-175). Current code and subsequent lifecycle,
diagnostic and supersession repairs are installed on disposable QA; installation
does not qualify live pressure behavior. TASK-177–190 record selected real
operation, interruption, retention, viewer and supersession journeys. This is not
full Task qualification. No offline
resource conversion is provided. The host-bound protocol does not establish
multi-host runtime support. The table retains earlier feature evidence, not
qualification of the replacement engine.

| Area | Implementation position | Remaining qualification or limitation |
| --- | --- | --- |
| GitHub application delivery | Scoped GitHub App connections, repository Runner defaults, Service bindings, manual dispatch, automatic branch polling and signed webhook intake use native Fetch and Deploy Tasks. | A live private repository, scoped Runner migration, digest publication, restart and current-predecessor upgrade have yet to be qualified together. |
| Groundplane-managed repository builds | An opt-in Controller-host builder runs the Dockerfile from a captured GitHub commit in a bounded rootless BuildKit process. Service delivery uses native Build, Fetch and Deploy Tasks, including optional approval. | The complete installed workflow-free journey, isolation and interruption behavior, upgrade, Release Groups, arm64 and enrolled destination delivery remain to be qualified. Builds require native platform parity and compatible host tooling. |
| Host public ingress | The Console first-image wizard uses native Blueprint Apply. Opt-in public ingress has a Host Apply Task, a dedicated Caddy listener and a private relay to acknowledged Environment routers or stable Service proxies on that Host, including explicitly approved remote Agents. | Live Docker ownership, a remote Host Apply, external DNS and ACME, route isolation, reload recovery and held connections need installed qualification. |
| Remote Agent | Explicit Host enrollment uses mTLS and generation fencing. Remote Fetch targets the enrolled Host and requires a pinned platform manifest. Isolated QA verified native remote Deploy, reviewed HTTPS ingress Apply, and [stateless Service Move](features/services-and-releases.md#move-a-serving-service) across three isolated Docker Engines. It verified cutover with a held WebSocket, stale-source and late-Abort refusals, a Controller restart, and retirement after source Agent disconnection and isolated source network loss. | Retry after an interrupted retirement attempt, separate physical hosts, and installed upgrade remain to be qualified. |
| Resource monitoring | Scoped health/resource views, fenced shared collectors, bounded derived history and Console/CLI/API inspection are integrated in source. | Real Docker/operator and upgrade qualification remain in progress (MON-01–08). The released 0.0.1 does not yet provide the resource charts. See [monitoring](features/monitoring.md) for attribution, retention and collection limits. |
| Runner upstream updates | Automatic-update settings and pinned manual updates are implemented separately from the GP image version, using one checksum-verified package activation and recovery path. | Implementation-only: no live update, interruption, active-job or automatic-update qualification has been run. |
| Backing creation settings | Optional CPU/RAM limits enter the first captured container configuration; Custom supports an explicitly selected initial data Volume. | [H125](acceptance.md#fresh-backing-configuration-and-repeatable-preparation) qualifies selected fresh PostgreSQL/Valkey/Custom creation and a no-new-work preparation rerun on Ubuntu amd64. Independent inspection confirms the Custom CPU/RAM limit and persistent mount. Interrupted creation, protected replay, cleanup and other platforms remain unqualified. |
| Bulk reusable Secrets | Platform and Project editors import `.env` values through per-key create/edit requests, retaining stable Secret references and honoring execution pins. | Implementation-only: partial-failure, uncertain acceptance, pin races and browser import/edit journeys remain unqualified. |
| Task alerts | Independent encrypted Discord destinations for Environment Tasks and Platform Tasks without Environment scope; durable failure/needs-attention notifications, bounded retries, Console/CLI/API settings and test notification. | ALERT-01–04 qualify local replay, routing, retry and HTTP failure boundaries. Native Platform test delivery was confirmed by Discord on QA .2 on 2026-11-12; the original disabled destination was restored. Automatic failure/attention delivery to the real channel was not injected. This does not supply availability/resource monitoring. |
| Operator tailnet access | Exact Tailscale IPv4 Console/API listeners retain loopback; dedicated internal API and registry addressing remains independent. Per-socket free binding avoids dependence on tailscaled boot order. | ACCESS-01 covers local configuration/socket startup. ACCESS-02 qualifies ephemeral enrollment and remote Console/API/CLI/root-terminal access on Ubuntu amd64. Host reboot, other clients and restrictive tailnet-policy failures remain unqualified. |
| Host, Controller and Agent | Native Controller, owned Agent and independent etcd lifecycle; staged updates and recovery paths exist. Software preparation supports Controller, Agent or Both from source refs or component releases, plus independently published Console releases and paired All activation, with registry-pinned outputs and a separate Apply. [H97](acceptance.md#source-software-preparation-and-activation) qualifies selected source builds and normal activation on Ubuntu amd64. | Published 0.0.1 install/update evidence is recorded in PKG-01/02/04/05/06/08 of the [QA matrix](qa-matrix.md): final fresh/repeat and selected tagged upgrade PASS on Ubuntu 24.04 amd64. Partial Both activation, broader interruption/replay, held connections, other operating systems and arm64 runtime remain unqualified. |
| Hierarchy and networking | Tenant/Project/Environment lifecycle, Zone reservations and aggregate deletion exist. | Current partial-failure, concurrency and physical-cleanup proof. Conflicting old Tasks are not repaired by admission guards. |
| Environment DNS | Blueprint/export and Console/CLI/API share Environment-owned records, captured namespaces, stable targets and durable resolver updates. Internal-Zone DNS opt-in uses the shared CoreDNS instance. H105/H106/H108 qualify selected namespace, container resolution, opt-out and named-Service lifecycle journeys. | Broader supersession, concurrent claims and interrupted withdrawal/retention remain unqualified. Resolution is shared, not an Environment-private DNS view. |
| Services and Release Groups | Lifecycle, immutable Releases, singleton blue-green, recreate, rolling and serial groups are integrated. H98 qualifies selected scaling, strategy transitions and supersession recovery; H109 qualifies image-only rolling rollback using current configuration. | Other counts, grouped hooks, held connections and broader interruption boundaries remain unqualified. Replicated blue-green is unsupported. |
| Image promotion | Service Deploy can select a completed, retained Release from a sibling Environment in the same Project. It verifies the exact local image and records its source while applying destination configuration. | Local admission and retention checks cover the selection. Installed promotion, scripted migrations and recovery remain unqualified. |
| Observation and logs | Serving observations, Task streams and transient workload logs exist. | Current live health/Route parity and log-follow interruption checks. The last recorded Environment log-stream rerun is outstanding. |
| Blueprints | Public Apply uses resource-level reconciliation, protected omissions and latest-wins settlement. H110/H111 qualify selected interruption/recovery; H116 covers direct-Attach roundtrip, reuse and Abort; H117 covers same-Apply Custom facts; H118 covers combined runtime cleanup and reservation release. [H126](acceptance.md#multi-service-reconstruction-and-private-routing) covers selected ten-Service reconstruction, hooks, seeded data and private routing after normal reconciliation. | Hook interruption, explicit captured-hook Retry, source retirement and every omission/fault variant remain unqualified. Validate does not run every Apply preparation check. Native configs/secrets, external networks and Volume driver options remain unavailable to Apply; see the [syntax reference](blueprint.md#native-compose-with-groundplane-policy). Persistent Volumes and external-consumer backing Zones still need separate protected removal. |
| Volumes and Entries | Managed storage, configuration materialization and deletion exist. Entry create/edit/bulk-upsert save desired values without host activation; Deploy or Blueprint Apply activates them. | Save-only behavior has a local acknowledged-file preservation regression; storage mode is independent from confidentiality with focused generation, Script, Backup and value-edit regressions. Installed activation and interrupted-save qualification remain pending. Mounted-consumer cleanup, source retirement and pinned-file recovery need candidate-specific proof. |
| Scripts | Ordered hooks and explicit image/user/resource contexts exist. | First Apply, exact reapply, cleanup, Abort and unknown-outcome recovery on current runtime. Scripts cannot undo arbitrary writes. |
| Backing services | Version-independent PostgreSQL, Valkey and MySQL adapter families select PostgreSQL 16, Valkey 9 and MySQL 8.4 initially. H89/H96 cover selected upstream patch and MySQL restoration/lifecycle. H114/H115 qualify selected consumer access checks; H116/H118 cover credential reuse and dependent-before-owner Detach. | Wrong-credential/network/grant faults, interrupted check cleanup, patch recovery and Custom hook interruption/retry remain unqualified. Family migration is breaking pre-release work, not an old-state compatibility path. Unused Backing Service deletion uses protected hierarchy cleanup; its current qualification is tracked by BACK-18. |
| Components and ingress | One Environment router slot selects Caddy HTTP or Envoy HTTP/TCP/UDP. H99/H103 qualify selected actual transport replies and HTTP engine switching; H112 proves unsupported UDP strategy refusal before effects. H117 qualifies selected Tunnel private/public diagnostic stages and helper absence; H118 covers router/Route cleanup. | Broader failed/interrupted engine switching and recovery/source variants remain unqualified. H101 covers selected default DNS diagnostics, not forwarding/timeout races. Public checks use Controller outbound networking, not an independent external monitor. GP does not configure provider DNS/ingress. |
| Secrets and Connectors | Scoped Secret lifecycle, Connector CRUD and explicit storage permission checks are integrated. H104/H114 record successful bounded R2 draft permission/cleanup checks. Save remains separate from Check. | Saved/edited/Secret-backed check variants, interruption, cleanup recovery and source-pin/deletion races remain unqualified. A permission check does not qualify Backup/Restore. |
| Backup/Restore | Config, Volume, PostgreSQL and MySQL capture/Restore, key handling, retention and native execution paths exist. Database archives capture observed versions; Restore reviews the exact target and requires acknowledgement of version differences. [H84/H85](acceptance.md#source-restore-retention-and-deletion-boundary), [H87](acceptance.md#bounded-backup-fault-recovery) and [H89](acceptance.md#upstream-postgresql-patch-and-backup-tooling) qualify selected earlier cases. [H96](acceptance.md#mysql-data-restoration-and-native-lifecycle) adds MySQL known-row R2 Restore, original Dump/Restore interruption recovery and changed-target review rejection. | Cross-version acknowledgement and other archive/provider/checkpoint and arm64 variants remain unqualified. Original incidents are not retrofitted; the Config incident remains recovery-required. Valkey has no accepted source/artifact contract. |
| GitHub Runners | Rootless runtime, private registry/CoreDNS wiring and explicit image Fetch are integrated. H75 covers a selected trusted Project workflow; H115 qualifies read-only checks inside an existing registered Runner for GitHub, rootless Docker, GP API and registry access. | Full isolation, token/dependency failures, quota/concurrency, reboot, private-address changes, registry restart and arm64 remain unqualified. The diagnostic does not build/push images or prove CI/CD deployment. Creation needs a fresh registration token; registered restart does not. |
| Console, CLI and API | Production surfaces and generated clients exist. | Current generation/build cleanliness and complete operator-action parity. Packaging or schema generation alone does not prove parity. |
| Terminals and Task diagnostics | Trusted-operator host PTY and exact Service/Backing container shells share independent tabs, owning-browser transport, session capacity and input-inactivity settings through Console/CLI/API. H101/H102 and H119 cover selected host lifetime/ownership behavior; [H124](acceptance.md#container-shells-and-console-presentation) covers selected installed container execution and cleanup. H111 covers interrupted-Apply details. | Container redeploy/disconnect races, browser-close/route-change presentation, the maximum timeout boundary and other platform/error variants remain separately unqualified. Console reachability remains the operator-owned host-control trust boundary. |
| Task retention and storage maintenance | Finite per-operation recovery retries, explicit captured Retry, individually compressed diagnostics, guarded retention and history compaction, threshold/window defragmentation and native settings/status are integrated. H119 proves local fault boundaries and selected installed reclamation, immutable outcomes and data/runtime preservation. | Broader installed retry/capture faults, other platforms and traffic during defragmentation remain unqualified. Held authority may block cleanup or compaction; maintenance cannot bypass it. |

### PostgreSQL 16 runtime rollback

Direct and Managed rollback verify the original replication grant before
removing the temporary login, physical slot and TLS access settings. Normal
completion retires the fenced replacement container after the original is
serving again. The data volume is preserved.

Isolated QA on `7d75e4f34` verified both modes through runtime replacement,
rollback, an encrypted whole-instance backup, restore and rollback of that
restore. The restored data excluded a later write. Rolling back the restore
recovered that write and the prior settings. Each service finished with one
healthy primary and no temporary replication role or slot.

Earlier rollbacks may have left replication resources or a stopped container
that still reserves an address. This change does not sweep historical resources.
An interrupted rollback settled from saved evidence after its execution deadline
can also leave a fenced container. Inspect the Task before attempting another
cutover. Keep the pre-change recovery point until a new backup has passed a
restore check. Crash recovery and upgrades need separate qualification.

## Release boundary

The scoped object-identity correction passed actual Cloudflare R2 encrypted
PostgreSQL Backup and known-row Restore on amd64 in
[H91](acceptance.md#upstream-postgresql-patch-and-backup-tooling). R2 retention,
multipart, Config/Volume sources and arm64 remain unqualified. The earlier H90
upload remains an orphan with its original VersionId authority; the new pass
does not establish reconciliation of that incident.

The earlier hosting assessment excluded Backup/Restore; it did not establish
a Gate B pass or data-loss acceptance. Failed-rollout recovery remains part
of hosting safety and is distinct from restoring a database backup.

Select an exact candidate and required deployment-specific cases before QA.
Record failures and missing variants openly; the owner decides repairs, further
scope and operational permission. A single-host reboot has unavoidable downtime,
and recreate intentionally interrupts workloads. Do not advertise high
availability or unconditional zero interruption.

[Remaining qualification](issues/runtime-qualification.md) records the actionable
proof gaps and known unresolved observations. Historical incidents do not describe
the current host or impose a permanent QA pause.

Cloudflare Tunnel Environment Entry credentials have local scope, generation,
empty-input and archive checks. This new credential source has not yet been
qualified through a live Tunnel or Config Backup/Restore journey. Existing
qualification does not extend to this source automatically.
