# Blueprint authoring and application

A Blueprint describes desired Environment configuration using Compose plus GP
extensions. It is not a record of running containers.
[The Blueprint reference](../blueprint.md) owns syntax and accepted fields.

## Read, edit, validate and apply

An enabled router's custom template must agree with the authored Routes. Remove
the corresponding template references when removing a Route, or use the default
template to render the complete Route set automatically. Validate and Apply check
these references before publishing resources. A permanent router configuration
error found during execution preparation fails the unstarted work with guidance;
it does not keep waiting for an input that cannot become valid.

Use the Environment Blueprint editor in the Console, or the CLI workflow below.
Choose **Edit Blueprint**, adjust the YAML, select one Service or the entire
Environment under **Apply scope**, then review changes before confirming Apply.
The editor supports per-section folding, **Fold all** and **Expand all** in both
the saved view and the draft. Folding changes presentation only. A selected
Service Apply from the Environment editor keeps the draft so unapplied edits
remain available.

Choose **View Blueprint** on a Service’s Overview, then **Edit Service Blueprint** to
edit only that Service's YAML. GP merges it into the saved Environment Blueprint
and validates the complete document with Apply fixed to that Service. Other
Services and shared resources are preserved; change them from the Environment
editor. Review the proposed changes before confirming Apply. After a successful
Apply, the Service editor reloads the saved result unless you have newer edits.
The Tenant, Project and Environment must already exist. For a first Blueprint,
start with the [complete example](../blueprint.md#start-with-one-service).

### Console files and review

Import YAML, a folder, ZIP, TAR or compressed TAR (.tar.gz or .tgz).
For an Environment with several YAML files, select the root document. Include
only required companion files. Review their relative paths before validation
because the Controller receives the bundle when you validate it. Service and
Backing Service imports take a single YAML document. Inspect the proposed
changes against the saved settings and confirm the intended scope before Apply.
Select Compose layers in order and supply non-secret
interpolation values in the Environment draft. Re-enter these choices when
importing an archive. Use **Refresh** to reload saved settings and discard a local draft.

YAML downloads contain just the document. ZIP and TAR downloads include
the draft’s companion files. The Controller exports normalized desired state,
so refreshing cannot recover the original local files.

### Backing Service settings

Open **View Blueprint** from a Backing Service overview. This Console YAML
view describes one Backing Service. It uses the PostgreSQL 16 runtime change
workflow and cannot be applied as an Environment Blueprint. Other adapters
are read-only here. Keep identity, adapter, network and protected storage
settings unchanged. Omitted overrides retain their current settings.
Review the replacement primary, settings and affected consumers before
approving the change. See [Backing Services](backing-services.md).

### CLI bundles

For an existing Environment, export its desired configuration into a dedicated
bundle directory:

```sh
mkdir -p blueprint
groundplane environment blueprint show production \
  --tenant acme --project storefront > blueprint/blueprint.yaml
```

Show takes the Environment name; it writes YAML directly, without `--output`.
Edit the exported file, then preview and submit it:

```sh
groundplane environment blueprint validate production \
  --tenant acme --project storefront \
  --bundle-dir ./blueprint --root blueprint.yaml

groundplane environment blueprint apply production \
  --tenant acme --project storefront \
  --bundle-dir ./blueprint --root blueprint.yaml
```

`--bundle-dir` and `--root` are required for both commands. The CLI uploads every
regular file in that directory, including hidden and nested files; keep unrelated
source, private files and export/review output outside it.

Export reconstructs normalized desired state. It does not preserve comments,
anchors, aliases or source-file boundaries. Script bodies use literal YAML
blocks. It is one YAML document, not a full archive: any referenced companion
files must still be supplied in the import bundle. Drafts stay local until
explicitly submitted.

Direct resource actions update the same desired document: Backup policies,
Scripts, Release Groups, Attaches and the Network Pool remain represented in
later exports. Attach renames update their authored references; Volume renames
and removals update Backup source references. These metadata changes do not
redeploy running workloads. A first Zone or Entry can be created before any
Blueprint Apply. Secret values remain excluded from exports.

The API requires the exact last-read quoted revision in `If-Match`; see
[Blueprint requests](../api-cli.md#blueprint-requests). Revision zero means no
desired head. A stale revision fails without writes. The Console retains its
loaded revision. The CLI automatically reads a revision separately for each
Validate and ordinary Apply invocation; it does not pin Apply to a previous
Validate result. If another operator changes the Environment between those
commands, review it again. Use the API when automation needs to enforce the
exact reviewed revision.

Validate creates no Task, desired revision or host effect. Its diff uses
`create`, `update`, `remove` and `retain`; JSON output also identifies new empty
secret values. It shares Apply's parser but does not run all of Apply's
preparation checks, including local image resolution and executable resource
preparation. A successful preview is not a reservation or proof that Apply
will be accepted. This is a current implementation gap, not a reduced
validation contract.

Apply publishes one reconcile Task with immutable inputs. Follow its returned id:

```sh
groundplane task show task_01J00000000000000000000000
groundplane task events task_01J00000000000000000000000
```

Replace the illustrative id with the actual result. Acceptance does not imply
successful application. Required workload images must already exist in the host
Docker daemon. A newer accepted Apply supersedes the Environment's earlier
desired input, even while its Task is pending or running. Conflicting work waits
for the older execution to stop and its effects to be accounted for; accepting
the new input does not prove that the old work has stopped. Each Apply keeps its
own Task and history. See [latest-wins](#latest-wins-and-qualification)
for the current qualification boundary.

Apply uses each affected Service's declared release strategy and failure policy.
Blue-green keeps the serving workload until candidate health passes and traffic
switches; recreate has downtime. Unsupported topology or replica changes fail
before host mutation rather than silently falling back to recreate. See the
[release fields](../blueprint.md#x-gp-release).

### Apply one Service

Choose a Service in the Console's **Apply scope**, or add `--service api` to
Validate and Apply. The API uses the optional manifest `service` field.
Use an exported Blueprint for an already-authored Environment and change only
the selected Service and Entries exposed exclusively to it. GP validates the
complete bundle and schedules work for that Service and its changed Entries.
Dependencies and other resources must already have matching applied receipts.

Changes to shared resources, other Services or companion file bytes are rejected
with a full-Apply instruction. Release Group members use group Deploy instead.
A stopped or destroyed Service keeps its runtime intent; selected Apply saves
its configuration without starting it. An unchanged running selection may still
deploy pending saved configuration. Review identifies the target and strategy,
and the accepted Task is linked directly.

## Multi-file bundles

A bundle can contain native Compose layers and companion files:

```text
blueprint/
  blueprint.yaml
  production.yaml
  config/
    app.env
```

The root contains the Groundplane envelope and root extensions. For example,
an additional `production.yaml` can override the root's API image:

```yaml
services:
  api:
    image: ${API_IMAGE}
    env_file:
      - path: config/app.env
```

`config/app.env` contains only non-secret configuration, for example
`LOG_LEVEL=info`. Submit the layer and its explicit interpolation value:

```sh
groundplane environment blueprint validate production \
  --tenant acme --project storefront \
  --bundle-dir ./blueprint --root blueprint.yaml \
  --compose-file production.yaml \
  --var API_IMAGE=registry.example/storefront-api:2026-09-29
```

Use the same bundle options for Apply. Repeat `--compose-file` for additional
layers in order; the root is already first. Repeat `--var` for different keys.
There is no implicit `.env`, host environment, undeclared file or remote lookup.
Bundle paths and limits are defined in the [reference](../blueprint.md#closed-bundle-input).

## Resolve an uncertain Apply

If the CLI reports an unknown Apply outcome, keep the bundle unchanged. Repeat
the Apply against the same Environment ID with the reported `--retry-key` and
`--retry-revision`; this replays the original request without reading a newer
revision or creating a second intent. If the bundle changed, the Controller
rejects the replay. The Console retains its original request in the current
browser tab and offers **Resolve original Apply** after an uncertain response.

For example, using the Environment id, revision and key printed by the error:

```sh
groundplane environment blueprint apply env_01J00000000000000000000000 --id \
  --bundle-dir ./blueprint --root blueprint.yaml \
  --retry-key 01J000000000000000000000000 \
  --retry-revision 0
```

Replace all three recovery values with the reported values. Both retry flags
are required together; the key is the original Apply ULID and the revision is
`0` or its original `task_…` revision. Preserve additional layer and interpolation
options and `--service` selection too. Request replay resolves the original acceptance; Task Retry is a
separate action after an eligible execution failure.

## Removal and identity

The Blueprint is the Environment's foundational intention. Adding or removing an
operator-managed Entry changes its Environment configuration when Apply succeeds.
Directly created Entries also appear in canonical export and are reconciled by
the next Apply. Existing secret-literal values remain selected when their key
and source are unchanged; export does not reveal those values. A new key-only
secret literal starts with an empty value. Set or rotate its value through the
Entry action, never by putting plaintext into a Blueprint.
The Console review marks a newly declared key-only secret Entry as empty.

Directly created Attaches also appear in canonical export. A later Blueprint
can keep a ready Attach by declaring the same name, consumer Service, Backing
Service, credential owner and grants. Validate rejects an in-place change to
that binding; detach it separately before replacing it.

Persistent Volume omission is rejected: use its impact-checked Remove action
before applying a Blueprint without it. If a Backing Zone serves external
Attaches, use its impact-approved Remove action before omitting it from the
Blueprint; this Environment's `If-Match` does not approve disruption to those
consumers.

Full Apply removes omitted Services, Zones, Attaches, Routes, Entries and
Environment-owned DNS records through their protected operation paths. Omitting
an optional Component disables it. Validate previews these removals without
executing them. References, dependency ordering and verified cleanup still apply;
acceptance does not mean removal has completed. Selected-Service Apply preserves
unrelated resources. [H118](../acceptance.md#combined-blueprint-omission-and-route-recovery)
qualifies one combined Service/Attach/Entry/router/Route/Zone cleanup journey.
It does not qualify every removal or recovery variant; see
[remaining qualification](../issues/runtime-qualification.md#incomplete-features).

Blueprint Entry keys identify their reconciliation identity, separately from
destination env keys or file paths. Source/exposure edits retain the Entry id;
type, destination, file ownership and secret-storage class are not in-place
identity edits. Generated Component configuration is not an operator-authored Entry.

Existing Service runtime intent remains separate: applying a Blueprint must not
restart a deliberately stopped or destroyed Service merely because its definition
is still present.

## Hooks and partial failure

Setup and migration hooks follow [Script rules](setup-scripts.md).
The accepted Apply behavior can create a Custom backing Attach, wait for its
hook to produce facts, then build dependent Entry files and Service work from
those facts in the same Apply. The authored input remains fixed; only facts
produced by that Apply may extend its effective plan. A failed hook leaves its
dependent work pending or failed rather than substituting later values.

This same-Apply path is implemented. Independent Zones and Volumes can
proceed while Services wait for the complete fact-derived runtime projection.
[H117](../acceptance.md#historical-evidence-register) records one successful
hook-to-Entry-to-workload journey. Hook interruption, explicit Retry and further
failure/supersession variants still require qualification.
See [Custom backing hooks](backing-services.md).

Retry/recovery use the captured input, not the latest desired document.
Partial failure must remain visible. Pinned configuration recovery is limited to
files that the failed operation was authorized to replace; it is not database
restoration or migration reversal.
After a resource work item fails and GP proves its effects were restored, the visible Apply
fails. GP does not retry that work automatically; the operator submits a new
Apply after correcting the cause. Unknown effects keep their claims and prevent
premature completion.

## Latest-wins and qualification

The accepted design compares resource-level effective inputs and cancels obsolete
work when a newer valid input supersedes it. Conflicting work waits for proven
executor stop and accounted effects; unrelated work may continue.

Only a superseded Blueprint shared-configuration write may hand off forward
repair from accounted-but-diverged effects. Unknown effects remain restricted.
This does not authorize replaying Scripts or superseding ordinary Deploy,
Backup, upgrade or destructive operations.

Public Apply, the native work coordinator and protected omission paths are
implemented. The [QA matrix](../qa-matrix.md) records selected native installed
journeys, including cancellation, supersession and retained concurrent-state
presentation (TASK-177–194). H98/H110/H111 remain earlier-build evidence, not
qualification of every fault and workload variant. Preparation conflicts retry
when the captured head or unit ledger changed. An unchanged prerequisite failure
closes the Apply's forward-publication gate and records its failed phase; already
started work items still require settlement. Resource-in-use waits and transient
storage failures retain their existing wait behavior. Do not depend on automatic
supersession in production.

## Design and qualification

[Desired-state publication](../decisions/desired-state-publication.md) explains
immutable inputs, bounded staging, atomic visibility and the supersession design.
[Capability status](../capabilities.md) and the [QA matrix](../qa-matrix.md) own
implementation limits and behavioral proof.
