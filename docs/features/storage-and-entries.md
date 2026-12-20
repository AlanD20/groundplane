# Volumes and Entries

The Service Entries view offers bulk variable editing for Entries exposed only to
that Service. Shared Entries are excluded and their keys cannot be overwritten
there. New variables are exposed only to the selected Service. Use Environment
Entries to edit shared configuration. Save changes desired values only;
managed files and running processes receive them on an explicit Deploy or
Blueprint Apply.

Volumes provide persistent Environment-owned storage. Entries provide explicit
configuration values as environment variables or files. Reusable Project and
Platform Secrets are separate resources referenced by Entries.

## Volumes

A Volume has a stable ID, a renamable slug and an immutable Compose key. Mounts and
Backup sources retain the ID; the managed host directory retains the key.
Paths are relative to GP's managed storage, not arbitrary host paths. GP rejects
escapes, unsafe links and ownership mismatches.

Removing a Service does not remove its Volumes. Volume removal is an explicit,
impact-checked operation: review mounts, Backup effects and active operations.
The complete preview supplies the removal token; confirm the immutable key, not
the slug. Changed impact invalidates confirmation, and there is no force shortcut.
The operation publishes its replacement desired state and proves consumers detached
before destroying data. Cleanup must succeed before ownership disappears. A failed or
interrupted removal keeps its identity and recovery information; Retry does not
repeat a physical deletion when its exact directory absence has already been
proved.

If initial Volume creation is interrupted, recovery inspects the captured
operation before allowing conflicting work. Proving that both its directory and
Docker Volume are absent settles its effects without marking creation successful.
Retry or a new Apply can then create it under the usual ownership checks.
If directory preparation completed but Docker Volume creation did not, recovery
can also settle the failed creation after proving that the helper stopped, the
owned directory is ready and the Docker Volume is absent. It retains the directory
and its data. An explicit Retry can then create the missing Volume; neither
inspection nor settling the failure repeats the creation command. Unknown or
conflicting storage observations retain recovery ownership.

### Mount a Volume

In a Service, open **Storage → Add mount**, choose an existing
Environment Volume and enter its absolute container path, such as `/app/data`.
Mounts can be read-only. Save the configuration, then Deploy the Service to
apply it. Removing a mount keeps the Volume and its data.

The CLI offers `service edit <name> --mounts-file mounts.json`. The file replaces
all Volume mounts for that Service; `[]` removes them all. Omit the option to
preserve them. Volume names are scoped slugs; use `--id` for stable ids.

```json
[{"volume": "data", "mount": "/app/data", "ro": false}]
```

The Service edit API accepts `volume_mounts` with stable Volume ids and the same
replacement semantics. File mounts and other native Compose configuration are
preserved. File Entries are managed through their own path and exposure settings.

## Entries

An Entry can use a literal value, a reusable Secret, an Attach fact or an alias. Exposure is
explicit: it applies to all Services or the selected Services. GP does not inject
every backing-service credential automatically.

Open **Workloads → Configuration** in the Environment or **Configuration** in
a Service to see its Entry definitions. Each row identifies the owning
Environment, its exposure and value source. The Environment owns entries for
individual Services as well as entries that reference Project and Platform
Secrets.

To supply a different key to an application, save a literal Environment
variable with **References only** exposure. Add an alias, select that source
and choose the Services that should receive the new key. For example, with
the Environment selected, run
`groundplane entry add --key R2_ACCESS_KEY_ID --entry-ref APP_R2_ACCESS_KEY_ID --service app-api`.
Use `--references-only` when creating the source. The API alias source is
`{"kind":"entry_ref","entry_ref":"APP_R2_ACCESS_KEY_ID"}`.

Rotate the value at the source and redeploy affected Services. The alias
inherits protection. If the source itself is exposed to Services, the alias
can only reach those same Services or a subset. Remove or redirect aliases
before deleting the source. Files, aliases and connector-only credentials
cannot supply an alias.

Entry type, destination, confidentiality and file ownership cannot change
through edit. Source and exposure can change. File Entries require numeric `uid`
and `gid`, including explicit zero; environment-variable Entries have neither.
Generated environment files and secret files use mode `0600`; plain file Entries
use read-only mode `0444`.
See the [Blueprint reference](../blueprint.md) for exact input fields.

Confidentiality and storage are independent. Ordinary literals remain visible
unless encrypted. Secret values stay hidden until explicitly revealed, including
when encryption is disabled. `encryption: age | none` selects storage; omitted
settings default to `age` for secrets and `none` for ordinary values. Encryption
can change through edit without changing Entry identity. Desired references can
resolve to newer values for a new operation, but an accepted Task pins exact value generations for its own
execution and Retry. A later edit must not change an in-flight operation.
The Entries list marks a secret Entry whose selected value is empty; it does
not reveal the value or infer emptiness from the redacted source field.
Entry definitions remain readable while a Blueprint Apply is pending, failed or
aborted. A value that has not been materialized is unavailable, not empty: no
empty-value badge is shown, and Reveal directs you to the Apply or creation Task.

Console **Bulk edit → Variables** and **Bulk edit → Secrets** use separate
inline editors. Paste values or import a local `.env` file, then review the
changes before saving. Files, aliases and the other classification are
excluded. Edit an alias individually or rotate its literal source. From a Service, only
Entries exposed exclusively to that Service can be edited. Secrets load only
after an explicit reveal action. New ordinary variables are unencrypted; existing
variable encryption is preserved. The Secrets editor defaults to encryption and
can turn it off for every submitted key. Existing exposure is preserved. Only
changed values or storage settings are submitted, and omitted keys are kept.
Unchanged Secret and Attach references remain linked; editing their resolved value replaces the
Entry source with a literal, with a warning before saving. Multiline values use
JSON-quoted strings such as `MESSAGE="first\nsecond"`.

Canonical Environment Blueprint export includes every operator-managed Entry,
including Entries created through Console, CLI or API actions. Secret and encrypted literal
values are always blank in that document. An unchanged key-only declaration
retains its selected value; a new one starts empty. Set or rotate secret values
through the Entry action, not Blueprint YAML. A reusable Project or Platform
Secret is a separate resource and appears only as an Entry reference.

A protected literal variable can instead be available only to the Environment
Cloudflare Tunnel. It remains an Environment Entry, visible in Environment
Configuration, and is excluded from application configuration files. Config
Backup/Restore retains that Component-only grant; restoring the value does not
restart or reconfigure the Tunnel. Apply its configuration afterward.

A protected literal variable or file can be granted exclusively to Backup
Connectors with `exposure: [connector:backup]` in the Blueprint, **Backup
Connectors only** in the Environment Configuration editor, or `--backup-only`
on the CLI. This exposure keeps the value in Environment Configuration and
out of workload variables and mounted files. Select the Entry when setting up
[a backup destination](secrets-and-connectors.md#s3-compatible-connectors).
Config Backup/Restore preserves this grant and its captured value.

## Applying changes

Entry create, edit and bulk-upsert save desired definitions and immutable value
generations in the Controller. They do not run Compose, rewrite mounted files,
restart containers or change the acknowledged runtime selection. This also lets
operators enter initial secrets before a first deployment or repair values after
a failed setup hook. Existing runtime files retain their exact source generations
until an explicit deployment activates the replacement.

When saving a value for one specific Service, `groundplane entry add --service`
accepts `--expected-exposure-service-id` to assert its stable identity. The API
equivalent is `expected_exposure_service_id` on `POST /entries`. Groundplane
rejects the request if that name now identifies another Service. Use
`--secret --encryption age --value-file -` to read an encrypted secret from
standard input.

Deploy and Blueprint Apply capture the saved configuration and use each affected
Service's declared release strategy. Saving values is non-disruptive; activating
them can interrupt a Service that uses recreate. Stopped Services remain stopped
unless the selected action explicitly starts them. Removal remains a separate
cleanup action: saving a new value does not prove older files have been removed.

Entry removal is different: it updates or removes the pinned configuration files
without running Compose or restarting a Service. A running process keeps its
already-loaded environment until its next Deploy. The shared environment file
is rewritten even when empty; an empty Service-specific
file is removed. Removing a never-applied Entry has no host effect.

On failure, timeout or Abort, Entry metadata and generations remain available for
retry. Successful cleanup removes them together. Entry deletion is not reusable
Secret deletion; the latter also protects Component references and values pinned
by recoverable Tasks.

## Safety and design

Config Backup captures the complete Entry set and selected values. Config Restore
replaces that set and updates managed files without restarting running Services;
their already-loaded environment changes on the next Deploy. Volume Restore is
different: it overwrites the selected Volume and temporarily stops its consumers.
See [Backups](backups.md#restore-and-downtime) before either operation.

File operations use bounded, root-relative paths and exact ownership. A lost
acknowledgement does not authorize another destructive operation. Metadata-only
changes do not acknowledge unrelated file or runtime state.

[Configuration materialization](../decisions/configuration-materialization-and-scripts.md)
explains why execution pins values and workload identity.
[Resource deletion](../decisions/resource-deletion.md) explains cleanup before
publication. Current qualification limits are in [capabilities](../capabilities.md);
behavioral cases remain in the [QA matrix](../qa-matrix.md).
