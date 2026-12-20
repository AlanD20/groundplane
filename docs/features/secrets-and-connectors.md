# Reusable Configuration and Connectors

Reusable Configuration stores operator-supplied values once at Project or Platform
scope. Consumers resolve a Project value before the Platform fallback. An
S3-compatible Connector is instead owned by one Environment and records where
Backup artifacts go, how the SDK addresses that endpoint, and how its access
and secret keys are obtained.

Reusable Secrets are distinct from secret Environment Entries and from Attach
facts. An Environment secret literal is subordinate Entry data with independently
selected storage. An Attach fact is subordinate encrypted credential-owner data. Neither becomes a
reusable Secret resource merely because its value is confidential.

This document owns the feature behavior. Exact REST and CLI shapes remain in
[the API and CLI contract](../api-cli.md), Connector desired-state syntax in
[the Blueprint contract](../blueprint.md), and Backup use and qualification in
[Backups](backups.md).

## Configuration and behavior

### Reusable Configuration

A reusable Secret has exactly one owner: a Project or the Platform. Its
metadata contains stable id, scope, optional Project id, key, `env_var` or
`file` kind, canonical materialization reference, and update time. The value is
valid UTF-8 of at most 255 KiB before encryption and is never included in list,
detail, create, or delete responses.

The Console offers **Variable**, **Secret**, and **File**. Variable and Secret
both deliver an environment variable; Secret sets `sensitive: true`, which
controls hiding/reveal confirmation. A File independently chooses whether its
contents are sensitive. `encryption: age | none` chooses storage, independently
of sensitivity. Secret values default to encrypted in the Console; the operator
can turn encryption off explicitly. An unencrypted Secret is hidden in the
Console but stored without encryption. Ordinary values can also be encrypted.
The metadata exposes both choices without exposing the value.

API/CLI resource identity remains the reusable Secret (`sec_...`) used by
existing references. Creation accepts `sensitive` (defaults to true) and
`encryption` (defaults to `age`). For example, `secret add APP_ENV --value-file
app-env.txt --platform --sensitive=false --encryption none` creates a regular unencrypted
variable; `--sensitive=true --encryption none` explicitly creates a masked,
unencrypted Secret. Omitted storage options are creation defaults, not a
fallback reader or an automatic decryption downgrade.

Keys are unique within one scope. A key reference resolves the selected
Project index first and the Platform index second at one fixed revision. A
stable `sec_...` id is valid only when it names that Project's record or a
Platform record. There is no Environment Secret scope and no stop-propagation
marker.

An env-var reference is Controller-derived from stable ownership:
`secrets/.env.<project-id>` or `secrets/.env.edge`. A file Secret has an
operator-authored volume-relative path. It cannot be absolute, traverse with
`..`, contain backslashes, or use the materializer's reserved temporary
prefix.

Create accepts a write-only value. The CLI reads it from `--value-file PATH|-`;
plaintext is not accepted as an argv value. Value reveal is an explicit
Console/API operation and intentionally has no CLI counterpart.

Secret values can be replaced without changing their id, key, owner, kind or
materialization reference. Use `secret edit --value-file` or the guarded Secret
edit API with the current metadata `revision` and an idempotency key. Reads expose
that revision without the value. A Script source or recoverable execution pin
blocks replacement of bytes it still needs; edits do not retain a hidden old
plaintext/ciphertext copy. Previously materialized running processes change only
through their normal configuration/deployment actions.
Sensitivity is fixed when created. Encryption can change on a guarded value edit
without replacing resource identity; an omitted encryption option preserves it.
Execution pins and concurrent-edit protection still apply.

Variables, Secrets and files have an **Edit** action on their owning Project or Platform page.
The editor loads the current value explicitly, supports search and full-screen
editing, and saves with the loaded metadata revision. Close or Cancel discards
the draft. A concurrent edit must be reloaded; an uncertain save can retry the
same submission. Reveal confirmation applies when enabled in Preferences.

Platform and Project Configuration pages provide **Bulk edit → Variables** and
**Bulk edit → Secrets** for pasted dotenv text
or a local file. Review the proposed additions and replacements inline before
saving. The editor uses the existing bulk Entry grammar: `KEY=value`,
blank/comment lines, first-`=` splitting and JSON-quoted strings for escaped or
multiline values. It does not expand shell variables or execute the file. Only
submitted env-var keys are created/replaced; omitted keys and file Secrets remain
unchanged. Loading existing values is an explicit reveal action and excludes
Platform fallback values from a Project editing buffer.
Each editor excludes files and the other classification. New variables are
unencrypted; existing variable encryption is preserved. Secrets default to
encryption, with a bulk opt-out applying to every submitted key. Uncertain
retries retain the exact original choices.

A UI batch is at most 256 keys / 1 MiB and orchestrates normal create/edit API
requests; it is not one atomic storage transaction. Successfully saved keys remain
saved if a later key fails. The editor reports progress by key and retains exact
per-key requests to resolve uncertain acceptance. No secret values appear in its
result list. The CLI/API expose the same underlying create/edit capabilities,
without a second batch execution or plaintext-history mechanism.

Secret deletion is an asynchronous Controller finalizer. Publication
atomically tombstones the Secret and returns a Task, hiding it from reads and
resolution while retaining metadata, indexes, and ciphertext. Success removes
those records atomically with terminal Task state. Failure, timeout, or abort
removes only the tombstone and restores visibility; retry reacquires the fence.
Configured Component credentials and Blueprint credential selections protect
their referenced value, including selections accepted by a waiting Task before
execution capture. Replace or remove that selection before deleting the value.
Other unpinned references resolve through the remaining normal fallback or fail
when no value remains.

Exact execution pins are different from desired references. Existing Script
source guards remain in force. Under [Service release and recovery](../decisions/service-release-and-recovery.md#recover-the-pinned-configuration-not-current-configuration),
a recoverable Task also blocks deletion of its exact Secret value with
`resource.in_use` until recovery/retry authority releases it. Reservation,
deletion admission, Retry and finalization must fence the same membership.
A recovery pin identifies the operation, Secret metadata revision and ciphertext
digest; it contains no value bytes and creates no artificial Script reference.
Successful deletion must leave no retained value copy.

### S3-compatible Connectors

A Connector belongs to exactly one Environment. Names are unique within that
Environment and can be renamed. Connector lookup and Backup Policy selection never
fall back to another Environment, Project, or the Platform.

The MVP supports only `s3-compatible`. Its operator decisions are:

- an absolute HTTP or HTTPS endpoint without user information, query, or
  fragment and with an empty or root path;
- a lowercase 3..63-character bucket;
- an optional normalized relative prefix without a leading slash or dot
  segment;
- an explicit 1..64-byte printable-ASCII region, including `auto` when the
  operator selects it; and
- required `path_style`, because SDK defaults are not reproducible product
  intent.

Credentials contain exactly `access_key` and `secret_key`. Each independently
chooses exactly one source:

- `secret_ref` names a reusable `env_var` Secret key and resolves it at use
  time through the owning Environment's Project then Platform fallback;
- `entry_id` selects a protected literal variable or file with the exclusive
  **Backup Connectors** grant in the same Environment. Set its value in
  Environment Configuration. A Connector can reference an empty placeholder,
  and operations requiring the credential fail before contacting the endpoint
  until the value is filled in; or
- direct `value` is a non-empty write-only input encrypted as
  Connector-subordinate state.

A direct Connector credential is not returned and does not become a reusable
Secret. A Secret-backed credential stores its authored key, not a reverse
reference or copied value, so rotation needs no Connector rewrite. Secret
deletion is not blocked by a Connector; later use resolves the remaining
fallback or fails closed.

To keep storage credentials in the Environment, open **Workloads →
Configuration → Add configuration**. Create a protected literal for each
credential and select **Available to → Backup Connectors only**. Then open
**Delivery & recovery → Backup destinations** and choose **Add destination**
or edit an existing one.
For each credential, select **Environment Configuration** and pick its Entry.
Use `--access-key-entry` and `--secret-key-entry` with Entry IDs on the CLI.
The [Entry grant](storage-and-entries.md#entries) keeps these values out of the
application environment and mounts.
Each operation captures the selected Entry's value generation. Rotating a
value affects new operations, and a retry uses its captured generation or fails
if that generation is unavailable. A file Entry supplies its complete contents.

Connector CRUD performs no endpoint or credential probe. Create and reads are
synchronous. Edit changes supplied settings only and keeps the stable id, owner
and kind. Use **Edit** in **Backup destinations**, `connector edit`,
or `PATCH /connectors/{id}`. API edits require the exact `ETag` from a fresh
detail read in `If-Match` and an `Idempotency-Key`; stale edits fail rather than
overwrite newer changes. Omitted credentials retain their current sources and
encrypted values. Select a replacement value, Secret reference or protected
Entry to change one credential without revealing either existing value.

Editing is blocked during active Environment Backup, Restore, rotation, prune
or deletion operations. Endpoint, bucket, prefix, region and addressing cannot
change while Recovery Points or orphan cleanup still retain that destination.
Create a new Connector for a different destination while keeping old backups.
Name and credential changes remain available when idle; replacement credentials
must retain access to the existing objects. GP does not copy old credentials or
rewrite historical Recovery Points, and saving does not probe provider access.

Delete uses a Controller finalizer and is blocked by an enabled
Backup Policy, any Recovery Point, or orphan authority that still retains the
Connector. Failed or uncertain remote cleanup must retain the credential and
reference authority needed for retry and diagnosis.

### Test a Connector

**Test connection** checks storage permissions independently of Save. It is
available in the Connector create/edit form and saved details. The CLI offers
`connector check NAME`, `--changes-file PATH|-` for unsaved JSON edits, or
`--draft-file PATH|-` for an unsaved creation draft. A draft check does not create
or edit a Connector. Direct credential values remain write-only inputs.

The Controller captures the selected settings and credential versions when it
accepts the check. It writes a small, uniquely owned object, reads and verifies
it, exercises multipart upload, then deletes/aborts its temporary content and
verifies cleanup. It never reads or removes existing Backup objects. The probe
and cleanup have separate bounded deadlines; provider failure does not block Save.

Follow the returned Task to see individual stages, safe failure reasons, tested
settings, execution location and timestamps. Saved details retain the latest
saved check while its Task is retained; draft checks do not replace it. A settings
or credential-version change marks the result stale. A passing result records
access at that time, not ongoing availability or Backup/Restore qualification.
Read an exact result with `connector check-result TASK_ID`, or use
`connector check-result --latest NAME` for the latest saved attempt.

If cleanup is incomplete, the result lists the owned object keys and multipart
upload ids. GP retains the captured encrypted credentials and exact Secret pins,
blocking their deletion until cleanup finishes. **Retry cleanup only** (CLI:
`task retry TASK_ID --work WORK_ID --attempt NUMBER`) authorizes a cleanup
attempt for the same Task and work item; it never repeats the
probe or certifies permissions. Cleanup of an older failure does not replace a
newer check. An interrupted check is not automatically rerun. Start a new
**Test connection** when you want a fresh permission check.

An active check or pending cleanup also blocks removal of its Environment and
containing hierarchy. This includes unsaved drafts: removing their parent must
not strand temporary remote content or prevent cleanup retry.

An unsaved direct-credential R2 draft passed live permission and independently
checked cleanup in [H104](../acceptance.md#historical-evidence-register). Saved/edited
Connectors, Secret-backed credentials, interrupted cleanup and staleness remain
unqualified.

## Security and availability

Values are encrypted with the Controller's age protector. Credential delivery is
limited to the exact active operation. Ordinary responses and diagnostics must
not disclose values; transient references are released after use. GP cannot
promise complete in-process zeroization of copies held by SDK or TLS internals.

The S3 adapter uses the declared endpoint and credentials, not ambient host
credentials or proxy settings. Connector CRUD does not qualify a provider or
prove that Backup/Restore works. Config, Volume and PostgreSQL capture/Restore
are implemented; [Backups](backups.md) describes their operation and remaining
qualification limits.

[Storage and idempotency decisions](../decisions/storage-and-idempotency.md)
explain Secret ownership and resolution. [Backup recovery](../decisions/backup-recovery.md)
records provider requirements and credential retention during remote cleanup.
