# Console UX principles and standards

This is maintainer guidance for designing and reviewing the whole Console.
It defines the target standard for future changes; it does not claim that every
existing screen conforms. The [operator guide](features/console-and-api.md)
describes current behavior. [Product scope](mvp.md) owns resource semantics and
supported actions; this document owns their presentation and interaction rules.

The goal is to help operators find a capability, understand what it affects and
complete their work without losing context. All supported functionality must
remain discoverable. A cleaner appearance alone is not evidence of better UX.

## Principles

| Principle | Required consequence |
| --- | --- |
| Make scope and ownership obvious. | Show which resource is selected and where a value or resource belongs. Explain shared effects before editing. |
| Give capabilities a home and contextual access. | Use one consistent management workflow, reachable from the places that need it. |
| Keep capabilities visible; focus their details. | Named destinations and meaningful summaries remain available while lengthy forms and diagnostic output open on demand. |
| Group around recognizable work. | A destination's name predicts its contents. Independent workflows do not disappear into a generic bucket. |
| Preserve context while working. | Simple edits happen beside the relevant information; deeper work retains scope and a clear return path. |
| Make consequences and state truthful. | Distinguish saving, applying, running and observing. Show failures and incomplete work where the operator acts. |
| Use one interaction language. | Equivalent controls, terms, states and layouts behave consistently across scopes. |
| Make structure and editability visible. | Boundaries group related content; fields stand out from their editor; the editor includes its actions. Use explicit labels alongside visual state. |

## Scope and navigation

Ownership follows [Hierarchy](features/hierarchy.md), including the separate
Platform-owned Backing Service model. The Tenant → Project → Environment →
Service path is context, not a requirement to repeat the same menus at every
level. Sharing, referencing and inheritance are different concepts: do not imply
automatic inheritance from the hierarchy.

The following examples explain placement, not an exhaustive resource inventory:

| Context | Placement rule |
| --- | --- |
| Platform | Host and shared infrastructure management has a distinct home. Show consumers when a shared change affects them. |
| Tenant | Keep Projects and Tenant-scoped operations identifiable; do not suggest that every Project setting exists at Tenant scope. |
| Project | Keep Environments and Project-owned reusable inputs identifiable. Show which Environment is selected before an Environment action. |
| Environment | Manage its resources here. Show their relationships to Services rather than requiring operators to remember names across screens. |
| Service | Expose the resources used by this workload and its editable relationships: for example, a mount selects an Environment Volume. Link to the Volume's management workflow. |
| Backing Service | Show the shared instance and consuming connections distinctly. Consumer-specific work retains its consumer scope; do not invent an instance-wide capability. |

Separate **scope selection** (which Project, Environment or Service) from
**local navigation** (what to do with that resource). Keep ancestry visible and
switchable. Opening a child workspace replaces the parent's local navigation;
do not stack several levels of horizontal tabs. Local navigation contains only
work within the selected scope. Use breadcrumbs and an explicit parent link to
leave it; do not append unrelated Tenant or Project shortcuts to an Environment
menu. Global collection pages without local destinations use the Platform rail
alone, rather than filling a secondary panel with unrelated resources.

Use consistent names and relative ordering for equivalent destinations. Different
resource types may need different destinations. There is no fixed tab count.
When destinations exceed a usable tab row, use a labeled local navigation list
with visible section headings; a heading need not introduce another page.

Give meaningful destinations stable URLs. Browser Back and return links should
restore the relevant selection and list context. Scope switches must make the
new scope unmistakable and handle unavailable destinations explicitly.
Resource links out of a Service retain an explicit return to that Service and
destination, including when following a Task to its affected resource. Keep this
return distinct from hierarchical breadcrumbs and preserve it across local tabs.

Platform Settings separates Console preferences from Software updates. Updates
for Controller, Agent or both share this platform-wide home; Host detail pages
link there rather than embedding another update workflow. Keep runtime health
and startup configuration with their owning resources.

Secondary navigation supports expanded labels or an icon-only desktop rail, with
accessible labels, hover/focus tooltips and the active destination preserved.
Remember the preference; mobile navigation retains full labels. Editor expansion
and viewport form actions use the same navigation width.

## Grouping and discoverability

A proposed group must pass two questions: can an operator predict what is inside
from its name, and do its contents support a coherent task or resource lifecycle?
“Configuration,” “Connections” and “Settings” are not automatic answers. Name
independent destinations when a bucket combines unrelated work. For example,
public Routes and credentials for a Backing Service have different purposes;
the fact that both involve connectivity is insufficient to merge them.

Keep relevant capability destinations present when empty, with a named creation
or setup action. When an otherwise relevant action is unavailable, explain the
prerequisite or restriction. Respect authorization; visibility is not permission
to expose protected information.

An overview answers: what is this resource, what is happening, and what needs
attention? Summarize important relationships and state with direct actions.
Do not reproduce every form or create a second full navigation grid of cards.

Disclosures may contain lengthy diagnostics, identifiers or optional field
details. They must have specific labels. Core capabilities must not be accessible
only through “Technical details,” “Advanced,” “More,” hover or search. Search and
overflow menus supplement the visible navigation; overflow is appropriate for
secondary row actions, with consistent placement and accessible labels.

## Contextual actions and editing

One capability has one owning workflow. Contextual entry points reuse that
workflow with the correct resource selected; they do not create competing forms
or different semantics. This preserves [Console/CLI/API parity](api-cli.md).

Show a value's owner or source when it affects how the operator can change it.
For a reference, distinguish editing the source from replacing this resource's
reference. State the affected scope before saving a shared change. Follow actual
[Secret resolution and exposure](features/secrets-and-connectors.md); never
label a value “inherited” merely because it came from another scope.

Use inline forms for creation, editing and operation review, including deployment,
rollback and image actions. Place the form below the page or section heading,
above its collection. Right-side drawers are reserved for Task inspection and
notifications. Runner details expand inside their inventory row. Small confirmation
dialogs remain centered.
Use a workspace for extended work
with multiple resources or substantial history. Do not turn each toggle into a
separate page or put an entire resource's configuration into one large modal.
Avoid nested modal chains; dependent creation must retain or restore the original
selection and unsaved input.

In Service workspaces, edit mounts, runtime, image, healthchecks and networking
in place. Replace the selected summary with its editor while keeping the section
heading anchored and neighboring sections visible. Use a local Save/Cancel
boundary and distinguish unsaved drafts from saved configuration awaiting deploy.
Adding a mount creates one named new draft; editing it leaves other mounts readable.
Confirm destructive operations separately. Put
connection values and their variable/file usage beside the owning connection.

Follow the [workspace presentation standard](#workspace-presentation) for summaries
and inline editors. Links name their destination; reserve editor wording for
actions that actually open an editor.

Use the shared searchable selector for resource references; use the regular
custom selector for short fixed choices. Native browser autocomplete is not a
resource picker. Secret reference pickers retain explicit manual reference entry.
Backing Service consumers offer searchable Tenant, Project and Environment
filters alongside text search. Parent selections narrow child choices and clear
their selections; labels disambiguate identically named resources by scope.
Filter changes reset pagination, with a single action to clear all filters.
Value rows provide labeled copy actions and a stable empty-value placeholder;
copying an empty value copies the empty string, never its placeholder.
Present variables and files as readable entries: key or path and value first,
source and sharing information second. File contents may use a bounded preview.

Display current values before asking operators to edit. Keep validation near the
field and the primary action visible. Make Save/Cancel and unsaved changes
explicit for staged forms. An immediately applied control must communicate that
behavior and report pending, success and failure; do not mix immediate and staged
edits without distinguishing them.

Separate initial loading from background refresh. Once loaded, keep content and
open editors mounted while revalidating; preserve drafts, focus and scroll, and
do not disable a form merely because a poll is in flight. Keep refresh failures
visible until a successful read, with stale or unavailable state explained.
Actual saves, resource changes and action prerequisites retain their own locks.

Name actions by their effect. Saving desired configuration is not deploying it;
accepted work is not completed work; completed work is not proof of application
health. Surface relevant pending changes and Task progress next to the affected
resource, with a link to detailed work and a return path. Show unavailable or
stale observations honestly. Destructive actions must identify the target and
data consequences using the owning feature's actual contract.

## Concise interface copy

Let labels, values and controls explain routine interactions. Remove definitions
of familiar resources, instructions that repeat the button, and backend execution
narration. Do not add a helper paragraph to every field or section. Optional
syntax or uncommon field semantics belong in a focused tooltip; omit redundant
copy rather than replacing it with a help icon.

Keep errors, disabled-action reasons, shared effects and irreversible consequences
visible where they affect a decision. State each consequence once, briefly.
Before confirmation, show the chosen inputs and actual impact, never a speculative
numbered Task checklist. After acceptance, show recorded progress and failures.

Task inspection follows the [execution viewer contract](#task-execution-viewer).
Use compact copyable references and timing beside the title. Avoid separate walls
of identifiers, repeated status summaries and implementation terminology.

## Task execution viewer

Action review forms put **Execution timing** in its own final section, after
resource configuration. **Start immediately** is the default; **Wait for Tasks**
reveals the shared paginated unfinished-Task chooser. Show readable action and
scope labels; IDs remain searchable and inspectable. Completed selections stay
visible rather than silently changing an unsent request.

Implemented target for the [Task redesign](decisions/task-execution-redesign.md),
with candidate-specific browser proof and limits in the [QA matrix](qa-matrix.md).
This replaces the terminal-first presentation requirement. Keep the
existing dedicated Task drawer and shared controls; a terminal-styled event dump
is not the primary explanation of an operation.

The first screen must answer four questions without opening technical details:
what action is happening, what has finished, what is waiting or failed, and what
the operator can do next. Use this reading order:

1. **Action summary:** action and linked resource, scope, host, status and elapsed
   time. Show the selected readable image tag or source ref when relevant, with
   its captured digest available on demand. Do not repeat this metadata per step.
2. **Current result or blocker:** one concise explanation of the active stage,
   failure, dependency or required intervention. Report serving-runtime impact
   only when verified; distinguish unknown impact from a preserved old release.
3. **Execution:** a structured list of named stages with status, duration and a
   short useful result. Expand a stage for its evidence and attempts.
4. **Contextual actions:** valid actions supplied by the Controller, such as Abort,
   Retry execution or Retry cleanup, plus links to the affected resource and its
   logs when available. Explain unavailable relevant actions without inventing
   repair buttons or presenting every action as available.

For multi-resource Tasks, use a compact status list and one selected execution
panel. Prioritise failed or active work initially; preserve the operator's
selection while refreshing. Load detailed evidence only for the focused resource.
Separate Steps, Events and Execution details with the shared tabs. Stage rows
show a short observed result when collapsed, with complete evidence on expansion.
Open failed or unknown stages initially. Never make a cleanup success hide the
original failure.

### Execution detail, not numbered filler

Stage names describe work: Prepare configuration, Start candidate, Check readiness,
Switch traffic, Drain previous containers. Use operation-specific stages for
Backup, image Fetch and other actions, not a deployment checklist everywhere.
Derive stages from captured execution information. Distinguish planned/not-started,
running, succeeded, failed, skipped and cancelled states; skipped includes its
reason. A healthcheck retry updates its stage rather than appending repeated rows.
No fabricated percentage, timer-based progress or animation implying execution
while the Agent is disconnected. A completed-stage count is not elapsed-work
percentage, especially while dependencies are still preparing more work.

Expanded stage details show the exact safe target, expected condition, observed
result, start/end times, deadline, execution attempt and diagnostic code when
recorded. For example, a readiness failure can show TCP port 8080, connection
refused, elapsed wait and remaining deadline. An image Fetch can show bytes/layers
only when the executor actually reports them. Mark Controller receipt times as
receipt times; do not present them as measured process start times.

Keep low-level events in a searchable, filterable execution-log disclosure with
timestamps and copy support for safe diagnostic text. Do not require that view to
understand a failure. Put Task/attempt IDs, digests and protocol metadata in
Technical details. Never expose credentials, secret values, arbitrary subprocess
output or sensitive command arguments to make the display appear more complete.

### Failures, waiting and grouped work

Show the original failed stage, concrete cause, affected runtime and next available
action together. Cleanup has its own status and stages below the original failure;
successful cleanup never produces an overall green success for the failed action.
Earlier attempts remain inspectable, not overwritten by the current attempt.

Waiting names the dependency or conflicting Task and links to it. Agent connection
loss shows the last received update and explains that execution outcome is not
yet known. Expired or missing diagnostics are explicitly unavailable, not blank
steps or reconstructed success.

Blueprint Apply groups work by resource with running/failed/waiting/completed
counts and status filters. Each resource expands into the same stage viewer;
independent parallel work is not drawn as one fictional serial sequence. Preserve
existing pagination for long collections. Surface failed and blocked resources
without requiring the operator to open every item.

Live updates preserve expanded stages, selected filters and reading position.
Follow-live scrolling is explicit; scrolling back pauses it and offers a return
to the latest event. Opening a Task never silently reruns it. Use text and icons
as well as color, keyboard-accessible disclosures and contained long values.

The redesign's read model must supply these structured facts consistently to
Console, CLI and API. The Console must not parse backend prose or poll current
resource state to invent historical execution details. These requirements specify
information hierarchy and behavior, not a completed visual prototype or UI parity.

## Locked reference design

The Service detail workspace is the accepted visual and interaction reference.
Preserve its current layout, typography, resource metadata, section boundaries,
inline editors, contrasting fields, highlighted action footers and log viewer.
An Environment or Platform consistency pass must reuse these patterns, not
redesign Service detail incidentally through shared CSS changes. Changing this
reference requires an explicit design decision from the user.

Use the existing workspace-section styles, InlineEditorRegion, SettingsDraft,
CompactReference and Service entry/mount presentation as implementation examples.
Match equivalent work while retaining each resource’s scope and capabilities.
Creation should identify a new draft; a successful create returns to the saved
summary with the new resource identifiable. Ordinary edits stay in context;
destructive review and recovery confirmation retain focused dialogs.

## Mutation freshness

Successful synchronous writes update the authoritative local resource state.
Asynchronous acceptance is not completion: observe the durable Task and refresh
the affected resource graph during progress and when it settles, including
failure or recovery that may have changed state. Refresh ownership must outlive
the initiating dialog. Visible collections revalidate on focus, reconnect and a
bounded interval so CLI/API changes do not require a browser reload.
Coalesce matching invalidations, reject superseded reads, preserve deletion
fences and keep errors retryable without a browser reload. Do not wipe mounted
editors, selections or unsaved drafts when replacing read models.

Large structured documents use the shared code editor with fold gutters and
explicit Fold all / Expand all controls. Folding must work in read-only views,
must not change document content, and must remain independent of saving or Apply.
The shared editor provides Find (Ctrl/Command+F), match navigation and replacement
in editable mode. Read-only views retain search without replacement controls.
Find/Replace uses the actual shared Input, Checkbox and Button components;
third-party default controls must not introduce a second visual system.
Search fields and match highlights use theme tokens in both light and dark modes.

## Workspace presentation

Use the same visual structure for equivalent work across Tenant, Project,
Environment, Service and Backing Service pages. The resource determines the
content; it does not need its own visual treatment for ordinary fields and edits.

- **Resting sections:** use subtly outlined, rounded rows with a neutral surface
  and 16px padding inside workspace panels. Keep related information together
  and separate neighboring rows with consistent spacing. Avoid both unbounded
  content and repeated nested cards that obscure the grouping.
- **Labels and values:** separate a section's heading and description from its
  details with a vertical divider in wide layouts and a horizontal divider when
  stacked. Preserve readable spacing on both sides; a two-column layout alone
  does not establish the boundary. Simple value rows need no extra label column.
- **Active editors:** highlight the complete editing section with a soft primary
  tint and outlined border, retaining its padding and heading. Include an explicit
  editing or new-draft label. Keep neighboring summaries visible and neutral.
  Do not nest another editor card inside the highlighted section.
- **Fields:** give text inputs, textareas and selector triggers an opaque surface
  and a stronger border so they remain identifiable against the tint in both
  themes. Preserve visible focus, validation, disabled and open-selector states.
  A highlighted editor must not camouflage its controls.
- **Actions:** active page editors use the shared viewport action bar. Keep it
  visible at the bottom of the browser viewport throughout editing, even when
  the form scrolls away. Show the owning editor; show Unsaved changes only when values differ from
  their baseline. Reserve page space, retain native form submit
  and disabled behavior. Permit one active editor per page: close an unchanged
  editor when switching, and require explicit discard for a changed draft.
  Keep editing preserves the current draft and cancels the attempted editor.
  Never stack viewport action bars. When the Host terminal is docked, position
  the action bar above it and follow terminal resizing and hiding. Fullscreen
  workspace editors reserve that same terminal space.
  Keep the sidebar clear on desktop and wrap controls on narrow screens. Use the
  opaque editing tint, a top divider without shadow, 16px padding and mobile safe-area
  padding in both themes. Resting settings and modal confirmations keep their
  local actions; saving or closing an editor removes its viewport bar.
- **Resource rows:** establish a clear hierarchy of identity, primary value and
  secondary details. For a mount, show the Volume with an icon, the container
  path on a subtle code surface, then access mode and any saved-state feedback.
  Use the same row boundary as other workspaces; keep Edit/Remove clearly attached
  to their row and long paths contained.

Use the shared [workspace section and footer styles](../console/src/components/common/workspace-section.ts)
and [theme tokens](../console/src/index.css) for these states. Use the shared
[settings draft](../console/src/components/common/settings-draft.tsx) for forms
edited directly on a settings page: show unsaved state, restore the saved values
on Cancel, and keep actions inside the same section. Separate immediately applied
controls from these drafts and label their effect explicitly. Use the shared
[inline editor region](../console/src/components/common/inline-editor-region.tsx)
when replacing a summary with a form, keeping the heading anchored, moving focus
into the form without a scroll jump and respecting reduced-motion preferences.
Refine shared primitives when a common pattern needs improvement instead of
copying their classes into page-specific variants. Specialized surfaces such as
logs retain the structure needed for their task while sharing typography, tokens
and controls.

Deployment history expands in place in both Environment and Service views. Reuse
the same row and detail components, show the execution log first and disclose
configuration and execution metadata below it. Fetch details only while expanded
and stop polling and event streams when the row closes. Direct links remain valid.

Small popup actions use a normal footer with a spaced divider, without sticky
positioning or a shadow. Viewport-pinned actions belong to inline forms.

Image selectors offer Fetch image beside Refresh. This small request popup
closes on accepted Task dispatch; Task notifications own background progress and
terminal observation refreshes the inventory. Preserve the surrounding editor.
Task dispatch/status/failure is not an unsaved configuration draft. Inline Task
reviews release editor ownership on submission; returning to review establishes a
fresh baseline. Small Task popups never inherit a parent inline action bar.

The shared draft owner blocks page/tab navigation when the edited values differ
from their baseline, offering Keep editing or Discard. Refresh, tab close and
external navigation use the browser beforeunload warning. Untouched forms and
changes reverted to the baseline do not prompt. Editor search, folding, preview
and fullscreen are viewing state, not edits. Cancel/save ends draft ownership. Discarding for navigation must preserve the
requested destination; editor cleanup must not issue a competing navigation.

Editor workspaces use the shared CodeEditor, including bulk variable editing.
Expand editors within the browser tab workspace, retaining the left navigation,
header and active form actions. Do not use native browser fullscreen. Preserve
the document, undo and selection, with an explicit exit and Escape support.
Fullscreen changes viewing space, never saves or applies changes. Preview, search and read-only rules are identical in both sizes.

Collection creation has one header action, without a duplicate empty-state action.
Use the shared CreationButton to hide that entry action while its form is open;
submission belongs to the form footer. Keep Add buttons inside an existing draft
when they append members or fields rather than open a second creation form.

Forms group related fields and use two columns when space permits; stack on narrow
screens. Give multiline editors, long values and multi-select exposure full rows.
Do not create tall single-column forms merely because fields are separate controls.
Align paired fields at their labels and controls; helper text must not stretch the
neighboring field. Repeated input cards keep their remove action at the trailing
top edge, with an accessible name and tooltip for icon-only actions.

Required retyping belongs in a focused confirmation popup, never in the inline
editor or viewport footer.

Typed confirmation is reserved for destructive data/configuration loss or an
explicit capability requirement. Rollback and removing Routes, deployment-group
definitions or Runners use impact review plus an explicit action, without retyping.
Sticky action placement does not reduce an operation risk or waive authoritative
removal previews, tokens, overwrite warnings or data-loss confirmations.

Connection management owns Attach creation/removal and access. Connection values
is a lookup of generated outputs, collapsed by connection by default; both reuse
existing reveal protections. Backing Service consumers show Service plus Tenant,
Project and Environment context, with details in the same card.

Topology shows Zone membership left to right on wide screens and stacks on narrow
screens. Place selected details within that Zone, never after the entire graph.
Do not imply traffic reachability from membership edges. Custom hook examples must
be valid command arrays; shell comments belong inside the shell argument, never
JSON comments. Inserting a sample is explicit and must not overwrite existing code.

Topology uses the shared pan/zoom board with Zone-membership groups, Routes,
Services, declared dependencies, backing connections and mounted Volumes.
It visualizes saved relationships, not inferred reachability or unsaved YAML.
Keep Add Zone and Manage Zones in the topology workspace. Add Service belongs
only to the Environment Services page; neither its action nor its form appears
on other Environment pages. Relationship layers start enabled and expose their counts.
Selecting a node highlights each direct connection from endpoint to endpoint
above dimmed unrelated paths, including the complete shared-trunk segment and
arrowhead. Never highlight unrelated branches of a shared trunk. Use theme tokens.
Drag empty canvas to pan; wheel pans; Ctrl/Cmd+wheel zooms at the pointer.
Focused board Ctrl/Cmd +/- zooms, Ctrl/Cmd0 resets, arrows pan. Provide visible
zoom and fit controls inside the board frame, preserve node clicks and release
capture on cancellation. Keep layer visibility and resource-type highlighting in
compact shared menus. Type highlighting emphasizes matching nodes and complete
direct paths, including disconnected matching nodes. Fullscreen uses the shared
workspace expansion behavior, retains navigation, preserves camera/selection, and
exits with Escape. Zone summary buttons include internal padding.

Use the shared BrandMark and assets in [branding](../branding/README.md) for the
Console and public site. Keep the mark legible at favicon size and use themed
primary colors inside the UI. Landing-page illustrative connections retain their
flow animation; reduced-motion preferences disable it.

## Language and shared presentation

Use familiar, specific labels with one meaning throughout the Console. Action
labels use a verb and object when the object is otherwise ambiguous. Avoid
implementation vocabulary in operator instructions and vague section names.

Name configurable infrastructure by its role: the Environment proxy may use Caddy
or Envoy. Show the saved implementation separately from an unsaved selection and
from installed software identity.

Friendly labels must preserve domain distinctions. “Variables & files” can explain
Entry exposure; “Backing connections” can introduce Attaches. Keep canonical terms
available in contextual help and documentation so operators can connect Console,
CLI and API usage. Connection values, reusable Secrets and exposed variables are
not interchangeable. A Task is not necessarily a deployment.

Compose existing shared controls and design tokens rather than inventing local
variants. Equivalent summaries, editors, status indicators and empty/error states
should share their structure and interaction. [Architecture](architecture.md#console)
owns implementation placement.

Use locally bundled IBM Plex Sans for interface text and IBM Plex Mono for code,
logs and machine-readable values. Shared controls and navigation use 14px text;
secondary text uses 12–13px, section headings 18–20px and page titles 28px.
Use regular, medium and semibold weights for text, controls and headings. Prefer
these shared sizes over tiny local overrides; check wrapping in narrow layouts.

Use persistent labels for resource navigation and important controls. The header
groups Platform navigation into Workspaces, Infrastructure, and Operations. On
narrow screens, the group buttons use icons with accessible names and labels on
hover and keyboard focus. In the secondary navigation, pair destination
labels with icons, separate groups with space and rules, and distinguish section
headings from links. Mark the selected destination with shape and weight as well
as color. Support keyboard
operation, visible focus, labeled fields and predictable focus return after an
editor closes. Do not communicate state through color alone or make essential
actions depend on hover.

Long names, errors, Secrets and connection strings must stay inside page and
dialog boundaries at narrow widths. Wrap ordinary text; use bounded scrolling
where code or logs need it. Truncation must provide access to the complete value.
Keep Copy and reveal/hide controls usable without expanding the layout. Do not
reveal sensitive values automatically to improve discoverability.
Log rows give messages most of the space; source labels stay on one line with
full container identity available through keyboard-accessible details. A selected
container needs one identity above its output, not one on every line. Keep network
Zones visible on Service overviews. Beneath the resource title, group compact,
copyable identity with the last Agent report and its validity timestamp. Show
seconds and the timezone, retain access to the complete identifier, and explicitly
mark unavailable or expired reports. Keep that metadata available across local tabs.

## Applying and reviewing the standard

Before changing navigation, map the affected capabilities across the whole
hierarchy. Use the product contract, operator guides and implementation together;
an absent UI action does not narrow the product contract. For each capability,
record its owner, consumer contexts, operator task, destination, action entry
points and effect. Use a task-local working map rather than maintaining another
permanent product inventory.

Account for every existing action in that map. Review coherent journeys across
scopes, including these representative cases:

- Switch between a Project's Environments and identify which one an action affects.
- Use a Project Secret in a Service variable while understanding source and exposure.
- Connect a Service to a Backing Service and find that consumer's connection values.
- Mount an Environment Volume from a Service and distinguish saving from deploying.
- Follow a failed deployment into its Task and logs, then return to the workload.
- Find Environment backup and recovery operations without confusing them with shared instance management.

A review must answer: can the operator find the capability without guessing a
catchall category, understand its owner and effect, finish the task, and return
without rebuilding context? Include empty, unavailable, pending and failed states;
check narrow layouts and keyboard access for changed interactions. Verify that
the reorganization has not dropped unrelated capabilities.

For new or changed workspace UI, compare the read-only and editing states side
by side in light and dark themes and at wide and narrow widths. Check that rows
remain distinct, label/value dividers adapt, fields stand out, and the highlight
includes the action footer. Review a new draft, a long value and an empty value
where applicable. Confirm focus and validation remain visible and that Save/Cancel
affect the section the operator expects. Reuse the shared primitives above;
document a concrete workflow reason for any different treatment.

List details and editors expand **inside the same owning card or row**, directly
below its summary and actions. A panel after the collection, a sibling card, or
a jump to the bottom of the page is not an inline expansion. Section editors
(such as Backup policy) open inside their section beneath its header, before
summary/history content. Page-level actions belong below their page header. The same
disclosure button opens and closes details, exposes its expanded state, and
keeps focus; inspection must not scroll to a detached panel after the list.
New-resource forms appear beneath the owning collection header, before existing
rows. Reuse AnimatedSection/Disclosure for expansion and TableExpansion for table
rows; keep expanded draft rows mounted through filtering, sorting and pagination.
Read-only details use a divider within the parent, not a nested editor card or
sticky action bar. The trigger toggles both ways and exposes aria-expanded.
Arrange short facts in a responsive two/three-column grid; reserve full-width
rows for URLs, paths and other potentially long values. Keep long values contained
and copyable. Put optional YAML or verbose metadata behind a named disclosure.
Only editing states receive the highlighted surface and viewport action bar;
Close actions remain local and ordinary.
Use the shared ResourceForm for ordinary creation and editing; reserve dialogs
for confirmations without configuration fields. Task inspection keeps its dedicated
drawer; Runner details expand within their inventory row across Tenant, Project
and Environment views. Scope an open form to its owning navigation destination. Global creation shortcuts navigate there before opening it; they
must not leave a form hanging above unrelated tabs. Add Service protects an
unsaved draft when navigating away.
When configuring an existing component, expand its current section in place;
keep the section mounted and animate its height with reduced-motion support.
The highlight surrounds both the added fields and their action footer. Do not
append a detached configuration card beneath the component list.
Use full-width form panels with bounded inputs and pair related short fields on
wide screens; stack them on narrow screens. Use the shared AnimatedSection for
disclosures and InlineEditorRegion for summary/editor replacement. Keep the outer
region mounted so opening, closing and asynchronous content changes animate;
closed content must be inert and removed after exit, with reduced-motion support.
Reorderable lists use the shared ReorderList drag handle alongside their up/down
buttons; dragging changes draft order only and respects the same locked items and
saving state. Group section actions together at the header's trailing edge.
Long paths and identifiers must not push row actions outside the visible area.

Alternating log backgrounds use explicit theme tokens with a visible difference
from the log surface in both themes. Stripe the complete logical entry, including
wrapped lines, and retain readable timestamps, source labels and output text.

Observe wrong turns, unexplained labels and unnecessary context switches in
representative operator walkthroughs. Fewer tabs or clicks alone do not establish
success. Follow [delivery verification](delivery.md#verification-ladder); these
review questions do not require static source tests or a full release gate for
every layout change. Record any exception with its concrete reason and affected
workflow so it can be reviewed rather than silently becoming another convention.

The public installation site imports the Console palette, fonts and shared UI
primitives rather than maintaining copied control styles. Keep light/dark modes,
keyboard focus, reduced motion and responsive layouts aligned. Public marketing
content remains independent of live Console state.

## Rationale and references

Predictable navigation and consistent names reduce the need to relearn controls;
see W3C's guidance on [consistent navigation](https://www.w3.org/WAI/WCAG22/Understanding/consistent-navigation.html)
and [consistent identification](https://www.w3.org/WAI/WCAG22/Understanding/consistent-identification.html).
Visible choices and context support [recognition rather than recall](https://www.nngroup.com/articles/recognition-and-recall/).
[Progressive disclosure](https://www.nngroup.com/articles/progressive-disclosure/)
informs focused detail, with the Groundplane-specific requirement that capability
destinations stay discoverable.

These principles favor a visible task structure with contextual editing over
either one page containing every form or many tiny pages. The tradeoff is that
navigation and summaries need deliberate maintenance as capabilities grow.
The sources inform this standard; they do not prescribe Groundplane's menu tree
or prove that the current Console is usable or accessibility-conformant.
