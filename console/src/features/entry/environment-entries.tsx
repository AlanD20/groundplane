import {
  ConfigurationActions,
  type BulkConfigurationKind,
} from "@/components/common/configuration-actions";
import { ConfigurationPanel } from "@/components/common/configuration-panel";

import { useRequiredParams } from "@/lib/router";
import { useStore } from "@/lib/store";
import type { Environment, EnvironmentEntry, Service } from "@/lib/types";

import { useEffect, useState } from "react";
import { Link, useSearchParams } from "react-router-dom";
import { BulkEntryEditor } from "./bulk-entry-editor";
import { aliasDependents, isAliasSource } from "./entry-alias";
import { EntryEditor, type EntryEditorSeed } from "./entry-editor";
import { ConfigurationList } from "@/components/common/configuration-list";
import { EntryRemoveDialog } from "./entry-remove-dialog";
import { ConfigurationRow } from "@/components/common/configuration-row";
import { entryExposureLabel } from "./entry-exposure";
import { entrySourceLabel } from "./entry-source-label";

export function EnvVarsCard({
  env,
  service,
}: {
  env: Environment;
  service?: Service;
}) {
  return (
    <EntryConfiguration
      key={`${env.id}/${service?.id ?? ""}`}
      env={env}
      service={service}
    />
  );
}

function EntryConfiguration({
  env,
  service,
}: {
  env: Environment;
  service?: Service;
}) {
  const store = useStore();
  const params = useRequiredParams("tenant", "project");
  const projectId = store.getProject(params.tenant, params.project)?.id;
  const [search, setSearch] = useSearchParams();
  const [editor, setEditor] = useState<EntryEditorSeed | null>(null);
  const [removing, setRemoving] = useState<EnvironmentEntry | null>(null);
  const [saving, setSaving] = useState(false);
  const [bulkOpen, setBulkOpen] = useState(false);
  const [bulkKind, setBulkKind] = useState<BulkConfigurationKind>("variables");
  const [query, setQuery] = useState("");
  const [typeFilter, setTypeFilter] = useState("all");
  const [focusedId, setFocusedId] = useState<string>();
  const entries = service
    ? env.entries.filter(
        (entry) =>
          entry.exposure.includes("all") ||
          entry.exposure.includes(service.name),
      )
    : env.entries;
  const focusEntry = search.get("focusEntry");
  const fromConnection = search.get("fromConnection");
  const fromValue = search.get("connectionValue");
  const fromGrant = search.get("connectionGrant") ?? "";

  useEffect(() => {
    if (!fromConnection || !fromValue) return;
    const attach = env.attaches.find((item) => item.id === fromConnection);
    const fact = attach?.factSets
      .find((set) => (set.grantAttachId ?? "") === fromGrant)
      ?.facts.find((item) => item.key === fromValue);
    if (!fact) return;
    setBulkOpen(false);
    setEditor({
      connection: {
        attachId: fromConnection,
        grantAttachId: fromGrant,
        key: fromValue,
        secret: fact.secret,
      },
    });
    setSearch(
      (current) => {
        const next = new URLSearchParams(current);
        [
          "fromConnection",
          "connectionValue",
          "connectionGrant",
          "connectionSecret",
        ].forEach((key) => next.delete(key));
        return next;
      },
      { replace: true },
    );
  }, [fromConnection, fromValue, fromGrant, env.attaches, setSearch]);

  useEffect(() => {
    if (!focusEntry) return;
    setEditor(null);
    setBulkOpen(false);
    setQuery("");
    setTypeFilter("all");
    setFocusedId(focusEntry);
    setSearch(
      (current) => {
        const next = new URLSearchParams(current);
        next.delete("focusEntry");
        return next;
      },
      { replace: true, preventScrollReset: true },
    );
  }, [focusEntry, setSearch]);

  function canEdit(entry: EnvironmentEntry) {
    return (
      !service ||
      (entry.exposure.length === 1 && entry.exposure[0] === service.name)
    );
  }

  const editedEntry = entries.find(
    (entry) => entry.id === editor?.entry?.id && canEdit(entry),
  );
  const focus = entries.find((entry) => entry.id === focusedId);
  const currentRemoval = env.entries.find((entry) => entry.id === removing?.id);
  const removalDependents = removing
    ? aliasDependents(env.entries, removing)
    : [];

  function closeEditor() {
    setEditor(null);
  }

  function openEditor(seed: EntryEditorSeed) {
    setFocusedId(undefined);
    setEditor(seed);
  }

  function labelSource(entry: EnvironmentEntry) {
    return entrySourceLabel(entry, env, store.reusableSecrets, projectId);
  }

  const activeEditor = editor && (!editor.entry || editedEntry) ? editor : null;
  const form = activeEditor && (
    <EntryEditor
      key={
        activeEditor.entry?.id ??
        activeEditor.aliasSource?.id ??
        activeEditor.connection?.key ??
        "new"
      }
      seed={activeEditor}
      env={env}
      service={service}
      projectId={projectId}
      onClose={() =>
        setEditor((current) => (current === activeEditor ? null : current))
      }
      onRemove={setRemoving}
      onSavingChange={setSaving}
    />
  );

  function renderEntry(entry: EnvironmentEntry) {
    const literal =
      entry.source.kind === "literal" ? entry.source.literal : undefined;
    const aliasKey =
      entry.source.kind === "entry_ref" ? entry.source.entryRef : undefined;
    const sourceEntry = aliasKey
      ? env.entries.find(
          (candidate) => candidate.type === "env" && candidate.key === aliasKey,
        )
      : undefined;
    const editable = canEdit(entry);
    const editing = editedEntry?.id === entry.id;
    const dependents = aliasDependents(env.entries, entry);
    const protectedValue = entry.secret || entry.encryption === "age";
    return (
      <ConfigurationRow
        key={entry.id}
        label={entry.key ?? entry.path ?? entry.id}
        copyLabel={entry.type === "file" ? "Copy path" : "Copy key"}
        owner={"Environment " + env.name}
        file={entry.type === "file"}
        secret={entry.secret}
        encrypted={
          (entry.encryption ?? (entry.secret ? "age" : "none")) === "age"
        }
        emptySecretValue={entry.emptySecretValue}
        sourceKey={aliasKey}
        availability={entryExposureLabel(entry.exposure, true)}
        availabilityTitle={entryExposureLabel(entry.exposure)}
        editing={editing}
        editor={editing ? form : undefined}
        focused={focusedId === entry.id}
        source={
          entry.source.kind === "literal" ? undefined : labelSource(entry)
        }
        sourceHref={
          sourceEntry
            ? `?${new URLSearchParams({ view: "configuration", panel: "entries", focusEntry: sourceEntry.id })}`
            : undefined
        }
        value={protectedValue ? undefined : literal}
        loadValue={
          protectedValue || (entry.type === "file" && literal === undefined)
            ? () => store.revealEntry(entry.id)
            : undefined
        }
        detail={
          dependents.length > 0 && (
            <p className="text-xs text-muted-foreground">
              Used by {dependents.length}{" "}
              {dependents.length === 1 ? "alias" : "aliases"}
            </p>
          )
        }
        disabled={saving || bulkOpen || (!!activeEditor && !editing)}
        onEdit={
          editable
            ? () => (editing ? closeEditor() : openEditor({ entry }))
            : undefined
        }
        onRemove={
          editable && dependents.length === 0 && !editing
            ? () => setRemoving(entry)
            : undefined
        }
        onCreateAlias={
          !activeEditor && !service && isAliasSource(entry)
            ? () => openEditor({ aliasSource: entry })
            : undefined
        }
      />
    );
  }

  return (
    <>
      <ConfigurationPanel
        actions={
          <ConfigurationActions
            size="sm"
            adding={!!activeEditor && !activeEditor.entry}
            bulk={bulkOpen}
            disabled={!!editedEntry || saving}
            onAdd={(open) => (open ? openEditor({}) : closeEditor())}
            onBulk={(open) => {
              if (open) setBulkKind("variables");
              setBulkOpen(open);
            }}
          />
        }
        description={
          service ? (
            <>
              Edit values available only to {service.name}. Manage shared values
              in{" "}
              <Link
                className="font-medium text-primary underline-offset-2 hover:underline"
                to="?view=configuration&panel=entries"
              >
                Environment Configuration
              </Link>
              .
            </>
          ) : (
            "Manage values, files and aliases for this Environment. Deploy or apply the Blueprint to activate saved changes."
          )
        }
      >
        {!editedEntry && form}
        <BulkEntryEditor
          onLockChange={setSaving}
          kind={bulkKind}
          onKindChange={setBulkKind}
          serviceName={service?.name}
          env={env}
          bulkOpen={bulkOpen}
          setBulkOpen={setBulkOpen}
        />
        <ConfigurationList
          scope={env.id}
          entries={entries}
          pinned={editedEntry ?? focus}
          query={query}
          typeFilter={typeFilter}
          aliases={
            !service || entries.some((item) => item.source.kind === "entry_ref")
          }
          onQueryChange={(next) => {
            setFocusedId(undefined);
            setQuery(next);
          }}
          onTypeFilterChange={(next) => {
            setFocusedId(undefined);
            setTypeFilter(next);
          }}
          describe={(entry) => ({
            name: entry.key ?? entry.path ?? "",
            type:
              entry.type === "file"
                ? "file"
                : entry.secret
                  ? "secret"
                  : "variable",
            alias: entry.source.kind === "entry_ref",
            searchText:
              entryExposureLabel(entry.exposure) + " " + labelSource(entry),
          })}
          renderEntry={renderEntry}
        />
      </ConfigurationPanel>
      <EntryRemoveDialog
        entry={removing}
        dependents={removalDependents}
        shared={!!currentRemoval && !canEdit(currentRemoval)}
        environmentId={env.id}
        workspace={params.tenant}
        onClose={() => setRemoving(null)}
        onAccepted={(id) => {
          if (id === editedEntry?.id) closeEditor();
        }}
      />
    </>
  );
}
