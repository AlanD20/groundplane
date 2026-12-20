import { useEditorSession } from "@/components/common/editor-session";
import { useState } from "react";
import { Button } from "@/components/ui/button";
import {
  ResourceForm,
  ResourceFormFooter,
  ResourceFormHeader,
  ResourceFormTitle,
} from "@/components/common/resource-form";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { useStore } from "@/lib/store";
import type { Project } from "@/lib/types";

export function ProjectNameForm({
  project,
  busy,
  setBusy,
  onClose,
}: {
  project: Project;
  busy: boolean;
  setBusy: (busy: boolean) => void;
  onClose: () => void;
}) {
  const store = useStore();
  const editorSession = useEditorSession();
  const [name, setName] = useState(project.name);
  const [error, setError] = useState<string | null>(null);
  async function save() {
    if (busy || !name.trim() || name.trim() === project.name) return;
    setBusy(true);
    setError(null);
    try {
      await store.editProject(project.id, name.trim());
      editorSession?.finish();
      onClose();
    } catch (cause) {
      setError(
        cause instanceof Error ? cause.message : "Unable to save display name",
      );
    } finally {
      setBusy(false);
    }
  }
  return (
    <ResourceForm
      open
      onOpenChange={(open) => {
        if (!open && !busy) onClose();
      }}
    >
      <form
        onSubmit={(event) => {
          event.preventDefault();
          void save();
        }}
        className="space-y-4"
      >
        <ResourceFormHeader>
          <ResourceFormTitle>Edit display name</ResourceFormTitle>
        </ResourceFormHeader>
        <div className="space-y-2">
          <Label htmlFor="project-display-name">Name</Label>
          <Input
            id="project-display-name"
            value={name}
            disabled={busy}
            onChange={(event) => setName(event.target.value)}
          />
        </div>
        {error && (
          <p role="alert" className="text-sm text-destructive">
            {error}
          </p>
        )}
        <ResourceFormFooter>
          <Button
            type="button"
            variant="outline"
            disabled={busy}
            onClick={onClose}
          >
            Cancel
          </Button>
          <Button
            type="submit"
            disabled={busy || !name.trim() || name.trim() === project.name}
          >
            {busy ? "Saving…" : "Save name"}
          </Button>
        </ResourceFormFooter>
      </form>
    </ResourceForm>
  );
}
