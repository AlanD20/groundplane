import { useId } from "react";
import { FormSection } from "@/components/ui/form-section";
import { Label } from "@/components/ui/label";
import { Select } from "@/components/ui/select";
import { Textarea } from "@/components/ui/textarea";

export type TunnelHostnamesDraft = {
  mode: "keep" | "list" | "none";
  text: string;
};

export function formatPublicHostnames(names?: string[]): string {
  if (names === undefined) return "Undeclared";
  if (names.length === 0) return "No hostnames";
  const visible = names.slice(0, 3).join(", ");
  return names.length <= 3 ? visible : `${visible} and ${names.length - 3} more`;
}

function exactPublicHostname(name: string): boolean {
  const labels = name.split(".");
  const isIPv4 =
    labels.length === 4 &&
    labels.every((label) => /^(0|[1-9][0-9]{0,2})$/.test(label) && Number(label) <= 255);
  return (
    name.length <= 253 &&
    labels.length > 1 &&
    !isIPv4 &&
    labels.every((label) => /^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$/.test(label))
  );
}

export function tunnelHostnameDeclaration(draft: TunnelHostnamesDraft): {
  hostnames?: string[];
  error?: string;
} {
  if (draft.mode === "keep") return {};
  if (draft.mode === "none") return { hostnames: [] };
  const hostnames = draft.text.split(/\r?\n/).map((name) => name.trim()).filter(Boolean);
  if (hostnames.length === 0) {
    return { error: "Enter a hostname or choose Declare no hostnames." };
  }
  if (hostnames.length > 512) {
    return { error: "Enter up to 512 hostnames." };
  }
  if (!hostnames.every(exactPublicHostname) || new Set(hostnames).size !== hostnames.length) {
    return { error: "Use unique lowercase DNS hostnames, one per line." };
  }
  return { hostnames };
}

export function TunnelHostnameFields({
  draft,
  error,
  onChange,
}: {
  draft: TunnelHostnamesDraft;
  error?: string;
  onChange: (draft: TunnelHostnamesDraft) => void;
}) {
  const id = useId();
  return (
    <FormSection
      title="Public hostnames"
      description="Record the hostnames this Tunnel serves. Manage DNS and routing in Cloudflare."
    >
      <div className="flex flex-col gap-3 sm:col-span-2">
        <div className="flex flex-col gap-1">
          <Label htmlFor={`${id}-mode`}>Hostname declaration</Label>
          <Select
            id={`${id}-mode`}
            value={draft.mode}
            options={[
              { value: "keep", label: "Keep current declaration" },
              { value: "list", label: "Declare hostnames" },
              { value: "none", label: "Declare no hostnames" },
            ]}
            onValueChange={(mode) => {
              if (mode === "keep" || mode === "list" || mode === "none") {
                onChange({ ...draft, mode });
              }
            }}
          />
        </div>
        {draft.mode === "list" && (
          <div className="flex flex-col gap-1">
            <Label htmlFor={`${id}-names`}>Hostnames</Label>
            <Textarea
              id={`${id}-names`}
              rows={4}
              autoCapitalize="none"
              spellCheck={false}
              placeholder="app.example.com"
              value={draft.text}
              aria-invalid={Boolean(error)}
              aria-describedby={`${id}-help`}
              onChange={(event) => onChange({ ...draft, text: event.target.value })}
            />
            <p id={`${id}-help`} className={error ? "text-xs text-destructive" : "text-xs text-muted-foreground"}>
              {error ?? "Enter one hostname per line."}
            </p>
          </div>
        )}
      </div>
    </FormSection>
  );
}
