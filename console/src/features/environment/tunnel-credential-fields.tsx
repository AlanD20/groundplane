import { FormSection } from "@/components/ui/form-section";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { Select } from "@/components/ui/select";
import type { Environment, ReusableSecret } from "@/lib/types";

export type TunnelCredentialMode = "environment" | "existing" | "new";

type TunnelCredentialFieldsProps = {
  tunnelCredentialMode: TunnelCredentialMode;
  setTunnelCredentialMode: (value: TunnelCredentialMode) => void;
  tunnelEntry: string;
  setTunnelEntry: (value: string) => void;
  tunnelSecret: string;
  setTunnelSecret: (value: string) => void;
  tunnelSecretName: string;
  setTunnelSecretName: (value: string) => void;
  tunnelToken: string;
  setTunnelToken: (value: string) => void;
  tunnelEntries: Environment["entries"];
  tunnelSecrets: ReusableSecret[];
};

export function TunnelCredentialFields({
  tunnelCredentialMode,
  setTunnelCredentialMode,
  tunnelEntry,
  setTunnelEntry,
  tunnelSecret,
  setTunnelSecret,
  tunnelSecretName,
  setTunnelSecretName,
  tunnelToken,
  setTunnelToken,
  tunnelEntries,
  tunnelSecrets,
}: TunnelCredentialFieldsProps) {
  return (
    <FormSection title="Tunnel credentials">
      <div className="flex flex-col gap-3 sm:col-span-2">
        <div className="flex flex-col gap-1">
          <Label htmlFor="component-credential-source">Credential source</Label>
          <Select
            id="component-credential-source"
            value={tunnelCredentialMode}
            onValueChange={(value) =>
              setTunnelCredentialMode(value as TunnelCredentialMode)
            }
            options={[
              { value: "environment", label: "Environment variable" },
              {
                value: "existing",
                label: "Existing configuration value",
              },
              { value: "new", label: "New Project token" },
            ]}
          />
        </div>
        {tunnelCredentialMode === "environment" ? (
          <div className="flex flex-col gap-1">
            <Label htmlFor="tunnel-environment-token">Environment token</Label>
            <Select
              searchable
              id="tunnel-environment-token"
              value={tunnelEntry}
              onValueChange={setTunnelEntry}
              options={tunnelEntries.flatMap((entry) =>
                entry.key
                  ? [
                      {
                        value: entry.key,
                        label:
                          entry.key +
                          (entry.emptySecretValue ? " · Empty" : ""),
                      },
                    ]
                  : [],
              )}
            />
            <p className="text-xs text-muted-foreground">
              Use a protected variable from this Environment, available only to
              Cloudflare Tunnel. Set its value in Environment Configuration
              before enabling.
            </p>
          </div>
        ) : tunnelCredentialMode === "existing" ? (
          <div className="flex flex-col gap-1">
            <Label htmlFor="component-reusable-secret">Token value</Label>
            <Select
              searchable
              id="component-reusable-secret"
              value={tunnelSecret}
              onValueChange={setTunnelSecret}
              options={tunnelSecrets.map((secret) => ({
                value: secret.id,
                label: `${secret.key} · ${secret.scope === "platform" ? "Platform" : "Project"}`,
              }))}
            />
            {tunnelSecrets.length === 0 && (
              <p className="text-xs text-warning">
                Add a Project or Platform variable or Secret first, or choose
                New Project token.
              </p>
            )}
          </div>
        ) : (
          <>
            <div className="flex flex-col gap-1">
              <Label htmlFor="tunnel-secret-name">Secret name</Label>
              <Input
                id="tunnel-secret-name"
                value={tunnelSecretName}
                onChange={(event) => setTunnelSecretName(event.target.value)}
              />
            </div>
            <div className="flex flex-col gap-1">
              <Label htmlFor="tunnel-token">Tunnel token</Label>
              <Input
                id="tunnel-token"
                type="password"
                value={tunnelToken}
                onChange={(event) => setTunnelToken(event.target.value)}
              />
              <p className="text-xs text-muted-foreground">
                The token is write-only and becomes a Project Secret.
              </p>
            </div>
          </>
        )}
      </div>
    </FormSection>
  );
}
