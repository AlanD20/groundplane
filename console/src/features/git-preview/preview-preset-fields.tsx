import { Field } from "@/features/git-delivery/binding-fields";
import { Input } from "@/components/ui/input";
import { Select } from "@/components/ui/select";

export type PresetInputs = {
  mode: "new" | "existing";
  id: string;
  image: string;
  port: string;
  healthPath: string;
  cpu: string;
  memory: string;
};

export function PreviewPresetFields({
  id,
  value,
  disabled,
  onChange,
}: {
  id: string;
  value: PresetInputs;
  disabled: boolean;
  onChange: (value: PresetInputs) => void;
}) {
  const numbers = [
    { key: "port", label: "HTTP port", min: 1, max: 65535 },
    { key: "cpu", label: "CPU limit (millicores)", min: 1, max: 2000 },
    { key: "memory", label: "Memory limit (MiB)", min: 16, max: 2048 },
  ] as const;

  return (
    <fieldset
      disabled={disabled}
      className="space-y-3 border-t border-border pt-4"
    >
      <legend className="pr-3 text-sm font-semibold">Runtime preset</legend>
      <div className="max-w-lg">
        <Field id={`${id}-choice`} label="Preset">
          <Select
            id={`${id}-choice`}
            value={value.mode}
            options={[
              { value: "new", label: "Define a preset" },
              { value: "existing", label: "Use a saved preset ID" },
            ]}
            disabled={disabled}
            onValueChange={(mode) =>
              onChange({
                ...value,
                mode: mode === "existing" ? "existing" : "new",
              })
            }
          />
        </Field>
      </div>
      {value.mode === "existing" ? (
        <Field id={id} label="Preset ID">
          <Input
            id={id}
            value={value.id}
            pattern="sha256:[a-f0-9]{64}"
            className="font-mono"
            required
            onChange={(event) => onChange({ ...value, id: event.target.value })}
          />
        </Field>
      ) : (
        <div className="grid gap-4 sm:grid-cols-2 lg:grid-cols-3">
          <div className="sm:col-span-2">
            <Field
              id={`${id}-image`}
              label="Image"
              description="Use an OCI image pinned by its SHA-256 digest."
            >
              <Input
                id={`${id}-image`}
                aria-describedby={`${id}-image-help`}
                value={value.image}
                maxLength={512}
                required
                onChange={(event) =>
                  onChange({ ...value, image: event.target.value })
                }
              />
            </Field>
          </div>
          <Field id={`${id}-health`} label="Health check path">
            <Input
              id={`${id}-health`}
              value={value.healthPath}
              maxLength={128}
              required
              onChange={(event) =>
                onChange({ ...value, healthPath: event.target.value })
              }
            />
          </Field>
          {numbers.map(({ key, label, min, max }) => (
            <Field key={key} id={`${id}-${key}`} label={label}>
              <Input
                id={`${id}-${key}`}
                type="number"
                step={1}
                min={min}
                max={max}
                value={value[key]}
                required
                onChange={(event) =>
                  onChange({ ...value, [key]: event.target.value })
                }
              />
            </Field>
          ))}
        </div>
      )}
    </fieldset>
  );
}
