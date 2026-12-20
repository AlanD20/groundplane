import { Segment, SegmentedControl } from "@/components/ui/segmented-control";

export type ConfigurationType = "variable" | "secret" | "file";

export function ConfigurationTypeOptions({
  value,
  onChange,
  disabled = false,
  files = true,
}: {
  value: ConfigurationType;
  onChange: (value: ConfigurationType) => void;
  disabled?: boolean;
  files?: boolean;
}) {
  return (
    <fieldset disabled={disabled} className="space-y-2">
      <legend className="mb-2 text-sm font-medium">Type</legend>
      <SegmentedControl label="Configuration type">
        {(
          [
            "variable",
            "secret",
            ...(files ? ["file"] : []),
          ] as ConfigurationType[]
        ).map((candidate) => (
          <Segment
            key={candidate}
            selected={candidate === value}
            onClick={() => onChange(candidate)}
          >
            {candidate === "variable"
              ? "Variable"
              : candidate === "secret"
                ? "Secret"
                : "File"}
          </Segment>
        ))}
      </SegmentedControl>
    </fieldset>
  );
}
