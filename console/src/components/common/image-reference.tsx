import { imageReferenceLabel } from "@/lib/image-reference";
import { CompactReference } from "./compact-reference";

export function ImageReference({
  value,
  tagOnly = false,
  details = false,
  unavailable = "No image configured",
}: {
  value: string;
  tagOnly?: boolean;
  details?: boolean;
  unavailable?: string;
}) {
  const label = imageReferenceLabel(value, tagOnly);
  if (value && details)
    return (
      <CompactReference
        value={value}
        label="image reference"
        short={label}
        hideLabel
      />
    );
  return (
    <span title={value} className="block min-w-0 truncate text-xs">
      {label || unavailable}
    </span>
  );
}
