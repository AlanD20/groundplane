import { CompactReference } from "./compact-reference";

export function ConfigurationReview({
  name,
  file,
  sensitive,
  encryption,
  value,
  path,
  source,
  alias,
  availableTo,
  ownership,
}: {
  name: string;
  file: boolean;
  sensitive: boolean;
  encryption: "age" | "none";
  value: string;
  path?: string;
  source?: string;
  alias?: boolean;
  availableTo?: string;
  ownership?: string;
}) {
  const type = alias
    ? sensitive
      ? "Secret alias"
      : "Alias"
    : file
      ? sensitive
        ? "Secret file"
        : "File"
      : sensitive
        ? "Secret"
        : "Variable";
  return (
    <dl className="grid min-w-0 gap-x-4 gap-y-2 text-sm sm:grid-cols-[8rem_minmax(0,1fr)] [&>dt]:text-muted-foreground [&>dd]:[overflow-wrap:anywhere]">
      <dt>{file ? (ownership ? "Destination path" : "Name") : "Key"}</dt>
      <dd className="font-mono font-medium">{name}</dd>
      <dt>Type</dt>
      <dd>{type}</dd>
      {path && (
        <>
          <dt>File path</dt>
          <dd>
            <CompactReference label="File path" value={path} hideLabel />
          </dd>
        </>
      )}
      <dt>
        {source !== undefined ? "Value source" : file ? "Contents" : "Value"}
      </dt>
      <dd>
        {source !== undefined ? (
          <code>{source}</code>
        ) : !value ? (
          <span className="text-muted-foreground">Empty</span>
        ) : sensitive || encryption === "age" ? (
          <span aria-label="Hidden value">••••••••</span>
        ) : file ? (
          <span>
            {new TextEncoder().encode(value).length.toLocaleString()} bytes
          </span>
        ) : (
          <code className="block max-h-24 overflow-auto whitespace-pre-wrap [overflow-wrap:anywhere]">
            {value}
          </code>
        )}
      </dd>
      {availableTo && (
        <>
          <dt>Available to</dt>
          <dd>{availableTo}</dd>
        </>
      )}
      <dt>Storage</dt>
      <dd>
        {encryption === "age" ? "Encrypted" : "Unencrypted"}
        {alias && " · inherited from source"}
      </dd>
      {ownership && (
        <>
          <dt>UID / GID</dt>
          <dd>{ownership}</dd>
        </>
      )}
    </dl>
  );
}
