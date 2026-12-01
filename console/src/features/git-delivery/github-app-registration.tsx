import {
  useCallback,
  useEffect,
  useId,
  useRef,
  useState,
  type FormEvent,
} from "react";
import { InlineEditorRegion } from "@/components/common/inline-editor-region";
import { Button, buttonVariants } from "@/components/ui/button";
import { Checkbox } from "@/components/ui/checkbox";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { ControllerRequestError } from "@/lib/controller-request-errors";
import { formatTimestamp } from "@/lib/format-timestamp";
import type { Scope } from "./api-runtime";
import {
  canConnectGitHubInstallation,
  githubInstallationURL,
  githubRegistrationConsoleOrigin,
  githubRegistrationLaunchURL,
  githubRegistrationOriginRecovery,
  type GitHubAppInstallation,
  type GitHubAppRegistrationEntry,
  type GitHubAppRegistrationInput,
  type GitHubAppRegistrationStatus,
} from "./github-app-registration-gateway";

type Props = GitHubAppRegistrationEntry & {
  scope: Scope;
  scopeName: string;
  onBusyChange: (busy: boolean) => void;
  onClose: () => void;
  onConnected: () => void;
};

type Operation = "begin" | "status" | "installations" | "connect" | "cancel";

const failure = {
  begin: "Could not start GitHub App setup. Check the details and try again.",
  status: "Could not check setup status. Check again to continue.",
  installations: "Could not check GitHub installations. Try again.",
  connect:
    "Could not confirm the connection. Check setup status before trying again.",
  cancel: "Could not cancel setup. Check its status and try again.",
} satisfies Record<Operation, string>;

export function GitHubAppRegistration({
  gateway,
  continuationId,
  scope,
  scopeName,
  onBusyChange,
  onClose,
  onConnected,
}: Props) {
  const field = useId();
  const request = useRef<AbortController | null>(null);
  const [registrationId, setRegistrationId] = useState(continuationId);
  const [status, setStatus] = useState<GitHubAppRegistrationStatus>();
  const [busy, setBusy] = useState<Operation>();
  const [error, setError] = useState("");
  const [consoleURL, setConsoleURL] = useState<URL>();
  const [account, setAccount] =
    useState<GitHubAppRegistrationInput["account"]>("personal");
  const [previews, setPreviews] = useState(false);
  const [installations, setInstallations] =
    useState<readonly GitHubAppInstallation[]>();
  const [selectedId, setSelectedId] = useState<number>();
  const [needsStatus, setNeedsStatus] = useState(false);
  const { id, kind } = scope;

  const run = useCallback(
    async <T,>(
      operation: Operation,
      perform: (signal: AbortSignal) => Promise<T>,
      receive: (value: T) => void,
      requestedOrigin?: string,
    ) => {
      if (request.current) return;
      const controller = new AbortController();
      request.current = controller;
      setBusy(operation);
      onBusyChange(true);
      setError("");
      setConsoleURL(undefined);
      try {
        const value = await perform(controller.signal);
        if (!controller.signal.aborted) receive(value);
      } catch (cause) {
        if (!controller.signal.aborted) {
          if (
            requestedOrigin &&
            cause instanceof ControllerRequestError &&
            cause.status === 403 &&
            cause.detail ===
              "GitHub App setup requires the private Console origin"
          ) {
            const { approved, destination } = githubRegistrationOriginRecovery(
              requestedOrigin,
              new URL(window.location.href),
              cause.consoleOrigins,
            );
            setConsoleURL(destination);
            setError(
              approved
                ? destination
                  ? `Continue setup from ${requestedOrigin}.`
                  : "The Controller could not verify this browser’s Console address."
                : `The Controller has not approved ${requestedOrigin} for GitHub App setup.`,
            );
          } else {
            setError(failure[operation]);
          }
          if (operation === "connect" || operation === "cancel")
            setNeedsStatus(true);
        }
      } finally {
        if (request.current === controller) {
          request.current = null;
          setBusy(undefined);
          onBusyChange(false);
        }
      }
    },
    [onBusyChange],
  );

  const readStatus = useCallback(
    (registration: string) =>
      run(
        "status",
        (signal) => gateway.status({ kind, id }, registration, signal),
        (value) => {
          setStatus(value);
          setNeedsStatus(false);
        },
      ),
    [gateway, id, kind, run],
  );

  useEffect(() => {
    if (continuationId) void readStatus(continuationId);
    return () => {
      request.current?.abort();
      request.current = null;
      onBusyChange(false);
    };
  }, [continuationId, onBusyChange, readStatus]);

  function start(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    const fields = new FormData(event.currentTarget);
    const name = String(fields.get("name") ?? "").trim();
    const consoleOrigin = githubRegistrationConsoleOrigin(
      String(fields.get("consoleOrigin") ?? ""),
    );
    setConsoleURL(undefined);
    if (!name) {
      setError("Enter a GitHub App name.");
      return;
    }
    if (!consoleOrigin) {
      setError(
        "Enter a private HTTP or HTTPS Console address with no path or query.",
      );
      return;
    }
    const input: GitHubAppRegistrationInput =
      account === "personal"
        ? { name, account, previews, consoleOrigin }
        : {
            name,
            account,
            previews,
            consoleOrigin,
            organization: String(fields.get("organization") ?? "").trim(),
          };
    void run(
      "begin",
      (signal) => gateway.begin(scope, input, signal),
      (launch) => {
        setRegistrationId(launch.id);
        setStatus({ phase: "awaiting_github", expiresAt: launch.expiresAt });
        const browserURL = githubRegistrationLaunchURL(
          launch.browserURL,
          window.location.origin,
          scope,
          launch.id,
        );
        if (!browserURL || consoleOrigin !== window.location.origin) {
          setError(
            "The Controller returned an invalid browser link for GitHub setup.",
          );
          return;
        }
        window.location.assign(browserURL.href);
      },
      consoleOrigin,
    );
  }

  function checkInstallations() {
    if (!registrationId) return;
    void run(
      "installations",
      (signal) => gateway.checkInstallations(scope, registrationId, signal),
      ({ installations: current }) => {
        setInstallations(current);
        setSelectedId((previous) =>
          current.some(
            (item) =>
              item.id === previous && canConnectGitHubInstallation(item),
          )
            ? previous
            : undefined,
        );
      },
    );
  }

  const selected = installations?.find(
    (item) => item.id === selectedId && canConnectGitHubInstallation(item),
  );
  const installURL =
    status?.phase === "awaiting_installation"
      ? githubInstallationURL(status.installURL, status.appSlug)
      : undefined;
  const active =
    status?.phase !== "connected" &&
    status?.phase !== "expired" &&
    status?.phase !== "cancelled";

  return (
    <InlineEditorRegion editing>
      <section
        className="space-y-4 rounded-lg border border-border bg-surface p-4"
        aria-labelledby={field}
        aria-busy={Boolean(busy)}
      >
        <div>
          <h3 id={field} className="text-sm font-medium">
            Create a GitHub App
          </h3>
          <p className="mt-1 text-sm text-muted-foreground">
            The connection will be available to services in {scopeName}.
          </p>
        </div>
        {error && (
          <p role="alert" className="text-sm text-destructive">
            {error}
            {consoleURL && (
              <>
                {" "}
                <a
                  className="underline underline-offset-2"
                  href={consoleURL.href}
                >
                  Open {consoleURL.origin}
                </a>
              </>
            )}
          </p>
        )}
        {!registrationId ? (
          <form className="space-y-4" onSubmit={start}>
            <fieldset className="space-y-4" disabled={Boolean(busy)}>
              <div className="space-y-2">
                <Label htmlFor={`${field}-name`}>GitHub App name</Label>
                <Input
                  id={`${field}-name`}
                  name="name"
                  maxLength={34}
                  required
                />
              </div>
              <div className="space-y-2">
                <Label htmlFor={`${field}-console-origin`}>
                  Console address
                </Label>
                <Input
                  id={`${field}-console-origin`}
                  name="consoleOrigin"
                  type="url"
                  defaultValue={window.location.origin}
                  autoCapitalize="none"
                  spellCheck={false}
                  maxLength={256}
                  aria-describedby={`${field}-console-origin-help`}
                  onChange={() => {
                    setError("");
                    setConsoleURL(undefined);
                  }}
                  required
                />
                <p
                  id={`${field}-console-origin-help`}
                  className="text-xs text-muted-foreground"
                >
                  GitHub returns to this private address after approval. Include
                  the port if needed.
                </p>
              </div>
              <fieldset className="space-y-2">
                <legend className="text-sm font-medium">GitHub owner</legend>
                <div className="flex flex-wrap gap-x-5 gap-y-2">
                  <Label>
                    <input
                      type="radio"
                      name="account"
                      checked={account === "personal"}
                      onChange={() => setAccount("personal")}
                    />{" "}
                    Personal account
                  </Label>
                  <Label>
                    <input
                      type="radio"
                      name="account"
                      checked={account === "organization"}
                      onChange={() => setAccount("organization")}
                    />{" "}
                    Organization
                  </Label>
                </div>
              </fieldset>
              {account === "organization" && (
                <div className="space-y-2">
                  <Label htmlFor={`${field}-organization`}>
                    Organization login
                  </Label>
                  <Input
                    id={`${field}-organization`}
                    name="organization"
                    autoCapitalize="none"
                    spellCheck={false}
                    maxLength={39}
                    pattern="[A-Za-z0-9]+(?:-[A-Za-z0-9]+)*"
                    required
                  />
                </div>
              )}
              <Label>
                <Checkbox
                  checked={previews}
                  onChange={(event) => setPreviews(event.currentTarget.checked)}
                />
                Allow pull request previews
              </Label>
            </fieldset>
            <div className="space-y-2 border-t border-border pt-3">
              <h4 className="text-sm font-medium">Repository permissions</h4>
              <p className="text-sm text-muted-foreground">
                The App is private. On GitHub, you’ll choose which repositories
                Groundplane can use.
              </p>
              <ul className="grid gap-x-4 gap-y-1 text-sm text-muted-foreground sm:grid-cols-2">
                <li>Actions · Read and write</li>
                <li>Contents · Read</li>
                <li>Administration · Read</li>
                <li>Metadata · Read</li>
                {previews && <li>Pull requests · Read</li>}
              </ul>
            </div>
            <div className="flex flex-wrap justify-end gap-2">
              <Button
                type="button"
                variant="outline"
                disabled={Boolean(busy)}
                onClick={onClose}
              >
                Close
              </Button>
              <Button type="submit" disabled={Boolean(busy)}>
                {busy === "begin" ? "Opening GitHub…" : "Continue to GitHub"}
              </Button>
            </div>
          </form>
        ) : (
          <>
            <p role="status" className="text-sm font-medium">
              {setupStatus(status, busy)}
            </p>
            {status && active && (
              <p className="text-xs text-muted-foreground">
                Setup expires{" "}
                {formatTimestamp(status.expiresAt, "at an unknown time")}.
              </p>
            )}
            {status?.phase === "exchange_unknown" && (
              <p className="text-sm text-muted-foreground">
                If GitHub created the App, create a new private key in its
                GitHub settings and use Connect GitHub App.
              </p>
            )}
            {status?.phase === "awaiting_installation" && (
              <div className="space-y-3">
                <p className="text-sm text-muted-foreground">
                  Install the App on GitHub. Choose “Only select repositories”
                  and grant access to the repositories you will deploy.
                </p>
                <div className="flex flex-wrap gap-2">
                  {installURL ? (
                    <a
                      href={installURL}
                      target="_blank"
                      rel="noreferrer"
                      className={buttonVariants({
                        variant: "outline",
                        size: "sm",
                      })}
                    >
                      Install on GitHub (opens in a new tab)
                    </a>
                  ) : (
                    <p role="alert" className="text-sm text-destructive">
                      The GitHub installation destination is unavailable.
                    </p>
                  )}
                  <Button
                    type="button"
                    size="sm"
                    variant="outline"
                    disabled={Boolean(busy) || needsStatus}
                    onClick={checkInstallations}
                  >
                    {busy === "installations"
                      ? "Checking installations…"
                      : "Check installations"}
                  </Button>
                </div>
                {installations?.length === 0 && (
                  <p role="status" className="text-sm text-muted-foreground">
                    GitHub lists no installation for this App yet. If an
                    organization owner must approve the installation, check
                    again after approval.
                  </p>
                )}
                {installations && installations.length > 0 && (
                  <fieldset
                    className="space-y-2"
                    disabled={Boolean(busy) || needsStatus}
                  >
                    <legend className="text-sm font-medium">
                      Choose an installation
                    </legend>
                    {installations.map((item) => (
                      <InstallationChoice
                        key={item.id}
                        item={item}
                        selected={item.id === selectedId}
                        onSelect={setSelectedId}
                        field={field}
                      />
                    ))}
                  </fieldset>
                )}
              </div>
            )}
            <div className="flex flex-wrap justify-end gap-2 border-t border-border pt-3">
              {active && (
                <>
                  <Button
                    type="button"
                    variant="outline"
                    disabled={
                      Boolean(busy) ||
                      needsStatus ||
                      status?.phase === "exchanging"
                    }
                    onClick={() =>
                      void run(
                        "cancel",
                        (signal) =>
                          gateway.cancel(scope, registrationId, signal),
                        onClose,
                      )
                    }
                  >
                    {busy === "cancel" ? "Cancelling…" : "Cancel setup"}
                  </Button>
                  <Button
                    type="button"
                    variant="outline"
                    disabled={Boolean(busy)}
                    onClick={() => void readStatus(registrationId)}
                  >
                    {busy === "status"
                      ? "Checking status…"
                      : "Check setup status"}
                  </Button>
                </>
              )}
              {!active && (
                <Button
                  type="button"
                  variant="outline"
                  onClick={
                    status?.phase === "connected" ? onConnected : onClose
                  }
                >
                  Done
                </Button>
              )}
              {status?.phase === "awaiting_installation" && (
                <Button
                  type="button"
                  disabled={!selected || Boolean(busy) || needsStatus}
                  onClick={() => {
                    if (selected)
                      void run(
                        "connect",
                        (signal) =>
                          gateway.connect(
                            scope,
                            registrationId,
                            { installationId: selected.id },
                            signal,
                          ),
                        onConnected,
                      );
                  }}
                >
                  {busy === "connect" ? "Connecting…" : "Connect installation"}
                </Button>
              )}
            </div>
            {active && (
              <p className="text-right text-xs text-muted-foreground">
                Cancel setup discards pending setup in Groundplane.
              </p>
            )}
          </>
        )}
      </section>
    </InlineEditorRegion>
  );
}

function setupStatus(
  status: GitHubAppRegistrationStatus | undefined,
  busy: Operation | undefined,
) {
  if (!status)
    return busy === "status"
      ? "Checking setup status…"
      : "Setup status is unavailable.";
  switch (status.phase) {
    case "awaiting_github":
      return "Waiting for GitHub registration.";
    case "exchanging":
      return "Groundplane is completing GitHub registration.";
    case "awaiting_installation":
      return "GitHub App created. Installation is required.";
    case "exchange_unknown":
      return "Groundplane could not confirm whether GitHub created the App.";
    case "connected":
      return "GitHub App connected.";
    case "expired":
      return "GitHub App setup expired.";
    case "cancelled":
      return "GitHub App setup was cancelled.";
  }
}

const installationDenial = {
  suspended: "This installation is suspended on GitHub.",
  wrong_account: "This installation belongs to a different GitHub account.",
  all_repositories: "Change access to selected repositories on GitHub.",
  permissions_changed:
    "Review the App’s permissions and approve the changes on GitHub.",
  no_repositories: "Grant access to at least one repository on GitHub.",
} satisfies Record<
  Exclude<GitHubAppInstallation["eligibility"], "eligible">,
  string
>;

function InstallationChoice({
  item,
  selected,
  onSelect,
  field,
}: {
  item: GitHubAppInstallation;
  selected: boolean;
  onSelect: (id: number) => void;
  field: string;
}) {
  const denied =
    item.eligibility !== "eligible"
      ? installationDenial[item.eligibility]
      : item.repositorySelection === "all"
        ? installationDenial.all_repositories
        : undefined;
  return (
    <label className="flex items-start gap-3 rounded-lg border border-border p-3 has-[:checked]:border-primary/60 has-[:checked]:bg-muted">
      <input
        type="radio"
        className="mt-1 shrink-0"
        name={`${field}-installation`}
        checked={selected}
        disabled={Boolean(denied)}
        onChange={() => onSelect(item.id)}
      />
      <span className="min-w-0 space-y-1 text-sm">
        <span className="block break-words font-medium">{item.account}</span>
        <span className="block text-xs text-muted-foreground">
          {item.accountType === "organization"
            ? "Organization"
            : "Personal account"}{" "}
          · Installation {item.id}
        </span>
        {item.repositories && (
          <span className="block break-words text-xs text-muted-foreground">
            {item.repositories.fullNames.length > 0
              ? item.repositories.fullNames.join(", ") +
                (item.repositories.hasMore ? ", and more" : "")
              : "No repositories listed"}
          </span>
        )}
        {denied && (
          <span className="block text-xs text-muted-foreground">{denied}</span>
        )}
      </span>
    </label>
  );
}
