import { useId, useState, type FormEvent } from "react";
import { Button } from "@/components/ui/button";
import { Checkbox } from "@/components/ui/checkbox";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import type { GitHubAppRegistrationInput } from "./github-app-registration-gateway";

type Account = GitHubAppRegistrationInput["account"];

type Props = {
  busy: boolean;
  onAddressChange: () => void;
  onClose: () => void;
  onSubmit: (
    event: FormEvent<HTMLFormElement>,
    account: Account,
    previews: boolean,
  ) => void;
};

export function GitHubAppRegistrationForm({
  busy,
  onAddressChange,
  onClose,
  onSubmit,
}: Props) {
  const field = useId();
  const [account, setAccount] = useState<Account>("personal");
  const [previews, setPreviews] = useState(false);

  return (
    <form
      className="space-y-4"
      onSubmit={(event) => onSubmit(event, account, previews)}
    >
      <fieldset className="space-y-4" disabled={busy}>
        <div className="space-y-2">
          <Label htmlFor={`${field}-name`}>GitHub App name</Label>
          <Input id={`${field}-name`} name="name" maxLength={34} required />
        </div>
        <div className="space-y-2">
          <Label htmlFor={`${field}-console-origin`}>Console address</Label>
          <Input
            id={`${field}-console-origin`}
            name="consoleOrigin"
            type="url"
            defaultValue={window.location.origin}
            autoCapitalize="none"
            spellCheck={false}
            maxLength={256}
            aria-describedby={`${field}-console-origin-help`}
            onChange={onAddressChange}
            required
          />
          <p
            id={`${field}-console-origin-help`}
            className="text-xs text-muted-foreground"
          >
            GitHub returns to this private address after approval. Include the
            port if needed.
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
            <Label htmlFor={`${field}-organization`}>Organization login</Label>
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
          disabled={busy}
          onClick={onClose}
        >
          Close
        </Button>
        <Button type="submit" disabled={busy}>
          {busy ? "Opening GitHub…" : "Continue to GitHub"}
        </Button>
      </div>
    </form>
  );
}
