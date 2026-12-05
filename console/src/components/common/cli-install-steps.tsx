import { CopyButton } from "@/components/common/copy-button";

const release = "https://github.com/AlanD20/groundplane/releases";
const version = "0.0.2";
const tag = `cli/v${version}`;
const installer = "https://gp.aland20.com/install-cli.sh";
const installCommand = `curl -fsSL ${installer} | sh`;

export function desktopHelperCommand(origin: string) {
  return `./groundplane --host '${origin}' operator-chat desktop`;
}

export function CLIInstallSteps() {
  return (
    <div className="space-y-2 text-muted-foreground">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <p>
          Run this in a Linux terminal to verify and extract the CLI into the
          current folder.
        </p>
        <CopyButton value={installCommand} label="Copy CLI install command">
          Copy command
        </CopyButton>
      </div>
      <pre className="whitespace-pre-wrap break-all rounded-lg border border-input bg-background p-3 font-mono text-xs leading-6">
        <code>{installCommand}</code>
      </pre>
      <div className="flex flex-wrap gap-x-4 gap-y-1">
        <a
          href={installer}
          className="text-primary underline underline-offset-4"
        >
          Inspect installer
        </a>
        {[
          ["amd64", "Linux x86-64"],
          ["arm64", "Linux ARM64"],
        ].map(([arch, label]) => (
          <a
            key={arch}
            href={`${release}/download/${tag}/groundplane-cli-${version}-linux-${arch}.tar.gz`}
            className="text-primary underline underline-offset-4"
          >
            {label}
          </a>
        ))}
        <a
          href={`${release}/tag/${tag}`}
          target="_blank"
          rel="noreferrer"
          className="text-primary underline underline-offset-4"
        >
          SHA-256 checksums
        </a>
      </div>
    </div>
  );
}
