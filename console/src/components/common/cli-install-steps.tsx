const release = "https://github.com/AlanD20/groundplane/releases";
const version = "0.0.2";
const tag = `cli/v${version}`;

export function desktopHelperCommand(origin: string) {
  return `./groundplane --host '${origin}' operator-chat desktop`;
}

export function CLIInstallSteps() {
  return (
    <ol className="list-decimal space-y-3 pl-5 text-muted-foreground">
      <li>
        Download Groundplane CLI v{version} for your computer.
        <div className="mt-1 flex flex-wrap gap-x-4 gap-y-1">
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
      </li>
      <li>
        Extract the archive and open a terminal in the folder containing the{" "}
        <code>groundplane</code> executable. Run commands with{" "}
        <code>./groundplane</code> from that folder.
      </li>
    </ol>
  );
}
