import { useState, type KeyboardEvent } from "react";
import { ArrowDown, ArrowUpRight } from "lucide-react";
import { Topology } from "./topology";
import { BrandMark } from "@/components/common/brand-mark";
import { desktopHelperCommand } from "@/components/common/cli-install-steps";
import { CopyButton } from "@/components/common/copy-button";
import { ThemeToggle } from "@/components/common/theme-toggle";
import { installCLI, installHost } from "./commands";
import { ConsoleDemo } from "./console-demo";

const repository = "https://github.com/AlanD20/groundplane";
const uninstallCommand =
  "curl -fsSL https://gp.aland20.com/uninstall.sh | sudo bash -s -- --yes";
const hostRequirements = "Ubuntu 24.04 / 26.04 · Debian 13 · amd64 / arm64";

const surfaces = [
  {
    id: "console",
    label: "Console",
    description:
      "Search deployments, filter by service or status, then open a run to see what changed.",
  },
  {
    id: "cli",
    label: "CLI",
    description:
      "Look up the same production services by Tenant, Project and Environment slug from your terminal.",
  },
  {
    id: "api",
    label: "API",
    description:
      "List services through the Controller’s HTTP API. The environment filter takes a stable ID.",
  },
] as const;
const cliExample = [
  "groundplane service list --tenant acme \\",
  "  --project storefront --env production",
].join("\n");
const apiExample = [
  "curl -sS --get http://127.0.0.1:8080/api/v1/services \\",
  "  --data-urlencode 'environment=env_01J00000000000000000000000' \\",
  "  --data-urlencode 'limit=20'",
].join("\n");

export function LandingPage() {
  return (
    <div className="gp-landing" id="top">
      <a className="landing-skip" href="#main">
        Skip to content
      </a>
      <header className="landing-header">
        <div className="landing-wrap landing-topbar">
          <a className="landing-brand" href="/">
            <BrandMark />
            Groundplane
          </a>
          <nav className="landing-nav" aria-label="Main navigation">
            <a className="landing-demo-link" href="#examples">
              Console demo
            </a>
            <a href="/docs/">Docs</a>
            <a className="landing-external" href={repository}>
              GitHub <ArrowUpRight aria-hidden="true" />
            </a>
            <a className="landing-button" href="#install">
              Install
            </a>
            <ThemeToggle iconOnly />
          </nav>
        </div>
      </header>
      <main id="main" tabIndex={-1}>
        <div className="landing-hero-area">
          <div className="landing-wrap landing-hero">
            <section aria-labelledby="landing-title">
              <p className="landing-eyebrow">Self-hosted control plane</p>
              <h1 className="landing-title" id="landing-title">
                One host.
                <br />
                <span>Many projects.</span>
              </h1>
              <p className="landing-intro">
                Run your applications on a Linux machine you control. Manage
                deployments, routes and persistent data from the Console, CLI or
                API.
              </p>
              <div className="landing-hero-actions">
                <a className="landing-button landing-primary" href="#install">
                  Install Groundplane{" "}
                  <ArrowDown className="landing-icon" aria-hidden="true" />
                </a>
                <a className="landing-text-link" href="#examples">
                  Explore the Console
                </a>
              </div>
              <div className="landing-hero-code">
                <Command
                  value={installHost}
                  label="Copy installation command"
                />
                <p className="landing-support">{hostRequirements}</p>
              </div>
            </section>
            <Topology />
          </div>
        </div>
        <OperatorExamples />
        <Install />
        <section
          className="landing-wrap landing-section landing-reference"
          aria-labelledby="landing-reference-title"
        >
          <div>
            <h2 id="landing-reference-title">Documentation</h2>
            <p className="landing-section-copy">
              Operator guides, API schema and plain-text references.
            </p>
          </div>
          <div className="landing-resources">
            <a className="landing-button" href="/docs/">
              Operator guides
            </a>
            <a className="landing-button" href="/openapi.json">
              OpenAPI
            </a>
            <a className="landing-button" href="/docs/ai/">
              AI &amp; agents
            </a>
          </div>
        </section>
      </main>
      <footer className="landing-footer">
        <div className="landing-wrap">
          <a className="landing-brand" href="#top">
            <BrandMark />
            Groundplane
          </a>
          <div className="landing-footer-links">
            <a className="landing-text-link" href="/docs/changelog/">
              Changelog
            </a>
            <a className="landing-text-link" href="#uninstall">
              Uninstall / reset
            </a>
            <a className="landing-text-link landing-external" href={repository}>
              Source on GitHub <ArrowUpRight aria-hidden="true" />
            </a>
          </div>
        </div>
      </footer>
    </div>
  );
}

function Command({ value, label }: { value: string; label: string }) {
  return (
    <div className="landing-command">
      <span aria-hidden="true">$</span>
      <code>{value}</code>
      <CopyButton
        value={value}
        label={label}
        iconOnly
        className="landing-copy-icon"
      />
    </div>
  );
}

function OperatorExamples() {
  const [surfaceIndex, setSurfaceIndex] = useState(0);

  function navigateTabs(
    event: KeyboardEvent<HTMLButtonElement>,
    index: number,
  ) {
    const destinations = {
      ArrowLeft: (index + surfaces.length - 1) % surfaces.length,
      ArrowRight: (index + 1) % surfaces.length,
      Home: 0,
      End: surfaces.length - 1,
    };
    const next = destinations[event.key as keyof typeof destinations];
    if (typeof next !== "number") return;
    event.preventDefault();
    setSurfaceIndex(next);
    document.getElementById(`landing-tab-${surfaces[next].id}`)?.focus();
  }

  return (
    <section
      className="landing-wrap landing-section landing-examples"
      id="examples"
      aria-labelledby="landing-example-title"
    >
      <div>
        <h2 id="landing-example-title">
          The same environment,
          <br />
          three ways to operate.
        </h2>
        <p className="landing-section-copy">
          {surfaces[surfaceIndex].description}
        </p>
        <div
          className="landing-segmented landing-surface-tabs"
          role="tablist"
          aria-label="Operator surface"
        >
          {surfaces.map((surface, index) => (
            <button
              key={surface.id}
              id={`landing-tab-${surface.id}`}
              type="button"
              role="tab"
              aria-selected={surfaceIndex === index}
              aria-controls={`landing-example-${surface.id}`}
              tabIndex={surfaceIndex === index ? 0 : -1}
              onClick={() => setSurfaceIndex(index)}
              onKeyDown={(event) => navigateTabs(event, index)}
            >
              {surface.label}
            </button>
          ))}
        </div>
      </div>
      <div className="landing-example-panels">
        <div
          id="landing-example-console"
          role="tabpanel"
          aria-labelledby="landing-tab-console"
          hidden={surfaceIndex !== 0}
        >
          <ConsoleDemo />
        </div>
        <CodeExample
          id="cli"
          title="Terminal"
          command={cliExample}
          hidden={surfaceIndex !== 1}
        />
        <CodeExample
          id="api"
          title="HTTP API"
          command={apiExample}
          hidden={surfaceIndex !== 2}
        />
      </div>
    </section>
  );
}

function CodeExample({
  id,
  title,
  command,
  hidden,
}: {
  id: "cli" | "api";
  title: string;
  command: string;
  hidden: boolean;
}) {
  return (
    <div
      className="landing-example"
      id={`landing-example-${id}`}
      role="tabpanel"
      aria-labelledby={`landing-tab-${id}`}
      hidden={hidden}
    >
      <div className="landing-example-head">
        <span>{title}</span>
        <span>List services</span>
      </div>
      <pre>
        <span aria-hidden="true">$ </span>
        <code>{command}</code>
      </pre>
      <div className="landing-code-actions">
        <CopyButton value={command} label="Copy example" />
      </div>
    </div>
  );
}

function Install() {
  return (
    <section
      className="landing-wrap landing-section landing-install"
      id="install"
      aria-labelledby="landing-install-title"
    >
      <div>
        <h2 id="landing-install-title">Start on your host.</h2>
        <p className="landing-section-copy">
          Install the Controller and local Agent on a supported Linux host. The
          Console and API bind to loopback by default. Keep operator access on
          loopback or a trusted private interface.
        </p>
        <a
          className="landing-button landing-install-guide"
          href="/docs/install/"
        >
          Installation guide
        </a>
      </div>
      <div>
        <article className="landing-installation">
          <h3>Install Groundplane</h3>
          <Command value={installHost} label="Copy host installation command" />
          <p className="landing-support">{hostRequirements}</p>
          <div className="landing-install-links">
            <a href="/install.sh">Inspect installer</a>
            <a href="/install.sh.sha256">Installer checksum</a>
            <a className="landing-external" href={`${repository}/releases`}>
              Releases <ArrowUpRight aria-hidden="true" />
            </a>
          </div>
        </article>
        <article className="landing-installation" id="install-cli">
          <h3>Install the standalone CLI</h3>
          <Command value={installCLI} label="Copy CLI installation command" />
          <p className="landing-support">
            Installs into the current folder on Linux. Requires curl, jq and
            flock. Run <code>./groundplane version</code> to check that the CLI
            starts.
          </p>
          <div className="landing-install-links">
            <a href="/install-cli.sh">Inspect CLI installer</a>
            <a
              className="landing-external"
              href={`${repository}/releases?q=cli%2Fv`}
            >
              CLI releases and checksums <ArrowUpRight aria-hidden="true" />
            </a>
          </div>
          <details className="landing-install-detail">
            <summary>Connect ChatGPT in AI Chat</summary>
            <p>
              On the computer with your browser, replace the example address
              with your private HTTPS Console address and start the Desktop
              Helper.
            </p>
            <Command
              value={desktopHelperCommand("https://console.example.com")}
              label="Copy Desktop Helper command"
            />
            <p>
              Wait for “Ready for ChatGPT sign-in”, leave the terminal open,
              then select <strong>Continue with ChatGPT</strong> in AI Chat.
            </p>
          </details>
        </article>
        <details
          className="landing-installation landing-install-detail"
          id="uninstall"
        >
          <summary>Uninstall or start fresh</summary>
          <p>
            Permanently delete Groundplane-managed workloads, local data,
            secrets and configuration. Docker, Compose and unrelated resources
            stay installed. To reinstall afterward, run the installation command
            above yourself.
          </p>
          <Command value={uninstallCommand} label="Copy uninstall command" />
          <p>
            Replace <code>--yes</code> with <code>--dry-run</code> to preview
            the uninstall.
          </p>
          <div className="landing-install-links">
            <a href="/uninstall.sh">Inspect uninstaller</a>
          </div>
        </details>
      </div>
    </section>
  );
}
