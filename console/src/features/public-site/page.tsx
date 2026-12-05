import { BrandMark } from "@/components/common/brand-mark";
import {
  ArrowUpRight,
  Boxes,
  Terminal,
  Server,
  Code2,
  Globe,
  Workflow,
} from "lucide-react";
import { Button } from "@/components/ui/button";
import { Card, CardContent, CardHeader } from "@/components/ui/card";
import { CopyButton } from "@/components/common/copy-button";
import {
  CLIInstallSteps,
  desktopHelperCommand,
} from "@/components/common/cli-install-steps";
import { ThemeToggle } from "@/components/common/theme-toggle";

const repository = "https://github.com/AlanD20/groundplane";
const command = "curl -fsSL https://gp.aland20.com/install.sh | sudo bash";
const uninstallCommand =
  "curl -fsSL https://gp.aland20.com/uninstall.sh | sudo bash -s -- --yes";

export function LandingPage() {
  return (
    <div className="public-site mx-auto max-w-7xl px-5 sm:px-8 lg:px-12">
      <a href="#main" className="site-skip">
        Skip to content
      </a>
      <header className="flex flex-wrap items-center justify-between gap-4 border-b border-border py-5">
        <a
          href="/"
          className="flex items-center gap-2.5 text-lg font-semibold tracking-tight"
        >
          <BrandMark className="size-7" />
          Groundplane
        </a>
        <nav
          aria-label="Main navigation"
          className="flex flex-wrap items-center gap-2"
        >
          <Button
            nativeButton={false}
            render={<a href="#install-cli" />}
            variant="ghost"
          >
            Install CLI
          </Button>
          <Button
            nativeButton={false}
            role="link"
            render={<a href={`${repository}/releases`} />}
            variant="ghost"
          >
            Releases
            <ArrowUpRight />
          </Button>
          <Button
            nativeButton={false}
            role="link"
            render={<a href={repository} />}
            variant="outline"
          >
            GitHub
            <ArrowUpRight />
          </Button>
          <ThemeToggle iconOnly />
        </nav>
      </header>
      <main id="main" tabIndex={-1}>
        <div className="site-hero grid items-center gap-10 py-14 lg:grid-cols-[1.05fr_1fr] lg:gap-12 lg:py-24">
          <section className="min-w-0">
            <p className="mb-5 flex items-center gap-2 text-sm font-medium text-primary">
              <Server className="size-4" />
              Self-hosted. On your terms.
            </p>
            <h1 className="text-[clamp(2.7rem,5vw,4.4rem)] font-semibold leading-[1.06] tracking-[-0.045em]">
              Your projects.
              <br />
              Your machine.
              <br />
              <span className="text-primary">One Groundplane.</span>
            </h1>
            <p className="mt-6 max-w-md text-lg leading-relaxed text-muted-foreground">
              A control plane for the applications you run. Bring your projects
              together on one host.
            </p>
            <Card className="mt-8">
              <CardHeader className="flex-row items-center justify-between gap-2 py-4">
                <h2 className="flex items-center gap-2 text-sm font-semibold">
                  <Terminal className="size-4 text-primary" />
                  Install Groundplane
                </h2>
                <span className="text-xs text-muted-foreground">Linux</span>
              </CardHeader>
              <CardContent className="space-y-4">
                <pre
                  tabIndex={0}
                  aria-label="Installation command"
                  className="whitespace-pre-wrap break-all rounded-lg border border-input bg-background p-3 font-mono text-xs leading-7"
                >
                  <code>{command}</code>
                </pre>
                <div className="flex flex-wrap items-center justify-between gap-3">
                  <Button
                    nativeButton={false}
                    role="link"
                    render={<a href="/install.sh" />}
                    variant="link"
                    size="sm"
                  >
                    Review installer
                    <ArrowUpRight />
                  </Button>
                  <CopyButton
                    value={command}
                    label="Copy command"
                    className="border border-border bg-surface px-3 py-2"
                  />
                </div>
              </CardContent>
            </Card>
            <p className="mt-4 text-xs leading-6 text-muted-foreground">
              Ubuntu 24.04 / 26.04 · Debian 13
              <br />
              amd64 / arm64
            </p>
          </section>
          <Architecture />
        </div>
        <section
          id="install-cli"
          aria-labelledby="install-cli-title"
          className="scroll-mt-6 border-t border-border py-8"
        >
          <Card>
            <CardHeader>
              <h2 id="install-cli-title" className="text-lg font-semibold">
                Install the Groundplane CLI
              </h2>
              <p className="text-sm text-muted-foreground">
                Use the standalone CLI to manage a Controller or start the AI
                Chat Desktop Helper. Use the computer with your browser for
                ChatGPT sign-in.
              </p>
            </CardHeader>
            <CardContent className="space-y-4 text-sm">
              <CLIInstallSteps />
              <p className="text-muted-foreground">
                Run <code>./groundplane version</code> to check that the CLI
                starts.
              </p>
              <div className="space-y-2 border-t border-border pt-4">
                <h3 className="font-semibold">Connect ChatGPT in AI Chat</h3>
                <p className="text-muted-foreground">
                  Replace the example address with the private HTTPS address you
                  use to open your Console, then start the Desktop Helper.
                </p>
                <pre className="whitespace-pre-wrap break-all rounded-lg border border-input bg-background p-3 font-mono text-xs leading-6">
                  <code>
                    {desktopHelperCommand("https://console.example.com")}
                  </code>
                </pre>
                <p className="text-muted-foreground">
                  Wait for “Ready for ChatGPT sign-in”, leave the terminal open,
                  then select <strong>Continue with ChatGPT</strong> in AI Chat.
                </p>
              </div>
            </CardContent>
          </Card>
        </section>
        <section
          aria-label="Why Groundplane"
          className="grid gap-4 border-t border-border py-8 md:grid-cols-3"
        >
          {[
            {
              icon: Boxes,
              title: "One place to operate",
              text: "Console, CLI and API. Choose your interface.",
            },
            {
              icon: Server,
              title: "Your infrastructure",
              text: "Run on a machine you control.",
            },
            {
              icon: Terminal,
              title: "Start with one command",
              text: "The installer selects the latest stable release.",
            },
          ].map(({ icon: Icon, title, text }) => (
            <Card key={title}>
              <CardContent>
                <Icon className="mb-4 size-5 text-primary" />
                <h2 className="text-base font-semibold">{title}</h2>
                <p className="mt-2 text-sm leading-relaxed text-muted-foreground">
                  {text}
                </p>
              </CardContent>
            </Card>
          ))}
        </section>
        <section
          id="uninstall"
          aria-labelledby="uninstall-title"
          className="pb-10 pt-4"
        >
          <Card>
            <CardHeader>
              <h2 id="uninstall-title" className="text-lg font-semibold">
                Uninstall or start fresh
              </h2>
              <p className="text-sm leading-relaxed text-muted-foreground">
                Permanently delete GP-managed workloads, local data, secrets and
                configuration. Docker, Compose and unrelated resources stay
                installed. To reinstall afterward, run the installation command
                above yourself.
              </p>
            </CardHeader>
            <CardContent className="space-y-4">
              <pre
                tabIndex={0}
                aria-label="Uninstallation command"
                className="whitespace-pre-wrap break-all rounded-lg border border-input bg-background p-3 font-mono text-xs leading-7"
              >
                <code>{uninstallCommand}</code>
              </pre>
              <div className="flex flex-wrap items-center justify-between gap-3">
                <p className="text-xs leading-6 text-muted-foreground">
                  Replace <code>--yes</code> with <code>--dry-run</code> to
                  preview without deleting anything.
                </p>
                <div className="flex flex-wrap items-center gap-3">
                  <Button
                    nativeButton={false}
                    role="link"
                    render={<a href="/uninstall.sh" />}
                    variant="link"
                    size="sm"
                  >
                    Review uninstaller
                    <ArrowUpRight />
                  </Button>
                  <CopyButton
                    value={uninstallCommand}
                    label="Copy uninstall command"
                    className="border border-border bg-surface px-3 py-2"
                  />
                </div>
              </div>
            </CardContent>
          </Card>
        </section>
      </main>
      <footer className="flex flex-wrap items-center justify-between gap-4 border-t border-border py-7 text-xs text-muted-foreground">
        <span>Groundplane · Self-hosted control plane</span>
        <div className="flex flex-wrap gap-5">
          <a href={`${repository}/blob/main/docs/deployment.md`}>
            Installation guide
            <ArrowUpRight className="ml-1 inline size-3" />
          </a>
          <a href="/install.sh.sha256">
            Installer checksum
            <ArrowUpRight className="ml-1 inline size-3" />
          </a>
          <a href="#uninstall">
            Uninstall / reset
            <ArrowUpRight className="ml-1 inline size-3" />
          </a>
        </div>
      </footer>
    </div>
  );
}

function Architecture() {
  return (
    <figure
      aria-label="Illustrative architecture, not live host status"
      className="site-diagram min-w-0 rounded-xl border border-border bg-card p-5 sm:p-7"
    >
      <div className="flex items-center justify-between text-xs text-muted-foreground">
        <span className="flex items-center gap-2">
          <Workflow className="size-4" />
          One host, many applications
        </span>
        <span>Illustration</span>
      </div>
      <div className="mt-8 grid grid-cols-3 gap-3">
        {["Console", "CLI", "API"].map((label) => (
          <div
            key={label}
            className="rounded-lg border border-border bg-background py-3 text-center text-sm font-medium"
          >
            {label}
          </div>
        ))}
      </div>
      <SiteConnections />
      <div className="rounded-xl border border-primary/30 bg-primary/10 p-5 text-center">
        <BrandMark className="mx-auto mb-2 block size-8" />
        <span className="text-xs uppercase tracking-widest text-muted-foreground">
          Groundplane
        </span>
        <h2 className="mt-1 text-2xl font-semibold">Controller</h2>
      </div>
      <SiteConnections single />
      <div className="mx-auto flex w-fit items-center gap-2 rounded-lg border border-border bg-background px-6 py-3 text-sm font-medium">
        <Server className="size-4 text-primary" />
        Agent
      </div>
      <SiteConnections reverse />
      <div className="grid grid-cols-3 gap-3">
        {[
          { icon: Globe, label: "Web app" },
          { icon: Code2, label: "API service" },
          { icon: Workflow, label: "Worker" },
        ].map(({ icon: Icon, label }) => (
          <div
            key={label}
            className="min-w-0 rounded-lg border border-border bg-background px-1 py-4 text-center text-xs"
          >
            <Icon className="mx-auto mb-2 size-4 text-primary" />
            {label}
          </div>
        ))}
      </div>
      <figcaption className="mt-7 text-center text-xs text-muted-foreground">
        Many projects. One place to manage them.
      </figcaption>
    </figure>
  );
}

function SiteConnections({
  single = false,
  reverse = false,
}: {
  single?: boolean;
  reverse?: boolean;
}) {
  const paths = single
    ? ["M300 0V48"]
    : [
        "M100 0V16Q100 24 108 24H292Q300 24 300 32V48",
        "M300 0V48",
        "M500 0V16Q500 24 492 24H308Q300 24 300 32V48",
      ];
  return (
    <svg
      className={`site-connections${reverse ? " site-connections-reverse" : ""}${single ? " site-connections-single" : ""}`}
      viewBox="0 0 600 48"
      preserveAspectRatio="none"
      aria-hidden="true"
    >
      {paths.map((d, i) => (
        <g key={d}>
          <path className="site-path" d={d} vectorEffect="non-scaling-stroke" />
          <path
            className="site-signal"
            d={d}
            pathLength={100}
            style={{ animationDelay: `${-i * 1.3}s` }}
            vectorEffect="non-scaling-stroke"
          />
        </g>
      ))}
    </svg>
  );
}
