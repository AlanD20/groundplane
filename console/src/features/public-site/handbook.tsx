import { useEffect, useRef, useState, type ReactNode } from "react";
import { ArrowUpRight, Braces, PanelTop, Search, Terminal } from "lucide-react";
import { BrandMark } from "@/components/common/brand-mark";
import { CopyButton } from "@/components/common/copy-button";
import { ThemeToggle } from "@/components/common/theme-toggle";
import { installCLI, installHost } from "./commands";
import "./handbook.css";

export type Guide = {
  path: string;
  title: string;
  description: string;
  group: string;
};

const repository = "https://github.com/AlanD20/groundplane";
const handbookPath = "/docs/";
const installPath = "/docs/install/";
const aiPath = "/docs/ai/";
const apiPath = "/docs/api-cli/";
const guideGroups = ["Start here", "Deploy", "Data", "Operate", "Reference"];
const guideCategories = ["Deploy", "Data", "Operate"];
const workflows = [
  {
    path: "/docs/features/services-and-releases/",
    title: "Deploy a service",
    description: "Roll out a container image and inspect its release.",
  },
  {
    path: "/docs/features/backing-services/",
    title: "Connect a database",
    description: "Share a Backing Service with your application.",
  },
  {
    path: "/docs/features/runners/",
    title: "Deploy from GitHub",
    description: "Set up GitHub delivery and manage Actions runners.",
  },
];

export function Handbook({
  page,
  pages,
  children,
}: {
  page: Guide;
  pages: Guide[];
  children?: ReactNode;
}) {
  const search = useRef<HTMLDialogElement>(null);
  const searchInput = useRef<HTMLInputElement>(null);
  const firstResult = useRef<HTMLAnchorElement>(null);
  const rail = useRef<HTMLElement>(null);
  const mobileMenu = useRef<HTMLDetailsElement>(null);
  const searchOrigin = useRef<HTMLElement>(null);
  const [query, setQuery] = useState("");
  const index = page.path === handbookPath;
  const activeGuide = page.path.replace(/^\/reference\//, "/docs/");
  const docs = pages.filter(
    ({ path }) => path.startsWith(handbookPath) && path !== handbookPath,
  );
  const searchWords = query.toLowerCase().trim().split(/\s+/).filter(Boolean);
  const searchResults = docs.filter(({ path, title, description, group }) => {
    const text =
      `${title} ${description} ${group} ${path.replace(/[^\w]+/g, " ")}`.toLowerCase();
    return searchWords.every((word) => text.includes(word));
  });

  function showSearch(origin: HTMLElement | null) {
    if (!search.current || search.current.open) return;
    searchOrigin.current = origin;
    search.current.showModal();
    searchInput.current?.focus();
  }

  useEffect(() => {
    function onKeyDown(event: KeyboardEvent) {
      if ((event.metaKey || event.ctrlKey) && event.key.toLowerCase() === "k") {
        event.preventDefault();
        showSearch(
          document.activeElement instanceof HTMLElement
            ? document.activeElement
            : null,
        );
      }
    }

    document.addEventListener("keydown", onKeyDown);
    return () => document.removeEventListener("keydown", onKeyDown);
  }, []);

  useEffect(() => {
    const nav = rail.current;
    const active = nav?.querySelector('[aria-current="page"]');
    if (!nav || !active) return;

    const navBounds = nav.getBoundingClientRect();
    const activeBounds = active.getBoundingClientRect();
    if (
      activeBounds.bottom > navBounds.bottom ||
      activeBounds.top < navBounds.top
    ) {
      nav.scrollTop += activeBounds.top - navBounds.top - navBounds.height / 3;
    }
  }, [activeGuide]);

  return (
    <div className="handbook">
      <a className="handbook-skip" href="#handbook-main">
        Skip to content
      </a>
      <header className="handbook-header">
        <div className="handbook-frame handbook-bar">
          <a className="handbook-brand" href="/">
            <BrandMark />
            Groundplane
          </a>
          <button
            type="button"
            className="handbook-search-trigger"
            aria-label="Search guides"
            aria-haspopup="dialog"
            onClick={(event) => showSearch(event.currentTarget)}
          >
            <Search aria-hidden="true" size={16} />
            <span>Search guides</span>
            <kbd aria-hidden="true">⌘ / Ctrl K</kbd>
          </button>
          <details
            className="handbook-mobile-menu"
            ref={mobileMenu}
            onKeyDown={(event) => {
              if (event.key === "Escape" && mobileMenu.current?.open) {
                mobileMenu.current.open = false;
                mobileMenu.current.querySelector("summary")?.focus();
              }
            }}
          >
            <summary>Guides</summary>
            <nav className="handbook-mobile-nav" aria-label="Handbook contents">
              <GuideNavigation activeGuide={activeGuide} docs={docs} />
            </nav>
          </details>
          <nav className="handbook-primary" aria-label="Primary">
            <a href={aiPath}>AI &amp; agents</a>
            <ExternalLink href={`${repository}/releases`}>
              Releases
            </ExternalLink>
            <ExternalLink href={repository}>GitHub</ExternalLink>
            <a className="handbook-button" href={installPath}>
              Install
            </a>
            <ThemeToggle iconOnly />
          </nav>
        </div>
      </header>

      <div className="handbook-frame handbook-layout">
        <nav
          className="handbook-rail"
          aria-label="Handbook contents"
          ref={rail}
        >
          <GuideNavigation activeGuide={activeGuide} docs={docs} />
        </nav>
        <main className="handbook-content" id="handbook-main" tabIndex={-1}>
          {index ? (
            <HandbookIndex
              docs={docs}
              onSearch={(origin) => showSearch(origin)}
            />
          ) : (
            children
          )}
          <footer className="handbook-footer">
            <a href="/">Groundplane</a>
            <div>
              <a href={aiPath}>AI &amp; agents</a>
              <a href="/docs/changelog/">Changelog</a>
              <ExternalLink href={repository}>GitHub</ExternalLink>
            </div>
          </footer>
        </main>
      </div>

      <dialog
        ref={search}
        className="handbook-search"
        aria-label="Search documentation"
        onClose={() => {
          setQuery("");
          searchOrigin.current?.focus();
        }}
        onClick={(event) => {
          if (event.target === event.currentTarget) search.current?.close();
        }}
      >
        <div className="handbook-search-bar">
          <Search aria-hidden="true" size={17} />
          <input
            ref={searchInput}
            type="search"
            autoComplete="off"
            placeholder="Search guides…"
            aria-label="Search guides"
            value={query}
            onChange={(event) => setQuery(event.target.value)}
            onKeyDown={(event) => {
              if (event.key === "ArrowDown" && firstResult.current) {
                event.preventDefault();
                firstResult.current.focus();
              }
              if (
                event.key === "Enter" &&
                searchWords.length &&
                firstResult.current
              ) {
                event.preventDefault();
                firstResult.current.click();
              }
            }}
          />
          <form method="dialog">
            <button type="submit" className="handbook-filter">
              Close
            </button>
          </form>
        </div>
        <div className="handbook-search-results">
          <p role="status">
            {searchResults.length
              ? `${searchResults.length} ${searchResults.length === 1 ? "guide" : "guides"}`
              : "No guides match your search."}
          </p>
          {searchResults.map((guide, index) => (
            <a
              key={guide.path}
              href={guide.path}
              className="handbook-row"
              ref={index === 0 ? firstResult : undefined}
            >
              <strong>{guide.title}</strong>
              <small>{guide.description}</small>
            </a>
          ))}
        </div>
      </dialog>
    </div>
  );
}

function ExternalLink({
  href,
  children,
}: {
  href: string;
  children: ReactNode;
}) {
  return (
    <a className="handbook-external" href={href}>
      {children} <ArrowUpRight size={13} aria-hidden="true" />
    </a>
  );
}

function GuideNavigation({
  docs,
  activeGuide,
}: {
  docs: Guide[];
  activeGuide: string;
}) {
  return guideGroups.map((group) => {
    const links = docs.filter((guide) => guide.group === group);
    return (
      <div className="handbook-rail-group" key={group}>
        <span className="handbook-label">{group}</span>
        {group === "Start here" && (
          <a
            href={handbookPath}
            aria-current={activeGuide === handbookPath ? "page" : undefined}
          >
            Overview
          </a>
        )}
        {links.map(({ path, title }) => (
          <a
            key={path}
            href={path}
            aria-current={path === activeGuide ? "page" : undefined}
          >
            {title}
          </a>
        ))}
      </div>
    );
  });
}

function HandbookIndex({
  docs,
  onSearch,
}: {
  docs: Guide[];
  onSearch: (element: HTMLElement) => void;
}) {
  const [category, setCategory] = useState("All guides");
  const guides = docs.filter(({ path }) => path.startsWith("/docs/features/"));
  const visibleGuides =
    category === "All guides"
      ? guides
      : guides.filter((guide) => guide.group === category);
  const references = docs.filter(
    ({ path }) => path === apiPath || path === aiPath,
  );

  return (
    <div className="handbook-index">
      <section className="handbook-hero" aria-labelledby="handbook-title">
        <span className="handbook-label">Operator handbook</span>
        <h1 id="handbook-title">
          Groundplane <em>docs</em>
        </h1>
        <p>
          Install Groundplane, deploy your first service, or find a guide for a
          task on your host.
        </p>
        <div className="handbook-hero-links">
          <a className="handbook-button" href={installPath}>
            Read the setup guide
          </a>
          <a className="handbook-text-link" href="/docs/mvp/">
            Product scope
          </a>
        </div>
        <div className="handbook-surfaces" aria-label="Management interfaces">
          <a href="/docs/features/console-and-api/">
            <PanelTop size={16} aria-hidden="true" /> Console
          </a>
          <a href={apiPath}>
            <Terminal size={16} aria-hidden="true" /> CLI
          </a>
          <a href="/openapi.json">
            <Braces size={16} aria-hidden="true" /> HTTP API
          </a>
        </div>
      </section>
      <QuickInstall />
      <div className="handbook-index-body">
        <section id="workflows" aria-labelledby="handbook-workflow-title">
          <div className="handbook-section-head">
            <h2 id="handbook-workflow-title">Common workflows</h2>
            <a className="handbook-text-link" href="#guides">
              All guides
            </a>
          </div>
          <div className="handbook-workflows">
            {workflows.map(({ path, title, description }) => (
              <a className="handbook-workflow" href={path} key={path}>
                <h3>{title}</h3>
                <p>{description}</p>
              </a>
            ))}
          </div>
        </section>
        <section id="guides" aria-labelledby="handbook-guides-title">
          <div className="handbook-section-head">
            <h2 id="handbook-guides-title">Operator guides</h2>
            <button
              type="button"
              className="handbook-filter"
              aria-haspopup="dialog"
              onClick={(event) => onSearch(event.currentTarget)}
            >
              <Search size={14} aria-hidden="true" /> Find a guide
            </button>
          </div>
          <div
            className="handbook-filters"
            role="group"
            aria-label="Filter guides"
          >
            {["All guides", ...guideCategories].map((filter) => (
              <button
                type="button"
                key={filter}
                className="handbook-filter"
                aria-pressed={category === filter}
                onClick={() => setCategory(filter)}
              >
                {filter}
              </button>
            ))}
          </div>
          <div>
            {visibleGuides.map(({ path, title, description }) => (
              <a className="handbook-row" key={path} href={path}>
                <strong>{title}</strong>
                <small>{description}</small>
              </a>
            ))}
          </div>
        </section>
        <section aria-labelledby="handbook-reference-title">
          <div className="handbook-section-head">
            <h2 id="handbook-reference-title">API &amp; AI reference</h2>
          </div>
          <div>
            {references.map(({ path, title, description }) => (
              <a className="handbook-row" key={path} href={path}>
                <strong>{title}</strong>
                <small>{description}</small>
              </a>
            ))}
          </div>
        </section>
      </div>
    </div>
  );
}

function QuickInstall() {
  const [standalone, setStandalone] = useState(false);
  const command = standalone ? installCLI : installHost;
  return (
    <aside className="handbook-install-column" aria-label="Quick installation">
      <section
        className="handbook-install"
        id="install"
        aria-labelledby="handbook-install-title"
      >
        <div className="handbook-install-heading">
          <h2 id="handbook-install-title">Install Groundplane</h2>
          <Terminal size={19} aria-hidden="true" />
        </div>
        <div
          className="handbook-install-tabs"
          role="group"
          aria-label="Installation target"
        >
          <button
            type="button"
            aria-pressed={!standalone}
            onClick={() => setStandalone(false)}
          >
            Linux host
          </button>
          <button
            type="button"
            aria-pressed={standalone}
            onClick={() => setStandalone(true)}
          >
            Standalone CLI
          </button>
        </div>
        {standalone ? (
          <p>
            Linux amd64 or arm64
            <br />
            Requires curl, jq and flock
          </p>
        ) : (
          <p>
            Ubuntu 24.04 or 26.04, Debian 13
            <br />
            Native amd64 or arm64 · systemd
          </p>
        )}
        <pre>
          <code>
            <span aria-hidden="true">$ </span>
            {command}
          </code>
        </pre>
        <div className="handbook-install-actions">
          <a
            className="handbook-text-link"
            href={standalone ? "/install-cli.sh" : "/install.sh"}
          >
            Inspect script
          </a>
          <CopyButton
            key={command}
            value={command}
            label="Copy"
            className="handbook-copy"
          />
        </div>
        {standalone ? (
          <p>
            Installs <code>./groundplane</code> in your current folder.
          </p>
        ) : (
          <p>
            The installer runs as root and selects the latest published stable
            release.
          </p>
        )}
        <a
          className="handbook-text-link handbook-install-guide"
          href={installPath}
        >
          Installation &amp; upgrades
        </a>
      </section>
      <details className="handbook-quick-commands">
        <summary>First commands</summary>
        <code>groundplane host show</code>
        <code>groundplane service deploy --help</code>
        <a className="handbook-text-link" href={apiPath}>
          CLI examples
        </a>
      </details>
    </aside>
  );
}
