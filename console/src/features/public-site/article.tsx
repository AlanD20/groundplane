import { ArrowUpRight } from "lucide-react";
import { Children, isValidElement, type ReactNode } from "react";
import Markdown, { type Components } from "react-markdown";
import remarkGfm from "remark-gfm";
import { CopyButton } from "@/components/common/copy-button";
import "./article.css";

const site = "https://gp.aland20.com";
const sourcePaths = new Map([
  ["/docs/deployment.md", "install"],
  ["/examples/gp-demo/README.md", "demo"],
  ["/CHANGELOG.md", "changelog"],
]);
const articleSource =
  /^\/docs\/(?:features\/[\w-]+|ai|api-cli|blueprint|mvp|capabilities)\.md$/;

function sourcePath(slug: string) {
  for (const [source, route] of sourcePaths) {
    if (slug === route) return source;
  }
  return `/docs/${slug}.md`;
}

function articleLink(href: string, slug: string, reference: boolean) {
  if (!href || href.startsWith("#")) return href;
  const destination = new URL(href, `${site}${sourcePath(slug)}`);
  if (destination.origin !== site) return href;

  const { pathname, search, hash } = destination;
  if (pathname === "/docs/README.md") {
    return `/docs/${search}${hash === "#features" ? "#guides" : hash}`;
  }
  const linkedSlug =
    sourcePaths.get(pathname) ??
    (articleSource.test(pathname) ? pathname.slice(6, -3) : undefined);
  if (linkedSlug) {
    const section = reference && linkedSlug !== "ai" ? "reference" : "docs";
    return `/${section}/${linkedSlug}/${search}${hash}`;
  }
  return `${pathname}${search}${hash}`;
}

type Heading = { level: number; line: number; label: string; id: string };

function articleHeadings(markdown: string): Heading[] {
  const headings: Heading[] = [];
  const ids = new Set<string>();
  let fence = "";
  for (const [index, line] of markdown.split("\n").entries()) {
    const fenceLine = line.match(/^ {0,3}(`{3,}|~{3,})(.*)$/);
    if (fenceLine && !fence) {
      fence = fenceLine[1];
      continue;
    }
    if (fence) {
      if (fenceLine?.[1].startsWith(fence) && !fenceLine[2].trim()) fence = "";
      continue;
    }
    const heading = line.match(/^ {0,3}(#{1,6})[ \t]+(.+?)\s*$/);
    if (!heading) continue;

    const label = heading[2].replace(/\s+#+$/, "").replace(/`/g, "");
    const slug = label
      .toLowerCase()
      .replace(/[^\p{L}\p{M}\p{N}\s_-]/gu, "")
      .replace(/\s/g, "-");
    let id = slug;
    for (let suffix = 1; ids.has(id); suffix++) id = `${slug}-${suffix}`;
    ids.add(id);
    headings.push({ level: heading[1].length, line: index + 1, label, id });
  }
  return headings;
}

function textContent(children: ReactNode): string {
  return Children.toArray(children)
    .map((child) =>
      isValidElement<{ children?: ReactNode }>(child)
        ? textContent(child.props.children)
        : String(child),
    )
    .join("");
}

export function Article({
  path,
  markdown,
}: {
  path: string;
  markdown: string;
}) {
  const reference = path.startsWith("/reference/");
  const slug = path.replace(/^\/(docs|reference)\//, "").replace(/\/$/, "");
  const headings = articleHeadings(markdown);
  const sections = headings.filter((heading) => heading.level === 2);
  const headingIds = new Map(headings.map(({ line, id }) => [line, id]));
  const renderHeading = (Tag: "h1" | "h2" | "h3" | "h4" | "h5" | "h6") => {
    const Heading: Components["h2"] = ({ node, children }) => (
      <Tag id={headingIds.get(node?.position?.start.line ?? 0)}>{children}</Tag>
    );
    return Heading;
  };
  const components: Components = {
    h1: renderHeading("h1"),
    h2: renderHeading("h2"),
    h3: renderHeading("h3"),
    h4: renderHeading("h4"),
    h5: renderHeading("h5"),
    h6: renderHeading("h6"),
    a({ href = "", node: _node, children, ...props }) {
      const link = articleLink(href, slug, reference);
      return (
        <a {...props} href={link}>
          {children}
          {/^(https?:)?\/\//i.test(link) && (
            <ArrowUpRight
              className="handbook-article-external"
              aria-hidden="true"
            />
          )}
        </a>
      );
    },
    pre({ children }) {
      return (
        <div className="handbook-code-block">
          <pre tabIndex={0}>{children}</pre>
          <CopyButton
            className="handbook-code-copy"
            label="Copy code"
            iconOnly
            value={textContent(children).replace(/\n$/, "")}
          />
        </div>
      );
    },
    table({ children }) {
      return (
        <div
          className="handbook-article-table"
          tabIndex={0}
          role="region"
          aria-label="Table"
        >
          <table>{children}</table>
        </div>
      );
    },
  };

  return (
    <div className="handbook-article-layout">
      <article className="handbook-article">
        <Markdown components={components} remarkPlugins={[remarkGfm]}>
          {markdown}
        </Markdown>
        {slug !== "ai" && (
          <footer className="handbook-article-footer">
            <a href={`/${reference ? "docs" : "reference"}/${slug}/`}>
              {reference ? "Read the short guide" : "Read the full reference"}
              <span aria-hidden="true"> →</span>
            </a>
          </footer>
        )}
      </article>
      {sections.length > 0 && (
        <nav className="handbook-article-toc" aria-label="On this page">
          <p>On this page</p>
          <ul>
            {sections.map(({ id, label }) => (
              <li key={id}>
                <a href={`#${id}`}>{label}</a>
              </li>
            ))}
          </ul>
        </nav>
      )}
    </div>
  );
}
