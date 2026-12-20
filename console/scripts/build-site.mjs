import { build } from "vite";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import path from "node:path";
import { pathToFileURL } from "node:url";

const output = process.argv[2];
if (!output || !path.isAbsolute(output))
  throw new Error("An absolute staging directory is required");
const consoleRoot = path.resolve(import.meta.dirname, "..");
const configFile = path.join(consoleRoot, "vite.site.config.ts");
await build({ configFile, build: { outDir: output } });
const renderer = path.join(path.dirname(output), "renderer");
await build({
  configFile,
  build: {
    ssr: path.join(consoleRoot, "src/features/public-site/render.tsx"),
    outDir: renderer,
  },
});
const { render } = await import(
  pathToFileURL(path.join(renderer, "render.mjs")).href
);
const index = path.join(output, "index.html");
const html = await readFile(index, "utf8");
const site = path.resolve(consoleRoot, "../site");
const entries = JSON.parse(
  await readFile(path.join(site, "guides.json"), "utf8"),
);
const pages = entries.map(([slug, group, title, description]) => ({
  path: "/docs/" + slug + "/",
  group,
  title,
  description,
}));

const escape = (text) =>
  text
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll('"', "&quot;");
async function writePage(documentPage) {
  const page = documentPage?.page;
  const dir = path.join(output, page?.path ?? "");
  await mkdir(dir, { recursive: true });
  let template = html;
  if (page) {
    const data = JSON.stringify(documentPage).replaceAll("<", "\\u003c");
    template = template
      .replace(
        /<title>.*?<\/title>/,
        () => "<title>" + escape(page.title) + " · Groundplane</title>",
      )
      .replace(
        /<meta name="description" content="[^"]*">/,
        () =>
          '<meta name="description" content="' +
          escape(page.description) +
          '">',
      )
      .replace(
        'href="https://gp.aland20.com/"',
        'href="https://gp.aland20.com' + page.path + '"',
      )
      .replace(
        "</body>",
        () =>
          '<script type="application/json" id="document-page">' +
          data +
          "</script></body>",
      );
  }
  await writeFile(
    path.join(dir, "index.html"),
    template.replace(
      '<div id="root"></div>',
      () => '<div id="root">' + render(documentPage) + "</div>",
    ),
  );
}

await writePage();
await writePage({
  page: {
    path: "/docs/",
    title: "Operator handbook",
    description: "Install Groundplane, deploy services and manage your hosts.",
    group: "Start here",
  },
  pages,
});
const sources = new Map([
  ["install", "docs/deployment.md"],
  ["demo", "examples/gp-demo/README.md"],
  ["changelog", "CHANGELOG.md"],
]);
for (const [i, page] of pages.entries()) {
  const slug = entries[i][0];
  const file = sources.get(slug) ?? "docs/" + slug + ".md";
  const markdown = await readFile(path.join(site, "guides", file), "utf8");
  await writePage({ page, pages, markdown });
  if (slug === "ai") continue;
  const reference = await readFile(path.join(output, file), "utf8");
  await writePage({
    page: {
      ...page,
      path: "/reference/" + slug + "/",
      title: page.title + " reference",
    },
    pages,
    markdown: reference,
  });
}
