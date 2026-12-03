import assert from "node:assert/strict";
import test from "node:test";
import { createElement } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { ChatMarkdown } from "../features/operator-chat/chat-markdown.ts";

function render(text) {
  return renderToStaticMarkup(createElement(ChatMarkdown, { text }));
}

test("assistant Markdown renders readable structure and code", () => {
  const html = render(
    [
      "## Deployment",
      "",
      "The **latest** release uses `groundplane task ls`.",
      "",
      "- Inspect health",
      "- Review logs",
      "",
      "1. Confirm release",
      "2. Check traffic",
      "",
      "```sh",
      "groundplane task ls --output json",
      "```",
      "",
      "| Service | State |",
      "| --- | --- |",
      "| api | Healthy |",
    ].join("\n"),
  );

  assert.match(html, /<h2>Deployment<\/h2>/);
  assert.match(html, /<strong>latest<\/strong>/);
  assert.match(html, /<code>groundplane task ls<\/code>/);
  assert.match(html, /<ul>\s*<li>Inspect health<\/li>/);
  assert.match(html, /<ol>\s*<li>Confirm release<\/li>/);
  assert.match(html, /<pre><code[^>]*>groundplane task ls --output json/);
  assert.match(html, /<table>.*<td>Healthy<\/td>.*<\/table>/s);
});

test("assistant Markdown renders safe links and cannot load embedded resources", () => {
  const html = render(
    [
      "[Read docs](https://docs.example.test/guide) and [Host](/platform/host).",
      "",
      "[script](javascript:alert%281%29)",
      "[obfuscated](java&#x09;script:alert%281%29)",
      "[data](data:text/html;base64,AAAA)",
      "[relative network](//tracking.example.test/pixel)",
      "[credentials](https://reader:password@docs.example.test/guide)",
      "![Markdown image](https://tracking.example.test/markdown.png)",
      "",
      '<img src="https://tracking.example.test/html.png" onerror="alert(1)">',
      '<iframe src="https://tracking.example.test/frame"></iframe>',
      "<script>alert(1)</script>",
    ].join("\n"),
  );

  assert.match(
    html,
    /<a href="https:\/\/docs.example.test\/guide"[^>]+>Read docs<\/a>/,
  );
  assert.match(html, /<a href="\/platform\/host"[^>]+>Host<\/a>/);
  assert.match(html, /target="_blank" rel="noopener noreferrer"/);
  assert.equal((html.match(/<a\b/g) ?? []).length, 2);
  assert.doesNotMatch(
    html,
    /tracking\.example\.test|<(?:img|iframe|script|link)\b|\bonerror=/,
  );
  assert.match(html, />script</);
});
