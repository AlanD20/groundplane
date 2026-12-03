import { createElement, memo } from "react";
import Markdown, { type Components, type UrlTransform } from "react-markdown";
import remarkGfm from "remark-gfm";

const linkUrl: UrlTransform = (href, key) => {
  if (key !== "href" || !href || href.startsWith("//")) return "";
  if (/^[^/?#]*:/.test(href) && !/^https?:\/\//i.test(href)) return "";
  if (
    Array.from(href).some((character) => {
      const code = character.charCodeAt(0);
      return code <= 32 || code === 127 || character === "\\";
    })
  )
    return "";

  try {
    const url = new URL(href, "https://console.invalid");
    if (
      (url.protocol === "https:" || url.protocol === "http:") &&
      !url.username &&
      !url.password
    )
      return href;
  } catch {
    // Unparseable links remain plain text.
  }
  return "";
};

const components: Components = {
  a({ href, children, id, ...properties }) {
    if (!href) return createElement("span", null, children);
    return createElement(
      "a",
      {
        href,
        id,
        "aria-label": properties["aria-label"],
        "aria-describedby": properties["aria-describedby"],
        target: href.startsWith("#") ? undefined : "_blank",
        rel: "noopener noreferrer",
      },
      children,
    );
  },
  table({ children }) {
    return createElement(
      "div",
      {
        className: "operator-chat-markdown-table",
        role: "region",
        "aria-label": "Table",
        tabIndex: 0,
      },
      createElement("table", null, children),
    );
  },
};

export const ChatMarkdown = memo(function ChatMarkdown({
  text,
}: {
  text: string;
}) {
  return createElement(
    "div",
    { className: "operator-chat-markdown" },
    createElement(
      Markdown,
      {
        components,
        disallowedElements: ["img"],
        remarkPlugins: [remarkGfm],
        skipHtml: true,
        urlTransform: linkUrl,
      },
      text,
    ),
  );
});
