const invitePrefix = "#ai-chat-invite=";
const invitePattern = /^[A-Za-z0-9_-]{43}$/;
const openFragment = "#ai-chat";
const linkEvent = "groundplane-operator-chat-link";
export type ChatLink =
  { kind: "open" } | { kind: "enroll"; invitation: string };
let pendingLink: ChatLink | undefined;

function readChatLink(): ChatLink | undefined {
  const { location, history } = window;
  const fragment = location.hash;
  const openOnly = fragment === openFragment;
  if (
    location.protocol !== "https:" ||
    (!openOnly && !fragment.startsWith(invitePrefix))
  )
    return undefined;

  const clean = new URL(location.href);
  clean.hash = "";
  try {
    history.replaceState(history.state, "", clean.href);
  } catch {
    // Do not enroll from a link whose secret is still visible in the URL.
    return undefined;
  }
  if (openOnly) return { kind: "open" };
  const invitation = fragment.slice(invitePrefix.length);
  return invitePattern.test(invitation)
    ? { kind: "enroll", invitation }
    : undefined;
}

export function captureOperatorChatLinks() {
  function capture() {
    const link = readChatLink();
    if (!link) return;
    pendingLink = link;
    window.dispatchEvent(new Event(linkEvent));
  }
  capture();
  // Capture before the router sees a same-document navigation so its
  // location state cannot restore a stripped invitation fragment.
  window.addEventListener("popstate", capture, true);
  window.addEventListener("hashchange", capture, true);
}

export function observeOperatorChatLinks(receive: (link: ChatLink) => void) {
  function consume() {
    const link = pendingLink;
    pendingLink = undefined;
    if (link) receive(link);
  }
  consume();
  window.addEventListener(linkEvent, consume);
  return () => window.removeEventListener(linkEvent, consume);
}
