import { useEffect, useRef, useState } from "react";
import { ControllerRequestError } from "@/lib/controller-request-errors";
import { newULID } from "@/lib/utils";
import {
  addConnection,
  deleteChat,
  readAvailability,
  readChatEvents,
  removeConnection,
  replyToApproval,
  saveAccess,
  sendMessage,
  signOut,
  startSession,
  stopChat,
  type ChatAccess,
  type ChatAvailability,
  type ChatEvent,
  type ChatSession,
} from "./api";

type LinkStatus = "connecting" | "connected" | "reconnecting" | "disconnected";
type Decision = "approved" | "declined";

function description(error: unknown) {
  return error instanceof Error ? error.message : "The request failed.";
}

export function useOperatorChat(page: string) {
  const [capability, setCapability] = useState<ChatAvailability>();
  const [session, setSession] = useState<ChatSession>();
  const [entries, setEntries] = useState<ChatEvent[]>([]);
  const [decisions, setDecisions] = useState<Record<string, Decision>>({});
  const [invalidatedThrough, setInvalidatedThrough] = useState(0);
  const [draft, setDraft] = useState("");
  const [operation, setOperation] = useState("");
  const [waiting, setWaiting] = useState(false);
  const [requestError, setRequestError] = useState("");
  const [stream, setStream] = useState<LinkStatus>("connecting");
  const [streamError, setStreamError] = useState("");
  const [historyGap, setHistoryGap] = useState(false);
  const [resumeKey, setResumeKey] = useState(0);
  const [refreshKey, setRefreshKey] = useState(0);
  const [lastActivity, setLastActivity] = useState<ChatEvent["kind"]>();
  const cursor = useRef(0);
  const generation = useRef(0);
  const pending = useRef(false);
  const intent = useRef<{ action: string; key: string } | undefined>(undefined);
  const messageIntent = useRef<{ text: string; key: string } | undefined>(
    undefined,
  );
  const id = session?.id;
  const proposalFloor = entries.reduce(
    (sequence, entry) =>
      entry.kind === "scope" || entry.kind === "stopped"
        ? Math.max(sequence, entry.sequence)
        : sequence,
    invalidatedThrough,
  );
  const pendingApproval = entries.some(
    (entry) =>
      entry.kind === "approval" &&
      entry.sequence > proposalFloor &&
      entry.approval_id &&
      !decisions[entry.approval_id],
  );

  function refreshConnections() {
    setRefreshKey((key) => key + 1);
  }

  useEffect(() => {
    const request = new AbortController();
    void readAvailability(request.signal)
      .then((response) => {
        if (request.signal.aborted) return;
        if (!response.authenticated) {
          reset();
          setDraft("");
        }
        setCapability(response);
      })
      .catch(() => {
        // A missing feature route is the normal result for older Controllers.
      });
    return () => request.abort();
  }, [refreshKey]);

  useEffect(() => {
    if (!id || !capability?.authenticated) return;
    const request = new AbortController();
    const observedGeneration = generation.current;
    const active = () =>
      !request.signal.aborted && observedGeneration === generation.current;
    let reconnect: ReturnType<typeof setTimeout>;
    let frame = 0;
    let response: ChatEvent[] = [];
    let delay = 1000;
    let first = true;

    function flush() {
      frame = 0;
      const batch = response;
      response = [];
      if (active() && batch.length) {
        setEntries((previous) => appendBatch(previous, batch));
      }
    }

    async function follow() {
      if (!active() || !id) return;
      if (first) setStream("connecting");
      first = false;
      let opened = 0;
      try {
        await readChatEvents(
          id,
          cursor.current,
          request.signal,
          () => {
            if (!active()) return;
            opened = performance.now();
            setStream("connected");
            setStreamError("");
          },
          (event) => {
            if (!active() || event.sequence <= cursor.current) return;
            if (event.sequence > cursor.current + 1) {
              setHistoryGap(true);
              setInvalidatedThrough(cursor.current);
            }
            cursor.current = event.sequence;
            response.push(event);
            if (!frame) frame = requestAnimationFrame(flush);
            delay = 1000;
            if (event.kind === "user" || isTurnEnd(event)) {
              setLastActivity(event.kind);
              setWaiting(false);
            }
            const sent = messageIntent.current;
            if (event.kind === "user" && sent && sent.text === event.text) {
              const accepted = sent.text;
              messageIntent.current = undefined;
              setRequestError("");
              setDraft((current) =>
                current.trim() === accepted ? "" : current,
              );
            }
          },
        );
        if (active() && opened && performance.now() - opened >= 35_000) {
          // The Controller rotates healthy SSE responses. Resume quietly
          // from the last event without disabling any chat controls.
          reconnect = setTimeout(() => void follow(), 0);
          return;
        }
      } catch (error) {
        if (!active()) return;
        if (
          error instanceof ControllerRequestError &&
          [400, 401, 403, 404, 409, 410].includes(error.status)
        ) {
          setStream("disconnected");
          setStreamError(description(error));
          if (error.status === 401 || error.status === 403)
            refreshConnections();
          return;
        }
      }
      if (!active()) return;
      setStream("reconnecting");
      reconnect = setTimeout(() => void follow(), delay);
      delay = Math.min(delay * 2, 15_000);
    }

    void follow();
    return () => {
      if (frame) {
        cancelAnimationFrame(frame);
        flush();
      }
      request.abort();
      clearTimeout(reconnect);
    };
  }, [id, capability?.authenticated, resumeKey]);

  async function action(
    label: string,
    fingerprint: string,
    execute: (key: string) => Promise<void>,
  ) {
    if (pending.current) return false;
    pending.current = true;
    setOperation(label);
    setRequestError("");
    if (intent.current?.action !== fingerprint) {
      intent.current = { action: fingerprint, key: newULID() };
    }
    try {
      await execute(intent.current.key);
      intent.current = undefined;
      return true;
    } catch (error) {
      setRequestError(description(error));
      if (
        error instanceof ControllerRequestError &&
        (error.status === 401 || error.status === 403)
      )
        refreshConnections();
      return false;
    } finally {
      pending.current = false;
      setOperation("");
    }
  }

  function reset(next?: ChatSession) {
    generation.current++;
    messageIntent.current = undefined;
    cursor.current = 0;
    setSession(next);
    setWaiting(false);
    setLastActivity(undefined);
    setStream("connecting");
    setStreamError("");
    setHistoryGap(false);
    setEntries([]);
    setDecisions({});
    setInvalidatedThrough(0);
  }

  function connect(id: string) {
    return action("Starting chat…", `new:${id}:${page}`, async (key) => {
      if (session) {
        try {
          await stopChat(session.id, `${key}-stop`);
        } catch (error) {
          if (
            !(error instanceof ControllerRequestError) ||
            error.status !== 404
          )
            throw error;
        }
      }
      const next = await startSession(id, page, key);
      reset(next);
      setDraft("");
    });
  }

  function changeAccess(access: ChatAccess) {
    if (!id) return Promise.resolve(false);
    return action(
      "Saving access…",
      `access:${id}:${JSON.stringify(access)}`,
      async (key) => {
        const proposalFloor = cursor.current;
        setSession(await saveAccess(id, access, key));
        setInvalidatedThrough(proposalFloor);
      },
    );
  }

  async function send() {
    const text = draft.trim();
    if (!id || !text || pending.current || waiting || lastActivity === "user")
      return;
    if (messageIntent.current?.text !== text) {
      // Reusing the key for an uncertain submission cannot replay a turn.
      if (messageIntent.current) {
        setRequestError(
          "Retry the previous message before sending a different one.",
        );
        return;
      }
      messageIntent.current = { text, key: newULID() };
    }
    const message = messageIntent.current;
    setWaiting(true);
    await action("Sending…", `message:${message.key}`, async () => {
      try {
        await sendMessage(id, message.text, message.key);
        setDraft((current) => (current.trim() === text ? "" : current));
        messageIntent.current = undefined;
      } catch (error) {
        if (messageIntent.current !== message) return;
        setWaiting(false);
        if (error instanceof ControllerRequestError && error.status < 500) {
          messageIntent.current = undefined;
        } else {
          setDraft(text);
        }
        throw error;
      }
    });
  }

  function decide(approvalId: string, approve: boolean) {
    if (!id) return Promise.resolve(false);
    return action(
      "Sending decision…",
      `approval:${id}:${approvalId}:${approve}`,
      async (key) => {
        await replyToApproval(id, approvalId, approve, key);
        setDecisions((current) => ({
          ...current,
          [approvalId]: approve ? "approved" : "declined",
        }));
      },
    );
  }

  function stop() {
    if (!id) return Promise.resolve(false);
    return action("Stopping…", `stop:${id}`, async (key) => {
      const proposalFloor = cursor.current;
      await stopChat(id, key);
      setInvalidatedThrough(proposalFloor);
    });
  }

  function deleteConversation() {
    if (!id) return Promise.resolve(false);
    return action("Deleting…", `delete:${id}`, async (key) => {
      await deleteChat(id, key);
      reset();
      setDraft("");
    });
  }

  function createConnection(
    body: Parameters<typeof addConnection>[0],
    key: string,
  ) {
    return action("Connecting provider…", `provider:${key}`, async () => {
      await addConnection(body, key);
      refreshConnections();
    });
  }

  function disconnect(id: string) {
    return action("Disconnecting…", `disconnect:${id}`, async (key) => {
      await removeConnection(id, key);
      refreshConnections();
    });
  }

  function logout() {
    return action("Signing out…", "logout", async (key) => {
      await signOut(key);
      reset();
      setDraft("");
      setCapability(
        (current) =>
          current && {
            ...current,
            authenticated: false,
            connections: [],
            hosts: [],
          },
      );
      refreshConnections();
    });
  }

  return {
    capability,
    session,
    entries,
    decisions,
    proposalFloor,
    pendingApproval,
    draft,
    setDraft,
    operation,
    requestError,
    stream,
    streamError,
    historyGap,
    running: waiting || lastActivity === "user",
    refreshConnections,
    resume: () => setResumeKey((key) => key + 1),
    connect,
    changeAccess,
    send,
    decide,
    stop,
    deleteConversation,
    createConnection,
    disconnect,
    logout,
  };
}

function isTurnEnd(event: ChatEvent) {
  return (
    event.kind === "done" ||
    event.kind === "error" ||
    event.kind === "stopped" ||
    event.kind === "scope"
  );
}

function appendBatch(previous: ChatEvent[], batch: ChatEvent[]) {
  const next = [...previous];
  for (const event of batch) {
    const last = next.at(-1);
    if (event.kind === "text" && last?.kind === "text") {
      next[next.length - 1] = {
        ...last,
        text: (last.text ?? "") + (event.text ?? ""),
      };
    } else {
      next.push(event);
    }
  }
  return next;
}
