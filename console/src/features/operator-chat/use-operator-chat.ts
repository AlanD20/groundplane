import { useCallback, useEffect, useLayoutEffect, useRef, useState } from "react";
import { ControllerRequestError } from "@/lib/controller-request-errors";
import { newULID } from "@/lib/utils";
import {
  addConnection,
  deleteChat,
  enableOperatorChat,
  openBrowserSession,
  readAvailability,
  readChatEvents,
  removeConnection,
  reopenChat,
  replyToApproval,
  saveAccess,
  sendMessage,
  startSession,
  stopChat,
  type ChatAccess,
  type ChatAvailability,
  type ChatEvent,
  type ChatSession,
} from "./api";
import type { ChatTaskAttachment } from "./task-chat-handoff";

type LinkStatus = "connecting" | "connected" | "reconnecting" | "disconnected";
type Decision = "approved" | "declined";
type ChatDraft = {
  text: string;
  attachment?: ChatTaskAttachment;
};
type MessageIntent = ChatDraft & {
  key: string;
  after: number;
  streamID: string;
};

function description(error: unknown) {
  return error instanceof Error ? error.message : "The request failed.";
}

export function useOperatorChat(page: string, open: boolean) {
  const [capability, setCapability] = useState<ChatAvailability>();
  const [session, setSession] = useState<ChatSession>();
  const [entries, setEntries] = useState<ChatEvent[]>([]);
  const [decisions, setDecisions] = useState<Record<string, Decision>>({});
  const [invalidatedThrough, setInvalidatedThrough] = useState(0);
  const [composer, setComposer] = useState<ChatDraft>({ text: "" });
  const { text: draft, attachment } = composer;
  // The operator can still edit while a conversation switch awaits the Controller.
  const latestDraft = useRef(composer);
  useLayoutEffect(() => {
    latestDraft.current = composer;
  }, [composer]);
  const setDraft = useCallback((text: string) => {
    setComposer((current) => ({ ...current, text }));
  }, []);
  const setAttachment = useCallback((attachment?: ChatTaskAttachment) => {
    setComposer((current) => ({ ...current, attachment }));
  }, []);
  const [operation, setOperation] = useState("");
  const [waiting, setWaiting] = useState(false);
  const [requestError, setRequestError] = useState("");
  const [stream, setStream] = useState<LinkStatus>("connecting");
  const [streamError, setStreamError] = useState("");
  const [historyGap, setHistoryGap] = useState(false);
  const [browserError, setBrowserError] = useState("");
  const [resumeKey, setResumeKey] = useState(0);
  const [refreshKey, setRefreshKey] = useState(0);
  const [lastActivity, setLastActivity] = useState<ChatEvent["kind"]>();
  const cursor = useRef(0);
  const generation = useRef(0);
  const reopenAttempted = useRef(false);
  const pending = useRef(false);
  const drafts = useRef(
    new Map<string, { draft: ChatDraft; pending?: MessageIntent }>(),
  );
  const intent = useRef<{ action: string; key: string } | undefined>(undefined);
  const messageIntent = useRef<MessageIntent | undefined>(undefined);
  const id = session?.id;
  const streamID = session?.stream_id;
  const browserReady = capability?.available && capability.authenticated;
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

  function acceptMessage(message: MessageIntent) {
    if (messageIntent.current !== message) return;
    messageIntent.current = undefined;
    setComposer((current) => {
      if (current.attachment !== message.attachment) return current;
      return { text: current.text.trim() === message.text ? "" : current.text };
    });
  }

  const resetTimeline = useCallback((next?: ChatSession) => {
    generation.current++;
    intent.current = undefined;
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
  }, []);

  useEffect(() => {
    const request = new AbortController();
    setBrowserError("");

    async function readBrowserStatus() {
      try {
        const status = await readAvailability(request.signal);
        if (request.signal.aborted) return;
        setCapability(status);
        if (
          open &&
          status.enabled &&
          status.available &&
          !status.authenticated &&
          window.location.protocol === "https:"
        ) {
          await openBrowserSession(request.signal);
          const opened = await readAvailability(request.signal);
          if (request.signal.aborted) return;
          setCapability(opened);
          if (opened.available && !opened.authenticated)
            setBrowserError("The Console could not open an AI Chat session.");
        }
      } catch {
        if (open && !request.signal.aborted)
          setBrowserError("The Console could not open an AI Chat session.");
      }
    }

    void readBrowserStatus();
    return () => request.abort();
  }, [open, refreshKey]);

  useEffect(() => {
    if (!id || !streamID || !browserReady) return;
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
      if (!active() || !id || !streamID) return;
      if (first) setStream("connecting");
      first = false;
      let opened = 0;
      try {
        await readChatEvents(
          id,
          streamID,
          cursor.current,
          request.signal,
          () => {
            if (!active()) return;
            opened = performance.now();
            reopenAttempted.current = false;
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
            if (
              event.kind === "user" &&
              sent &&
              sent.streamID === streamID &&
              event.sequence > sent.after &&
              sent.text === event.text &&
              sent.attachment?.taskId === event.task_id
            ) {
              acceptMessage(sent);
              setRequestError("");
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
          (error.status === 404 || error.status === 409) &&
          !reopenAttempted.current
        ) {
          reopenAttempted.current = true;
          setStream("reconnecting");
          try {
            const next = await reopenChat(id, request.signal);
            if (!active()) return;
            if (next.stream_id !== streamID) {
              resetTimeline(next);
            } else {
              reconnect = setTimeout(() => void follow(), 0);
            }
          } catch (reopenError) {
            if (!active()) return;
            setStream("disconnected");
            setStreamError(description(reopenError));
            if (
              reopenError instanceof ControllerRequestError &&
              (reopenError.status === 401 || reopenError.status === 403)
            ) {
              setRefreshKey((key) => key + 1);
            }
          }
          return;
        }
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
  }, [id, streamID, browserReady, resumeKey, resetTimeline]);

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

  function switchConversation(next?: ChatSession) {
    reopenAttempted.current = false;
    const saved = next ? drafts.current.get(next.id) : undefined;
    if (id && next && id !== next.id) {
      drafts.current.set(id, {
        draft: latestDraft.current,
        pending: messageIntent.current,
      });
    }
    if (next) drafts.current.delete(next.id);
    messageIntent.current = saved?.pending;
    setComposer(saved?.draft ?? { text: "" });
    resetTimeline(next);
  }

  function enable(origin: string) {
    return action("Enabling AI Chat…", `setup:${origin}`, async (key) => {
      const status = await enableOperatorChat(origin, key);
      setCapability(status);
      refreshConnections();
    });
  }

  function connect(id: string, model?: string) {
    return action(
      "Starting chat…",
      `new:${JSON.stringify([id, page, model])}`,
      async (key) => {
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
        const next = await startSession(id, page, key, model);
        // The first model selection binds the unsent draft to its first chat.
        if (session) switchConversation(next);
        else resetTimeline(next);
      },
    );
  }

  function changeAccess(access: ChatAccess) {
    if (!id) return Promise.resolve(false);
    return action(
      "Saving access…",
      `access:${id}:${JSON.stringify(access)}`,
      async (key) => {
        const observedGeneration = generation.current;
        const proposalFloor = cursor.current;
        const next = await saveAccess(id, access, key);
        if (observedGeneration !== generation.current) return;
        if (next.stream_id !== streamID) {
          resetTimeline(next);
          return;
        }
        setSession(next);
        setInvalidatedThrough(proposalFloor);
      },
    );
  }

  async function send(retry = false) {
    if (!id || !streamID || pending.current || waiting || lastActivity === "user") return;
    const text = draft.trim();
    const pendingMessage = messageIntent.current;
    if (retry && !pendingMessage) return;
    if (!retry && !text) return;
    if (
      !retry &&
      pendingMessage &&
      (pendingMessage.text !== text ||
        pendingMessage.attachment?.taskId !== attachment?.taskId)
    ) {
      setRequestError(
        "Retry the previous message before sending a different one.",
      );
      return;
    }

    // Both text and Task identity stay fixed for an uncertain submission.
    const message = pendingMessage ?? {
      text,
      attachment,
      key: newULID(),
      after: cursor.current,
      streamID,
    };
    messageIntent.current = message;
    setWaiting(true);
    await action("Sending…", `message:${message.key}`, async () => {
      const observedGeneration = generation.current;
      try {
        await sendMessage(
          id,
          { text: message.text, task_id: message.attachment?.taskId },
          message.key,
        );
        if (observedGeneration === generation.current) {
          acceptMessage(message);
          // A receipt from before this stream may replay without a new event.
          if (message.streamID !== streamID) setWaiting(false);
        }
      } catch (error) {
        if (messageIntent.current !== message) return;
        if (observedGeneration !== generation.current) throw error;
        setWaiting(false);
        if (error instanceof ControllerRequestError && error.status < 500) {
          messageIntent.current = undefined;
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
        const observedGeneration = generation.current;
        await replyToApproval(id, approvalId, approve, key);
        if (observedGeneration !== generation.current) return;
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
      const observedGeneration = generation.current;
      const proposalFloor = cursor.current;
      await stopChat(id, key);
      if (observedGeneration !== generation.current) return;
      setInvalidatedThrough(proposalFloor);
    });
  }

  function openConversation(target: string) {
    return action("Opening chat…", `open:${target}`, async () => {
      const observedGeneration = generation.current;
      const next = await reopenChat(target);
      if (id === target) {
        if (observedGeneration !== generation.current) return;
        if (next.stream_id !== streamID) resetTimeline(next);
        else if (stream !== "connected") resume();
        return;
      }
      switchConversation(next);
      setResumeKey((key) => key + 1);
    });
  }

  function resume() {
    reopenAttempted.current = false;
    setResumeKey((key) => key + 1);
  }

  function deleteConversation(target = id) {
    if (!target) return Promise.resolve(false);
    return action("Deleting…", `delete:${target}`, async (key) => {
      await deleteChat(target, key);
      drafts.current.delete(target);
      if (target === id) {
        switchConversation();
      }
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

  return {
    capability,
    session,
    entries,
    decisions,
    proposalFloor,
    pendingApproval,
    draft,
    setDraft,
    attachment,
    setAttachment,
    retryPending: Boolean(messageIntent.current && !waiting && !operation),
    retryTaskID: messageIntent.current?.attachment?.taskId,
    operation,
    requestError,
    stream,
    streamError,
    historyGap,
    browserError,
    running: waiting || lastActivity === "user",
    refreshConnections,
    enable,
    resume,
    connect,
    changeAccess,
    send,
    retryMessage: () => send(true),
    decide,
    stop,
    openConversation,
    deleteConversation,
    createConnection,
    disconnect,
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
