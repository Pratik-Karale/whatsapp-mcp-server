/**
 * Read-only local event subscriptions + cursor catch-up.
 *
 * Transport: newline-delimited JSON over the daemon's Unix domain socket
 * (same socket + token as the request/response RPC). A connection that sends
 * `subscribe` becomes a long-lived stream of snapshot / event / caught_up
 * frames. Replay reads SQLite only; delivery never touches WhatsApp and never
 * marks messages read.
 */
import type net from "node:net";
import type {
  EventRecord,
  PollEventsResult,
  SubscriptionFrame,
} from "../common/ipcProtocol.js";
import {
  isMessageTopic,
  isValidSubscriptionTopic,
} from "../common/topics.js";
import {
  getSnapshotsForTopics,
  latestSeq,
  listEntityEventsSince,
  listMessageEventsSince,
  messageChatIdsForTopics,
  stateLogFloor,
} from "./db.js";
import { canUseTopic, type Principal } from "./auth.js";
import { eventHub, subscriptionMatches } from "./eventHub.js";
import type { Subscriber } from "./eventHub.js";

export interface SubscribeOptions {
  socket: net.Socket;
  requestId: string;
  topics: string[];
  since?: number;
  principal: Principal;
}

export function parseTopics(raw: unknown): string[] {
  if (!Array.isArray(raw) || raw.length === 0) {
    throw new Error("topics (non-empty array of strings) is required");
  }
  if (raw.length > 200) throw new Error("too many topics (maximum 200)");
  const topics: string[] = [];
  for (const value of raw) {
    if (typeof value !== "string" || !value.trim()) {
      throw new Error("topics must contain non-empty strings");
    }
    const topic = value.trim();
    if (!isValidSubscriptionTopic(topic)) {
      throw new Error(`Unsupported topic: ${topic}`);
    }
    if (!topics.includes(topic)) topics.push(topic);
  }
  return topics;
}

export function parseSince(raw: unknown): number | undefined {
  if (raw === undefined || raw === null) return undefined;
  if (typeof raw !== "number" || !Number.isInteger(raw) || raw < 0) {
    throw new Error("since must be a non-negative integer sequence cursor");
  }
  return raw;
}

function frameForEvent(event: EventRecord): SubscriptionFrame {
  return {
    type: "event",
    seq: event.seq,
    kind: event.kind,
    eventType: event.eventType,
    topics: event.topics,
    ts: event.ts,
    data: event.data,
  };
}

function safeWrite(socket: net.Socket, payload: string): boolean {
  if (socket.destroyed || !socket.writable) return false;
  try {
    return socket.write(payload);
  } catch {
    return false;
  }
}

function waitForDrain(socket: net.Socket, isClosed: () => boolean): Promise<void> {
  if (socket.destroyed || isClosed()) return Promise.resolve();
  return new Promise((resolve) => {
    const done = () => {
      socket.off("drain", done);
      socket.off("close", done);
      socket.off("error", done);
      resolve();
    };
    socket.once("drain", done);
    socket.once("close", done);
    socket.once("error", done);
  });
}

function replayEvents(topics: string[], since: number, maxSeq: number): EventRecord[] {
  const state = listEntityEventsSince(since).filter(
    (e) => e.seq <= maxSeq && subscriptionMatches(topics, e)
  );
  const chatIds = messageChatIdsForTopics(topics);
  const messages = listMessageEventsSince(chatIds, since).filter((e) => e.seq <= maxSeq);
  return [...state, ...messages].sort((a, b) => a.seq - b.seq);
}

/**
 * Turn the socket into a subscription stream. Sends an IPC success ack for
 * the subscribe request, then snapshot/backlog/caught_up frames, then live
 * events. Registration happens before snapshots/HWM so nothing published
 * during snapshot/replay can fall between backlog and live delivery.
 */
export async function startSubscription(options: SubscribeOptions): Promise<void> {
  const { socket, requestId, topics, since, principal } = options;
  for (const topic of topics) {
    if (!canUseTopic(principal, topic)) {
      throw new Error(`forbidden topic: ${topic}`);
    }
  }

  const sendFrame = (frame: SubscriptionFrame): boolean =>
    safeWrite(socket, JSON.stringify(frame) + "\n");

  const ack = {
    id: requestId,
    ok: true,
    result: {
      subscribed: true,
      topics,
      since: since ?? null,
    },
  };
  if (!safeWrite(socket, JSON.stringify(ack) + "\n")) return;

  let subscriber: Subscriber | null = null;
  let closed = false;
  let readyForLive = false;
  const cleanup = () => {
    if (closed) return;
    closed = true;
    readyForLive = false;
    if (subscriber) eventHub.unregister(subscriber.id);
    socket.off("drain", onDrain);
  };
  const onDrain = () => {
    if (readyForLive && !closed && subscriber) eventHub.drain(subscriber.id);
  };
  socket.on("drain", onDrain);
  socket.once("close", cleanup);
  socket.once("error", cleanup);

  subscriber = eventHub.register({
    topics,
    paused: true,
    send: (event) => sendFrame(frameForEvent(event)),
    close: (reason) => {
      if (!socket.destroyed) {
        sendFrame({ type: "error", error: reason ?? "subscription_closed" });
        socket.end();
      }
      cleanup();
    },
  });
  const sub = subscriber;

  try {
    // Synchronous from here through snapshot + HWM: no event-loop turn can
    // interleave. HWM is captured first; events published after registration
    // are buffered and either replayed (if <= HWM) or flushed as live.
    const highWaterMark = latestSeq();
    const floor = stateLogFloor();
    const stateTopics = topics.some((t) => !isMessageTopic(t));
    const stateHistoryTruncated =
      since !== undefined && stateTopics && since < floor;
    const snapshots = getSnapshotsForTopics(topics);

    for (const snap of snapshots) {
      if (closed || socket.destroyed) return;
      if (!sendFrame({ type: "snapshot", topic: snap.topic, data: snap.data })) {
        await waitForDrain(socket, () => closed);
      }
    }

    // A cursor beyond our latest seq is invalid (e.g. database was reset):
    // treat it like a fresh subscriber so the client resets to snapshot+live.
    const effectiveSince =
      since !== undefined && since <= highWaterMark ? since : undefined;
    const replaySince = effectiveSince ?? highWaterMark;
    if (replaySince < highWaterMark && !closed) {
      const backlog = replayEvents(topics, replaySince, highWaterMark);
      for (const event of backlog) {
        if (closed || socket.destroyed) return;
        if (!sendFrame(frameForEvent(event))) {
          await waitForDrain(socket, () => closed);
        }
      }
    }

    if (closed || socket.destroyed) return;
    sendFrame({
      type: "caught_up",
      seq: highWaterMark,
      cursor: highWaterMark,
      ...(stateHistoryTruncated ? { stateHistoryTruncated: true } : {}),
    });

    readyForLive = true;
    if (!closed) {
      const pending = sub.buffer.filter((e) => e.seq > highWaterMark);
      sub.buffer = [];
      let backpressured = false;
      for (let i = 0; i < pending.length; i++) {
        const ok = sub.send(pending[i]);
        if (ok === false) {
          sub.buffer = pending.slice(i + 1);
          backpressured = true;
          break;
        }
      }
      if (!backpressured) sub.paused = false;
    }
  } catch (err) {
    if (!closed) {
      sendFrame({
        type: "error",
        error: err instanceof Error ? err.message : String(err),
      });
      cleanup();
      socket.end();
    }
  }
}

export function pollEvents(params: {
  topics: string[];
  since: number;
  limit?: number;
  principal: Principal;
}): PollEventsResult {
  const { topics, since, principal } = params;
  for (const topic of topics) {
    if (!canUseTopic(principal, topic)) {
      throw new Error(`forbidden topic: ${topic}`);
    }
  }
  const limit = Math.min(Math.max(params.limit ?? 100, 1), 500);
  const state = listEntityEventsSince(since).filter((e) => subscriptionMatches(topics, e));
  const chatIds = messageChatIdsForTopics(topics);
  const messages = listMessageEventsSince(chatIds, since, limit + 1);
  const merged = [...state, ...messages].sort((a, b) => a.seq - b.seq);
  const events = merged.slice(0, limit);
  const latest = latestSeq();
  const hasMore = merged.length > limit;
  const nextCursor = hasMore
    ? events[events.length - 1].seq
    : Math.max(latest, events.length ? events[events.length - 1].seq : since);
  const stateTopics = topics.some((t) => !isMessageTopic(t));
  const stateHistoryTruncated = stateTopics && since < stateLogFloor();
  return {
    events,
    nextCursor,
    latestSeq: latest,
    hasMore,
    caughtUp: nextCursor >= latest,
    stateHistoryTruncated,
  };
}
