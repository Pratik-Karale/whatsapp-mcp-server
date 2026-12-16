/**
 * In-process live event fan-out for local subscription services.
 *
 * This module deliberately has no dependency on WhatsApp/Baileys or the
 * database. It only accepts read-only event records produced by db ingest and
 * writes JSON frames to registered local sockets. Nothing here can perform a
 * WhatsApp write, send a message, or mark anything read.
 */
import type { EventRecord } from "../common/ipcProtocol.js";

export interface Subscriber {
  id: number;
  topics: string[];
  paused: boolean;
  buffer: EventRecord[];
  /** Return false when the transport is backpressured; the hub pauses the subscriber. */
  send: (event: EventRecord) => boolean | void;
  close: (reason?: string) => void;
}

const MAX_BUFFERED_EVENTS = 5000;

/** Whether an event matches one of the subscriber's requested topics. */
export function subscriptionMatches(topics: string[], event: EventRecord): boolean {
  for (const raw of topics) {
    const topic = raw.trim();
    if (!topic) continue;
    if (topic === "lists" && event.kind === "list") return true;
    if (topic === "contacts" && event.kind === "contact") return true;
    if (topic === "groups" && event.kind === "group") return true;
    if (event.topics.includes(topic)) return true;
  }
  return false;
}

export class EventHub {
  private subscribers = new Map<number, Subscriber>();
  private nextSubscriberId = 1;

  register(input: {
    topics: string[];
    paused: boolean;
    send: (event: EventRecord) => boolean | void;
    close: (reason?: string) => void;
  }): Subscriber {
    const sub: Subscriber = {
      id: this.nextSubscriberId++,
      topics: input.topics,
      paused: input.paused,
      buffer: [],
      send: input.send,
      close: input.close,
    };
    this.subscribers.set(sub.id, sub);
    return sub;
  }

  unregister(id: number): void {
    this.subscribers.delete(id);
  }

  private dropSlowConsumer(sub: Subscriber): void {
    this.subscribers.delete(sub.id);
    sub.buffer = [];
    try {
      sub.close("slow_consumer");
    } catch {
      /* ignore socket close errors */
    }
  }

  publish(event: EventRecord): void {
    for (const sub of [...this.subscribers.values()]) {
      if (!subscriptionMatches(sub.topics, event)) continue;
      if (sub.paused) {
        sub.buffer.push(event);
        if (sub.buffer.length > MAX_BUFFERED_EVENTS) this.dropSlowConsumer(sub);
        continue;
      }
      try {
        const ok = sub.send(event);
        if (ok === false) sub.paused = true;
      } catch {
        this.subscribers.delete(sub.id);
        try {
          sub.close("send_failed");
        } catch {
          /* ignore socket close errors */
        }
      }
    }
  }

  /** Flush buffered events after the transport reports it is writable again. */
  drain(id: number): void {
    const sub = this.subscribers.get(id);
    if (!sub || !sub.paused) return;
    const pending = sub.buffer;
    sub.buffer = [];
    for (let i = 0; i < pending.length; i++) {
      try {
        const ok = sub.send(pending[i]);
        if (ok === false) {
          sub.buffer = pending.slice(i + 1);
          // Keep paused; the next transport drain will continue from here.
          return;
        }
      } catch {
        this.subscribers.delete(sub.id);
        try {
          sub.close("send_failed");
        } catch {
          /* ignore socket close errors */
        }
        return;
      }
    }
    sub.paused = false;
  }

  stats(): { subscribers: number; buffered: number } {
    let buffered = 0;
    for (const sub of this.subscribers.values()) buffered += sub.buffer.length;
    return { subscribers: this.subscribers.size, buffered };
  }
}

export const eventHub = new EventHub();

export function publishLiveEvent(event: EventRecord | null | undefined): void {
  if (event) eventHub.publish(event);
}
