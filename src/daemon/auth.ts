/**
 * Local IPC authorization for the master token and read-only app tokens.
 *
 * App tokens can only use read methods/topics covered by their scopes (and
 * optional topic allow-list). They can never call List/contact writes or any
 * other mutating RPC. Topic-level checks live in common/topics.ts.
 */
import crypto from "node:crypto";
import type { IpcMethod } from "../common/ipcProtocol.js";
import { topicAllowedForPrincipal, type Scope } from "../common/topics.js";
import { findActiveAppTokenByHash, type AppTokenPrincipal } from "./db.js";

export type Principal = AppTokenPrincipal;

const EMPTY_PRINCIPAL: Principal = {
  master: false,
  appId: null,
  label: "anonymous",
  scopes: [],
  allowedTopics: [],
};

export function authenticateToken(rawToken: unknown, masterToken: string): Principal | null {
  if (typeof rawToken !== "string" || !rawToken) return null;
  const a = Buffer.from(rawToken);
  const b = Buffer.from(masterToken);
  if (a.length === b.length && crypto.timingSafeEqual(a, b)) {
    return { ...EMPTY_PRINCIPAL, master: true, label: "master" };
  }
  const hash = crypto.createHash("sha256").update(rawToken).digest("hex");
  return findActiveAppTokenByHash(hash);
}

export function canCallMethod(principal: Principal, method: IpcMethod): boolean {
  if (principal.master) return true;
  switch (method) {
    case "list_chats":
    case "get_messages":
    case "search_messages":
    case "get_message":
      return principal.scopes.includes("messages:read");
    case "list_lists":
      return principal.scopes.includes("lists:read");
    case "list_contacts":
    case "get_contact":
      return principal.scopes.includes("contacts:read");
    case "list_groups":
    case "get_group":
      return principal.scopes.includes("groups:read");
    // Topic-scoped methods validate every requested topic separately.
    case "poll_events":
    case "subscribe":
      return true;
    // link_status / sync_now / all write RPCs are master-only.
    default:
      return false;
  }
}

export function canUseTopic(principal: Principal, topic: string): boolean {
  return topicAllowedForPrincipal(principal, topic);
}

export function canReadListScopedChats(principal: Principal): boolean {
  return principal.master || principal.scopes.includes("lists:read");
}

export function hasScope(principal: Principal, scope: Scope): boolean {
  return principal.master || principal.scopes.includes(scope);
}
