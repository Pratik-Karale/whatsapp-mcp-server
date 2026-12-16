/**
 * Local loopback IPC protocol between the MCP stdio shim (client) and the
 * resident daemon (server), over a Unix domain socket.
 *
 * IMPORTANT (safety invariant): the set of method names below is a closed,
 * exhaustive allow-list. Message methods are strictly read-only. The
 * `*_list` / `*_chat_*_list` methods write only WhatsApp Lists (label
 * app-state: list name/color and chat membership), and `save_contact` writes
 * only a WhatsApp contact name (contact app-state) so they stay in sync with
 * the phone. Group/contact reads, event catch-up (`poll_events`), and the
 * long-lived read-only event stream (`subscribe`) never mutate WhatsApp state
 * or mark messages read. There is intentionally no method, parameter, or code
 * path anywhere in this protocol that can send, edit, read-receipt, delete,
 * react to, or otherwise write a WhatsApp message. Do not add one. See
 * README.md "No-send guarantee".
 */

export type IpcMethod =
  | "list_chats"
  | "get_messages"
  | "search_messages"
  | "link_status"
  | "sync_now"
  | "list_lists"
  | "create_list"
  | "update_list"
  | "delete_list"
  | "add_chat_to_list"
  | "remove_chat_from_list"
  | "save_contact"
  | "list_contacts"
  | "get_contact"
  | "list_groups"
  | "get_group"
  | "get_message"
  | "poll_events"
  | "subscribe";

export interface IpcRequest {
  id: string;
  token: string;
  method: IpcMethod;
  params: Record<string, unknown>;
}

export interface IpcSuccessResponse {
  id: string;
  ok: true;
  result: unknown;
}

export interface IpcErrorResponse {
  id: string;
  ok: false;
  error: string;
}

export type IpcResponse = IpcSuccessResponse | IpcErrorResponse;

export type ChatKind = "dm" | "group" | "newsletter";

export interface ChatSummary {
  id: string;
  name: string | null;
  kind: ChatKind;
  isGroup: boolean;
  lastMessageTimestamp: number | null;
}

export type ListAssociationType = "label_jid" | "label_message";

export type EventKind = "list" | "contact" | "group" | "message";

/** A durable or live event delivered to local subscription clients. */
export interface EventRecord {
  seq: number;
  kind: EventKind;
  eventType: string;
  topics: string[];
  ts: number;
  data: unknown;
}

export interface ContactSummary {
  jid: string;
  name: string | null;
  phoneJid: string | null;
  lidJid: string | null;
  jids: string[];
}

export interface GroupParticipantSummary {
  id: string;
  jid: string | null;
  lid: string | null;
  admin: string | null;
  isAdmin: boolean;
  isSuperAdmin: boolean;
}

export interface GroupSummary {
  id: string;
  subject: string | null;
  participants: GroupParticipantSummary[];
  desc: string | null;
  owner: string | null;
  ownerJid: string | null;
  creation: number | null;
  subjectTime: number | null;
  restrict: boolean | null;
  announce: boolean | null;
  linkedParent: string | null;
  isCommunity: boolean;
  isCommunityAnnounce: boolean;
  size: number;
  addressingMode: string | null;
  updatedAt: number;
}

export interface SubscriptionFrame {
  type: "snapshot" | "event" | "caught_up" | "error";
  topic?: string;
  data?: unknown;
  seq?: number;
  cursor?: number;
  kind?: EventKind;
  eventType?: string;
  topics?: string[];
  ts?: number;
  /** True when state-history events older than the retained change_log window were skipped (snapshot is still current). */
  stateHistoryTruncated?: boolean;
  error?: string;
  message?: string;
}

export interface PollEventsResult {
  events: EventRecord[];
  nextCursor: number;
  latestSeq: number;
  hasMore: boolean;
  caughtUp: boolean;
  stateHistoryTruncated: boolean;
}

/**
 * WhatsApp stores personal chat Lists (Unread, Groups, Favorites and custom
 * lists) in the same app-state records as Business labels. `type` is the
 * LabelEditAction.ListType enum value: 5 = CUSTOM, 4 = PREDEFINED, 0/null =
 * legacy label, 1/2/3 etc. = built-in lists.
 */
export const LIST_TYPE_CUSTOM = 5;
export const LIST_TYPE_PREDEFINED = 4;

export interface ChatListSummary {
  id: string;
  name: string;
  color: number | null;
  type: number | null;
  orderIndex: number | null;
  isActive: boolean;
  isImmutable: boolean;
  predefinedId: string | null;
  chatCount: number;
}

export interface SavedContact {
  saved: true;
  chatId: string;
  name: string;
  phoneJid: string | null;
  lidJid: string | null;
  saveOnPrimaryAddressbook: boolean;
}

export interface StoredMessage {
  id: string;
  chatId: string;
  chatName: string | null;
  sender: string | null;
  senderName: string | null;
  fromMe: boolean;
  timestamp: number;
  text: string | null;
  kind?: string | null;
  content?: unknown;
  localSeq?: number | null;
}

export interface LinkStatus {
  connected: boolean;
  state: "connecting" | "open" | "close" | "logged_out" | "unknown";
  qrPending: boolean;
  lastConnectedAt: number | null;
  selfJid: string | null;
}

export interface SyncResult {
  triggered: boolean;
  chatsKnown: number;
  messagesStored: number;
}
