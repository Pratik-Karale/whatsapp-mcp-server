/**
 * Local loopback IPC protocol between the MCP stdio shim (client) and the
 * resident daemon (server), over a Unix domain socket.
 *
 * IMPORTANT (safety invariant): the set of method names below is a closed,
 * exhaustive allow-list. Message methods are strictly read-only. The
 * `*_list` / `*_chat_*_list` methods write only WhatsApp Lists (label
 * app-state: list name/color and chat membership), and `save_contact` writes
 * only a WhatsApp contact name (contact app-state) so they stay in sync with
 * the phone. There is intentionally no method, parameter, or code path
 * anywhere in this protocol that can send, edit, delete, react to, or
 * otherwise write a WhatsApp message. Do not add one. See README.md
 * "No-send guarantee".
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
  | "save_contact";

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
