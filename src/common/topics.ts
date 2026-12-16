/**
 * Subscription topic names, validation, and scope mapping.
 *
 * Topics are read-only views over local SQLite mirrors / the read-only message
 * feed. Nothing in this module grants or performs any WhatsApp write.
 */
export const ALL_SCOPES = [
  "lists:read",
  "contacts:read",
  "groups:read",
  "messages:read",
] as const;

export type Scope = (typeof ALL_SCOPES)[number];

export function isScope(value: unknown): value is Scope {
  return typeof value === "string" && (ALL_SCOPES as readonly string[]).includes(value);
}

/** Exact subscription topic accepted by `subscribe` / `poll_events`. */
export function isValidSubscriptionTopic(topic: string): boolean {
  return (
    topic === "lists" ||
    topic === "contacts" ||
    topic === "groups" ||
    /^list:[^:\s]+$/.test(topic) ||
    /^contact:[^:\s]+$/.test(topic) ||
    /^group:[^:\s]+$/.test(topic) ||
    /^group:[^:\s]+:messages$/.test(topic) ||
    /^contact:[^:\s]+:messages$/.test(topic)
  );
}

/** Topic is a live message stream topic (replayed from messages.local_seq). */
export function isMessageTopic(topic: string): boolean {
  return /^(?:group|contact):[^:\s]+:messages$/.test(topic);
}

/** Required read scope for a subscription topic. */
export function scopeForTopic(topic: string): Scope {
  if (isMessageTopic(topic)) return "messages:read";
  if (topic === "lists" || topic.startsWith("list:")) return "lists:read";
  if (topic === "contacts" || topic.startsWith("contact:")) return "contacts:read";
  return "groups:read";
}

/**
 * Topic allow-list patterns stored on an app token. `*` matches any run of
 * characters (including colons); everything else is literal.
 */
export function isValidTopicPattern(pattern: string): boolean {
  if (typeof pattern !== "string") return false;
  const p = pattern.trim();
  if (!p || p.length > 256 || p !== pattern) return false;
  return /^[A-Za-z0-9_@.:*\-]+$/.test(p);
}

export function topicMatchesPattern(topic: string, pattern: string): boolean {
  const escaped = pattern
    .split("*")
    .map((part) => part.replace(/[.*+?^${}()|[\]\\]/g, "\\$&"))
    .join(".*");
  return new RegExp(`^${escaped}$`).test(topic);
}

/** Topic-level authorization for a principal (master or scoped app token). */
export function topicAllowedForPrincipal(
  principal: { scopes: string[]; allowedTopics: string[] | null; master: boolean },
  topic: string
): boolean {
  if (principal.master) return true;
  if (!principal.scopes.includes(scopeForTopic(topic))) return false;
  if (principal.allowedTopics && principal.allowedTopics.length > 0) {
    return principal.allowedTopics.some((pattern) => topicMatchesPattern(topic, pattern));
  }
  return true;
}
