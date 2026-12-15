/**
 * How a grant's subject is read: whose it is, and what it is called on screen. The gate
 * matches a subject whatever its case (server/identity/store/grants.py `stored_spellings`), so
 * these do too.
 */
import type { GrantEntry } from "../api";

/** Service-account subjects are minted as `sa:<client>-<6 hex>` (see
 *  server/identity/app/me_service_accounts.py). Nobody should read that string on a card:
 *  `sa:reporter-a1b2c3` → "Reporter bot". Human subjects (emails, the self-signup
 *  `personal-*` form) come back unchanged. */
export function isServiceSubject(subject: string | null | undefined): boolean {
  return !!subject && subject.startsWith("sa:");
}

export function displaySubject(subject: string | null | undefined): string {
  if (!subject) return "—";
  if (!isServiceSubject(subject)) return subject;
  const name = subject.slice("sa:".length).replace(/-[0-9a-f]{6,}$/i, "");
  const words = name
    .split(/[-_]+/)
    .filter(Boolean)
    .map((w) => w.charAt(0).toUpperCase() + w.slice(1));
  return words.length ? `${words.join(" ")} bot` : "Service account";
}

/** The name an actor label shows (`human:<subject>`, `process:<name>`, or `agent` when the
 *  label is empty): its subject, as `displaySubject` shows it. */
export function actorName(actor: string, agent = ""): string {
  const a = actor || agent;
  return displaySubject(a.replace(/^(human|process):/, ""));
}

/** A grant's spellings, lowered: its subject and the others folded onto it (`also`). */
export function grantSpellings(r: Pick<GrantEntry, "subject" | "also">): string[] {
  return [r.subject, ...(r.also ?? [])].map((s) => s.toLowerCase());
}

/** Whether a grant names one of `me` (the person's spellings), in any case. */
export function namesMe(r: Pick<GrantEntry, "subject" | "also">, me: Iterable<string>): boolean {
  const mine = new Set([...me].filter(Boolean).map((s) => s.toLowerCase()));
  return grantSpellings(r).some((s) => mine.has(s));
}

/** The person's spellings: `subject` (whoami's), and every spelling of a grant among `rows`
 *  that names it, so a grant held under only one of their other spellings is theirs too. */
export function mySpellings(subject: string, rows: Iterable<Pick<GrantEntry, "subject" | "also">>): string[] {
  if (!subject) return [];
  const out = new Set([subject.toLowerCase()]);
  for (const r of rows) if (namesMe(r, [subject])) for (const s of grantSpellings(r)) out.add(s);
  return [...out];
}

/** A subject as a person reads it: a group, an agent (a service account is one), an end
 *  user by their id ("user bob", apart from a login "bob"), the whole org, else the subject
 *  itself. */
export function subjectLabel(subject: string, org = ""): string {
  if (subject === "everyone") return org ? `Everyone in ${org}` : "Everyone";
  if (subject.startsWith("group:")) return `group ${subject.slice(6)}`;
  if (subject.startsWith("agent:")) return `agent ${subject.slice(6)}`;
  if (isServiceSubject(subject)) return displaySubject(subject);
  if (subject.startsWith("user:")) return `user ${subject.slice(5)}`;
  return subject;
}

/** An agent's subject: one an end-user token signs in, or a service account. */
export function isAgentSubject(subject: string): boolean {
  return subject.startsWith("agent:") || isServiceSubject(subject);
}
