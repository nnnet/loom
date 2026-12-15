import type { MyNamespaceEntry, WhoAmI } from "../api";
import { OP_MIN_ROLE, RANK, type GatedOp, type MinRole } from "./canCall";
import { hasAdminClaim, wieldedRoles } from "./role";
import { needsRole, type NamespaceRole, type NamespaceRoleRead } from "./namespaceRole";

// Apart from canCall.ts and namespaceRole.ts, which the boot chunk holds: in-page controls,
// the assistant's cards and the namespace picker's lazy panel read it, so it stays out of
// the boot chunk.

export const ROLE_LOADING = "Your role on this namespace is still loading.";

/** Before whoami is read, for an op that turns on the token's claim, not a namespace role. */
export const ACCESS_LOADING = "Your access is still loading.";

/** The namespace-gated ops only in-page controls gate: a page's writes, and the reads a page,
 *  a tab or a section makes when it opens (the Review queue's Duplicates, Definitions,
 *  Stewardship, Reports, Curator and Corrections tabs, the Regression suites page, Health's
 *  Namespace tab, the Audit log's Exposure tab, Settings' Webhooks and Structure, the Graph
 *  view's Identity section). Each has the
 *  registry's role (`callReason.test.ts` checks them against
 *  sdk/typescript/src/generated/ops.ts). Here, not in canCall.ts's table, which the boot chunk
 *  holds and no background read needs these from. */
export const PAGE_OP_MIN_ROLE = {
  // The reads a view makes when it opens: the page's own content, or a second read of a
  // memory the caller has already listed. Org-level ops whose gate the client cannot mirror
  // (`namespace.list_mine`, `namespace.browse`) are absent; `code.repos` is not a role gate
  // either (`canCallCodeRepos`).
  "cost.summary": "viewer",
  "erasure.list": "viewer",
  "memory.get": "viewer",
  "memory.bulk_get": "viewer",
  "memory.history": "viewer",
  "memory.changes": "viewer",
  "namespace.history_coverage": "viewer",
  "memory.related": "viewer",
  "memory.lineage": "viewer",
  "memory.provenance": "viewer",
  "memory.search_trace_log": "viewer",
  "conversation.threads": "viewer",
  "conversation.list": "viewer",
  "namespace.get": "viewer",
  "namespace.taxonomy": "viewer",
  "knowledge.list": "viewer",
  // A legal hold's panel and its writes: namespace admins only.
  "knowledge.legal_hold.get": "admin",
  "knowledge.legal_hold.place": "admin",
  "knowledge.legal_hold.update": "admin",
  "knowledge.legal_hold.release": "admin",
  "facts.list": "viewer",
  "run.list": "viewer",
  "run.get": "viewer",
  // The Served revisions section of the memory drawer, a document's preview and a skill's
  // Fetches tab reads when it is opened, and the read its Compare button makes.
  "run.revision_runs": "viewer",
  "run.compare_revisions": "viewer",
  // A repository's Catch up tab, the review brief drawer every PR opens in, and the Why
  // panel under a step of the brief.
  "code.catch_up": "viewer",
  "code.review_brief": "viewer",
  "code.why": "viewer",
  "grants.list": "viewer",
  // The SQL read access line of the namespace settings dialog and of a namespace row's menu.
  "insights.sql_access": "viewer",
  "learnings.list": "viewer",
  "policy.decisions": "viewer",
  "consolidations.list": "viewer",
  "conflicts.allowlist_list": "viewer",
  "memory.proposals": "viewer",
  // The Memories view's "Usage audit" panel offers the button only to a role that reaches
  // `namespace.audit`; the mentor brief reads the ledger for one agent, and a viewer of the
  // namespace may ask.
  "namespace.audit": "viewer",
  "mentor.brief": "viewer",
  // The Assistant page's reads; its fifth, `knowledge.inspect`, is in canCall.ts's table,
  // which the repository card's Check documents reads through `canCallOn`.
  "namespace.inventory": "viewer",
  "memory.inspect": "viewer",
  "namespace.tune": "viewer",
  "namespace.worklist": "viewer",
  // The tune card's tick boxes and "Apply selected".
  "namespace.tune_apply": "writer",
  // The Assistant page's chat: its route admits whom `assistant.ask` admits.
  "assistant.ask": "viewer",
  // The inspector's Rename and Pin; its and the Memories list's Restore, and the Review
  // queue's Auto-resolved Undo.
  "memory.move": "writer",
  "memory.pin": "writer",
  "memory.restore": "writer",
  "memory.unpin": "admin",
  // The inspector's lifecycle actions.
  "memory.lock": "writer",
  "memory.unlock": "admin",
  "memory.reject": "writer",
  "memory.promote": "admin",
  "memory.demote": "admin",
  "memory.redact": "admin",
  "memory.outcome": "writer",
  // The Record conversations switch: writer at the op, whose handler admits an admin, and a
  // writer in their own namespace (the page gates a shared one on admin, `roleReason`).
  "conversation.set_logging": "writer",
  // The task inbox plane: the Tasks view shows each action, unavailable to a role that does
  // not reach it (the handler still authorizes against the inbox's owner namespace).
  "task.get": "viewer",
  "task.list": "viewer",
  "task.history": "viewer",
  "inbox.list": "viewer",
  "inbox.policy_list": "viewer",
  "task.create": "writer",
  "task.accept": "writer",
  "task.defer": "writer",
  "task.block": "writer",
  "task.unblock": "writer",
  "task.resume": "writer",
  "task.wont_do": "writer",
  "task.cancel": "writer",
  "task.reopen": "writer",
  "task.update": "writer",
  "task.reassign": "writer",
  "inbox.register": "admin",
  "inbox.policy_set": "admin",
  // A question's panel: its answer, and the decisions it shows (its own answer, precedents).
  "question.answer": "writer",
  "decision.precedents": "viewer",
  "decision.chain": "viewer",
  // The memory drawer's Confirm and Withdraw my confirmation: which of them the caller may
  // take on a decision is the server's answer (`review_actions`).
  "decision.review": "viewer",
  "inbox.principals": "admin",
  // The Skills page: its list and a skill's own page read on open, and Check a folder
  // stays in view with its reason.
  "skill.list": "viewer",
  "skill.get": "viewer",
  "skill.check": "viewer",
  "skill.usage": "viewer",
  // The Audit log's Exposure tab reads on open; the Agents page's "Forget its memories".
  "memory.exposure_summary": "admin",
  "memory.clear": "admin",
  // Setup's "Never save" panel and the Guardrails page: a pattern's Delete matches.
  "blacklist.sweep": "writer",
  // Settings → Memory's Webhooks section.
  "webhook.list": "admin",
  // A Conversations thread row's Rename.
  "conversation.update": "writer",
  // A run's grade, and a session brief's Delete.
  "run.grade": "writer",
  "session.brief_delete": "writer",
  // Health's Repairs tab shows every role the repairs, unavailable to one below admin.
  "memory.sweep_expired": "admin",
  // Health's User corrections list reads the caller's own on open; a writer dismisses one.
  "memory.user_corrections.list": "viewer",
  "memory.user_corrections.dismiss": "writer",
  // Settings → Structure.
  "memory_schema.list": "viewer",
  "memory_schema.register": "admin",
  "memory_schema.approve": "admin",
  "profile_schema.set": "admin",
  "profile_schema.clear": "admin",
  "namespace.register_ontology": "admin",
  "namespace.register_category": "writer",
  // Settings → Structure's Entity identity panel, the Graph view's Identity section and the
  // memory drawer's entity chip: anyone who reads the namespace reads identity, and a
  // namespace admin records and revokes its decisions.
  "entity.history": "viewer",
  "entity.decide": "admin",
  "conflicts.resolve": "admin",
  "conflicts.allowlist_remove": "admin",
  "learnings.review": "admin",
  "memory.dedup_list": "admin",
  "knowledge.dedup_list": "admin",
  "memory.definitions.list": "admin",
  "curator.status": "admin",
  // The Proposals tab's "Get opinions…".
  "curator.opinions_request": "admin",
  // The settings dialog's Document vector search block reads on open; an admin builds and
  // removes the index from it.
  "knowledge.vector_search_status": "viewer",
  "knowledge.vector_search_set": "admin",
  "memory.set": "writer",
  "memory.update_by_id": "writer",
  // The memory drawer's Apply everywhere, and its Undo.
  "memory.apply_everywhere": "writer",
  // The memory drawer's History: Correct a past period.
  "memory.amend": "writer",
  "memory.delete": "writer",
  // The Memories page's Expire by filter, and its review of a delete or an expiry of the
  // rows ticked on it.
  "memory.apply": "writer",
  "memory.verify": "writer",
  // Every upstream-note settle (the Review queue's Upstream changes tab, the memory drawer's
  // Upstream changes section and its Rests on…), and the counts of what rests on a memory
  // shown before a change.
  "memory.link": "writer",
  "memory.backlinks": "viewer",
  "memory.import_curated": "writer",
  "code.refresh": "writer",
  "policy.set": "admin",
  "policy.delete": "admin",
  "profile.set": "writer",
  "memory.definitions.disputes": "viewer",
  "knowledge.suites.list": "admin",
  // A proposal's review reads its suite checks when it opens.
  "knowledge.suites.results": "admin",
  "knowledge.suites.get": "admin",
  "skill.save": "writer",
  "skill.fork": "writer",
  "skill.delete": "admin",
  // The Review queue's Stewardship tab reads on open; the item dialog reads one target and
  // an admin assigns from it; the review dialog records a writer's review, and files a
  // correction request's words as a report first.
  "stewardship.list": "viewer",
  "stewardship.get": "viewer",
  "stewardship.assign": "admin",
  "stewardship.review": "writer",
  "knowledge.reports.submit": "writer",
  // The Schema check section of a document's preview and of the memory drawer reads when it
  // is opened; a writer runs the check from it, and an admin attaches, changes and detaches it.
  // The Review queue's Schema checks tab reads the list on open, and an admin detaches a
  // check whose target is gone from it.
  "knowledge.schema_checks.get": "viewer",
  "knowledge.schema_checks.list": "viewer",
  "knowledge.schema_checks.run": "writer",
  "knowledge.schema_checks.set": "admin",
  // The Review queue's Reports tab reads the list on open and one report when it is opened.
  // An administrator acts on the opened report, which also tells the tab which caller reads
  // only the reports they filed; its reporter adds evidence to it.
  "knowledge.reports.list": "viewer",
  "knowledge.reports.get": "viewer",
  "knowledge.reports.update": "admin",
  "knowledge.reports.evidence": "writer",
  // The Review queue's Corrections tab reads the list on open and one correction when it is
  // opened; its opener or an administrator cancels an open one.
  "knowledge.corrections.list": "writer",
  "knowledge.corrections.get": "writer",
  "knowledge.corrections.cancel": "writer",
  // The Copy rules page reads on open. A writer saves a rule and deletes their own; the
  // server also lets an admin delete any rule. A writer previews a rule, and the server
  // lets only its owner run it.
  "memory.copy_rule.list": "viewer",
  "memory.copy_rule.set": "writer",
  "memory.copy_rule.delete": "writer",
  "memory.copy_rule.run": "writer",
  // A source's details and a document's row in the Library exclude a document of a source
  // and let one back in. The server also asks for the source's manager: the subject that
  // assigned an assigned source or a platform admin, a namespace administrator for a
  // source added with a shared credential.
  "knowledge.source.exclude": "writer",
  // Add a source's worker-subject choice and a row's Edit assignment review an assignment
  // and save it. The server also refuses the caller's own subject as the worker subject.
  "knowledge.source.worker_assign": "admin",
  "knowledge.source.worker_assign_preview": "admin",
} as const satisfies Record<string, MinRole>;

/** A namespace-gated op a control can be gated on: canCall.ts's table, or the page's own. */
export type GatedNamespaceOp = GatedOp | keyof typeof PAGE_OP_MIN_ROLE;

function minOf(op: GatedNamespaceOp): MinRole {
  return op in PAGE_OP_MIN_ROLE
    ? PAGE_OP_MIN_ROLE[op as keyof typeof PAGE_OP_MIN_ROLE]
    : OP_MIN_ROLE[op as GatedOp].min;
}

/** `canCall` for a control that needs `min`: an admin claim, or a known role reaching it. */
function allows(min: MinRole, role: NamespaceRole | null, whoami: WhoAmI | null): boolean {
  if (hasAdminClaim(whoami)) return true;
  return role !== null && RANK[role] >= RANK[min];
}

/** The loading line, named by `name` where it is not the namespace (a repository's label). */
export function loadingLine(name: string, namespace: string): string {
  return name === namespace ? ROLE_LOADING : `Your role on ${name} is still loading.`;
}

/** Why grants that are not read yet say nothing: still loading, or list_mine failed. */
export function unreadLine(loading: boolean, namespace: string): string {
  return loading ? ROLE_LOADING : `Couldn't check your access to ${namespace}.`;
}

export const serverDecides = (namespace: string) =>
  `The server decides this token's access to ${namespace}; it does not show here.`;

/** A signed-in token with no flat roles: one scoped per namespace (`ns_roles`), which whoami
 *  does not carry. */
export function rolesUnseen(whoami: WhoAmI | null): boolean {
  return !!whoami?.authenticated && (whoami.roles ?? []).length === 0;
}

/** Whether a scoped token's role on `namespace` is the server's to read: the subject holds no
 *  direct grant row there (none, a claim-only `jwt` row, or one inherited through a creator).
 *  Where it holds one, the server caps the token's own role at it (`claim_cap`,
 *  `_scoped_role`), so that row's role is the most the token has. `direct` says whether the
 *  caller holds one, for a list other than list_mine's. */
export function scopedUnseen(whoami: WhoAmI | null, direct: boolean): boolean {
  return rolesUnseen(whoami) && !direct;
}

/** The caller holds a direct grant row on `namespace` in list_mine's rows. */
export function holdsDirectRow(rows: MyNamespaceEntry[] | null, namespace: string): boolean {
  const row = rows?.find((m) => m.namespace === namespace);
  return !!row && row.role !== "jwt" && !row.inherited;
}

/** The token claims `*` without naming `namespace`. */
function starOnly(whoami: WhoAmI, namespace: string): boolean {
  const named = whoami.namespaces ?? [];
  return named.includes("*") && !named.includes(namespace);
}

/** The token claims `*` without naming `namespace`, with a flat role reaching `min`.
 *  `claim_cap` caps only a named namespace, so a grant row never lowers this claim;
 *  `ns_write` and a delegated creator grant may, unseen here. */
function starReaches(whoami: WhoAmI, namespace: string, min: NamespaceRole): boolean {
  if (!starOnly(whoami, namespace)) return false;
  const roles = wieldedRoles(whoami).map((r) => r.toLowerCase());
  return roles.some((r) => r in RANK && RANK[r as NamespaceRole] >= RANK[min]);
}

/**
 * Why the caller's role on `namespace` is not known, or null when it is: list_mine is still
 * being read (or whoami is), the caller's request to join waits for an admin, list_mine
 * could not be read, or the server decides: a `*` claim that does not name it (list_mine
 * answers no row for one) or a token scoped per namespace with no direct grant row there
 * (`scopedUnseen`). A null role with list_mine read, flat roles on the token and none of
 * these is no grant at all. `name` is what the lines call it (a repository's label), and
 * `approver` who approves a request to join it (a repository's maintainer).
 */
export function roleGap(
  read: NamespaceRoleRead,
  whoami: WhoAmI | null,
  namespace: string,
  name: string = namespace,
  approver = "an admin",
): string | null {
  if (read.role !== null) return null;
  if (read.loading || !whoami) return loadingLine(name, namespace);
  if (read.rows?.some((m) => m.namespace === namespace && m.status === "pending"))
    return `Your request to join ${name} is waiting for ${approver}.`;
  if (read.rows === null) return unreadLine(false, name);
  if (starOnly(whoami, namespace) || scopedUnseen(whoami, holdsDirectRow(read.rows, namespace)))
    return serverDecides(name);
  return null;
}

/** Why the caller may not manage `name` once its grants are read and show it no admin: the
 *  server decides for a scoped token with no direct grant row there (`direct`), else the role
 *  managing takes. The members dialog, the namespace picker's Invite, the settings dialog and a
 *  repository's Access tab say it. */
export function manageLine(whoami: WhoAmI | null, direct: boolean, isCode: boolean, name: string): string {
  if (scopedUnseen(whoami, direct)) return serverDecides(name);
  return isCode ? needsMaintainer(name) : needsRole("admin", name);
}

/** `needsRole("admin")` for a repository, by its name: its admins are its maintainers, and a
 *  repository has no writer role, so maintainer is also what its WRITER ops need. */
export function needsMaintainer(repository: string): string {
  return `Needs maintainer on ${repository}. A maintainer of it can grant that.`;
}

/**
 * Why the caller cannot call a namespace-gated `op` on `namespace`, or null when `canCall`
 * allows it: the reason an in-page control shows through `ui/Unavailable` instead of
 * disappearing. A role not known yet says why (`roleGap`); a known role, or none at all once
 * list_mine is read, says the role the op needs (`needsRole`), except where the server
 * decides: a `*` claim whose flat role reaches it over a lower grant row (a grant row never
 * caps a `*` claim), or a token scoped per namespace with no direct grant row there. A direct
 * row caps a scoped token, so its role keeps "Needs". `repository`, a repository's label,
 * names it in the lines, whose "Needs" and join approver are then its maintainer.
 */
export function callReason(
  op: GatedNamespaceOp,
  read: NamespaceRoleRead,
  whoami: WhoAmI | null,
  namespace: string,
  repository?: string,
): string | null {
  return roleReason(minOf(op), read, whoami, namespace, repository);
}

/**
 * `callReason` for a control that needs `min` on `namespace`, where that is more than its
 * op's gate asks: the handler decides the rest (the Record conversations switch of a
 * namespace that is not the caller's own needs admin, though its op admits a writer).
 */
export function roleReason(
  min: MinRole,
  read: NamespaceRoleRead,
  whoami: WhoAmI | null,
  namespace: string,
  repository?: string,
): string | null {
  if (allows(min, read.role, whoami)) return null;
  const name = repository ?? namespace;
  const gap = roleGap(read, whoami, namespace, name, repository ? "a maintainer" : undefined);
  if (gap) return gap;
  const needs = needsRoleLine(min, read, whoami, namespace);
  if (needs) return repository ? needsMaintainer(repository) : needs;
  return serverDecides(name);
}

/**
 * `callReason`'s "Needs" line alone: the reason when the caller's role is known to fall short
 * of `op`, and null when `canCall` allows it, the role is not known yet, or the server decides.
 * For a control that stays usable unless the dashboard is sure the server would refuse it.
 */
export function needsLine(
  op: GatedNamespaceOp,
  read: NamespaceRoleRead,
  whoami: WhoAmI | null,
  namespace: string,
): string | null {
  return needsRoleLine(minOf(op), read, whoami, namespace);
}

function needsRoleLine(min: MinRole, read: NamespaceRoleRead, whoami: WhoAmI | null, namespace: string): string | null {
  if (allows(min, read.role, whoami) || roleGap(read, whoami, namespace)) return null;
  if (whoami && (starReaches(whoami, namespace, min) || scopedUnseen(whoami, holdsDirectRow(read.rows, namespace))))
    return null;
  return needsRole(min, namespace);
}

/** A member of a repository's namespace (a live grant on a `code` row): the server admits its
 *  memory.set and its memory.delete of its own rows there (`server/code/app/member_writes.py`),
 *  whatever the role, so those are left to the server. */
export function codeMember(read: NamespaceRoleRead, namespace: string): boolean {
  // A claim-only row (`jwt`) is no grant: the member rule wants a live one.
  return !!read.rows?.some(
    (m) => m.namespace === namespace && m.kind === "code" && m.status !== "pending" && m.role !== "jwt",
  );
}
