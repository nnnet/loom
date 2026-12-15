import { afterEach, describe, expect, it, vi } from "vitest";
import { countReviewDrafts } from "./reviewDraftCounts";
import {
  decideSkill,
  deleteSkill,
  draftSkillFromMemories,
  evidencePosition,
  forkSkill,
  getLatestSkill,
  getSkill,
  heldRevisions,
  listSkillDrafts,
  listSkills,
  saveSkill,
  type SkillDetail,
} from "./skills";

// The skills client's requests: what the list read asks for, how the latest revision of a
// namespace's skill is found, and what a save, a fork, a delete and a decision send.

function stubFetch(...bodies: unknown[]) {
  const fetchMock = vi.fn(async (_url: string, _init?: RequestInit) => new Response("{}", { status: 200 }));
  for (const body of bodies) fetchMock.mockResolvedValueOnce(new Response(JSON.stringify(body), { status: 200 }));
  vi.stubGlobal("fetch", fetchMock);
  return fetchMock;
}

const sent = (fetchMock: ReturnType<typeof stubFetch>, call = 0) =>
  JSON.parse(String(fetchMock.mock.calls[call][1]?.body)) as Record<string, unknown>;

function detail(over: Partial<SkillDetail>): SkillDetail {
  return {
    found: true,
    namespace: "team",
    name: "deploy-notes",
    kind: "team",
    description: "",
    notice: "",
    content: "",
    files: [],
    ...over,
  };
}

const act = (name: string, revision: number) => ({
  act: name,
  revision,
  actor: "human:alice",
  at: "2026-01-02 03:04:05",
});

afterEach(() => {
  vi.unstubAllGlobals();
});

describe("listSkills", () => {
  // Fails if the read keeps the op's default state: a skill with nothing published, which
  // is every new draft, would be missing from the list its author returns to.
  it("asks for every kind and state of the caller's namespaces by default", async () => {
    const row = { namespace: "", name: "loom", kind: "builtin", description: "What Loom can do for a task." };
    const fetchMock = stubFetch({ skills: [row], total: 1, next_cursor: "" });
    const found = await listSkills({ org: "acme", namespace: "team" });
    expect(found).toEqual({ skills: [row], total: 1, next_cursor: "" });
    expect(String(fetchMock.mock.calls[0][0])).toMatch(/\/v1\/skill\.list$/);
    expect(sent(fetchMock)).toMatchObject({
      org: "acme",
      namespace: "team",
      namespace_scope: "all_mine",
      kind: "all",
      state: "all",
      open_draft_only: false,
      query: "",
    });
  });

  // Fails if a filter is applied in the browser instead of sent: it would cover the rows of
  // one page, not what the server holds.
  it("sends the filters with the read", async () => {
    const fetchMock = stubFetch({ skills: [], total: 0, next_cursor: "" });
    await listSkills(
      { org: "acme", namespace: "team" },
      { kind: "builtin", query: "loom", scope: "this", state: "unpublished", openDraftOnly: true },
    );
    expect(sent(fetchMock)).toMatchObject({
      namespace_scope: "this",
      kind: "builtin",
      state: "unpublished",
      open_draft_only: true,
      query: "loom",
    });
  });

  // Fails if the next page is asked without the cursor the page before answered, if the
  // cursor drops a filter, or if a cursor or a page size is sent with the first read: the
  // server's first page would not answer.
  it("sends the cursor of the page before", async () => {
    const fetchMock = stubFetch({ skills: [], total: 0, next_cursor: "" }, { skills: [], total: 0, next_cursor: "" });
    await listSkills({ org: "acme", namespace: "team" }, { query: "loom", state: "published" });
    expect(sent(fetchMock, 0)).not.toHaveProperty("cursor");
    expect(sent(fetchMock, 0)).not.toHaveProperty("limit");
    await listSkills({ org: "acme", namespace: "team" }, { query: "loom", state: "published", cursor: "after-b" });
    expect(sent(fetchMock, 1)).toMatchObject({ cursor: "after-b", query: "loom", state: "published" });
    expect(sent(fetchMock, 1)).not.toHaveProperty("limit");
  });
});

describe("the drafts that wait in a namespace", () => {
  it("lists only skill drafts waiting in this namespace", async () => {
    const fetchMock = stubFetch({ skills: [], total: 4, next_cursor: "" });
    await listSkillDrafts({ org: "acme", namespace: "team" });
    expect(sent(fetchMock)).toMatchObject({
      org: "acme",
      namespace: "team",
      namespace_scope: "this",
      kind: "team",
      state: "all",
      open_draft_only: true,
    });
    expect(sent(fetchMock)).not.toHaveProperty("count_only");
    expect(sent(fetchMock)).not.toHaveProperty("cursor");
  });

  it("counts both draft kinds in one request without listing rows", async () => {
    const fetchMock = stubFetch({
      kinds: [
        { kind: "skill_draft", total: 4 },
        { kind: "document_draft", total: 2 },
      ],
    });
    const id = { org: "acme", namespace: "team" };
    expect(await countReviewDrafts(id, { skills: true, documents: true })).toEqual({
      skillDrafts: 4,
      documentDrafts: 2,
    });
    expect(fetchMock).toHaveBeenCalledTimes(1);
    expect(fetchMock.mock.calls[0][0]).toBe("/v1/namespace.worklist");
    expect(sent(fetchMock)).toMatchObject({
      ...id,
      kinds: ["skill_draft", "document_draft"],
      count_only: true,
    });
  });

  it.each(["PROJECTION_BEHIND", "POSTGRES_UNAVAILABLE"])("keeps the skill count on %s", async (code) => {
    const id = { org: "acme", namespace: "team" };
    const fetchMock = stubFetch();
    fetchMock
      .mockResolvedValueOnce(Response.json({ detail: { code } }, { status: 503 }))
      .mockResolvedValueOnce(Response.json({ total: 4 }));
    expect(await countReviewDrafts(id, { skills: true, documents: true })).toEqual({
      skillDrafts: 4,
      documentDrafts: null,
    });
    expect(fetchMock).toHaveBeenCalledTimes(2);
    expect(fetchMock.mock.calls[1][0]).toBe("/v1/skill.list");
    expect(sent(fetchMock, 1)).toEqual({
      ...id,
      consumer: "loom-ui",
      namespace_scope: "this",
      kind: "team",
      state: "all",
      open_draft_only: true,
      count_only: true,
    });
  });

  it.each([
    [503, "PROJECTION_BEHIND", false],
    [403, "AUTH_INSUFFICIENT", true],
    [503, "OVERLOADED", true],
  ] as const)(
    "does not fetch a skill count after worklist error %s %s with skills=%s",
    async (status, code, skills) => {
      const fetchMock = stubFetch();
      fetchMock.mockResolvedValueOnce(Response.json({ detail: { code } }, { status }));
      await expect(
        countReviewDrafts({ org: "acme", namespace: "team" }, { skills, documents: true }),
      ).rejects.toMatchObject({ code });
      expect(fetchMock).toHaveBeenCalledTimes(1);
    },
  );

  // Fails if the next page is asked without the cursor the previous one answered.
  it("sends the cursor of the page before", async () => {
    const fetchMock = stubFetch({ skills: [], total: 0, next_cursor: "" });
    await listSkillDrafts({ org: "acme", namespace: "team" }, { cursor: "after-b" });
    expect(sent(fetchMock)).toMatchObject({ cursor: "after-b", open_draft_only: true });
  });

  it("keeps an omitted count unknown alongside a returned zero", async () => {
    const id = { org: "acme", namespace: "team" };
    const fetchMock = stubFetch({ kinds: [{ kind: "document_draft", total: 0 }] });
    expect(await countReviewDrafts(id, { skills: true, documents: true })).toEqual({
      skillDrafts: null,
      documentDrafts: 0,
    });
    fetchMock.mockResolvedValueOnce(new Response("{}", { status: 200 }));
    expect(await countReviewDrafts(id, { skills: false, documents: true })).toEqual({
      skillDrafts: null,
      documentDrafts: null,
    });
    expect(sent(fetchMock, 1)).toMatchObject({ kinds: ["document_draft"], count_only: true });
  });
});

describe("getLatestSkill", () => {
  // Fails if the read stops at the published revision: an editor would open on text older
  // than the draft saved over it.
  it("reads the latest revision when it is not the published one", async () => {
    const published = detail({
      revision: 1,
      content: "one",
      history: [act("save", 1), act("publish", 1), act("save", 2)],
    });
    const draft = detail({ revision: 2, unserved_content: "two", history: published.history });
    const fetchMock = stubFetch(published, draft);
    const found = await getLatestSkill({ org: "acme", namespace: "team" }, "deploy-notes", { includeFiles: true });
    expect(found.revision).toBe(2);
    expect(fetchMock).toHaveBeenCalledTimes(2);
    expect(sent(fetchMock, 0)).toMatchObject({
      org: "acme",
      namespace: "team",
      name: "deploy-notes",
      kind: "team",
      history: true,
      include_files: true,
    });
    // The first read names no revision: it answers the published one and the history.
    expect(sent(fetchMock, 0)).not.toHaveProperty("revision");
    expect(sent(fetchMock, 1)).toMatchObject({ revision: 2, history: true, include_files: true });
  });

  // Fails if a read that asks for evidence does not send the flag, if the read of the latest
  // revision drops it on either of its two reads, or if a read that did not ask sends it:
  // a built-in's read would then be refused or cost the server a role check.
  it("getSkill sends include_evidence when asked", async () => {
    const asked = stubFetch(detail({ revision: 2 }));
    await getSkill(
      { org: "acme", namespace: "team" },
      { name: "deploy-notes", kind: "team" },
      { includeEvidence: true },
    );
    expect(sent(asked)).toMatchObject({ name: "deploy-notes", kind: "team", include_evidence: true });

    const plain = stubFetch(detail({ revision: 2 }));
    await getSkill({ org: "acme", namespace: "team" }, { name: "loom", kind: "builtin" });
    expect(sent(plain)).not.toHaveProperty("include_evidence");

    const published = detail({
      revision: 1,
      content: "one",
      history: [act("save", 1), act("publish", 1), act("save", 2)],
    });
    const both = stubFetch(published, detail({ revision: 2, unserved_content: "two", history: published.history }));
    await getLatestSkill({ org: "acme", namespace: "team" }, "deploy-notes", { includeEvidence: true });
    expect(both).toHaveBeenCalledTimes(2);
    expect(sent(both, 0)).toMatchObject({ history: true, include_evidence: true });
    expect(sent(both, 1)).toMatchObject({ revision: 2, history: true, include_evidence: true });
  });

  // Fails if a second read is made for a skill whose published revision is its latest, or
  // for one that is not there.
  it("reads once when the first answer is the latest, or finds nothing", async () => {
    const fetchMock = stubFetch(detail({ revision: 2, content: "two", history: [act("save", 2), act("publish", 2)] }));
    expect((await getLatestSkill({ org: "acme", namespace: "team" }, "deploy-notes")).revision).toBe(2);
    expect(fetchMock).toHaveBeenCalledTimes(1);

    const missing = stubFetch(detail({ found: false, namespace: "", name: "", kind: "" }));
    expect((await getLatestSkill({ org: "acme", namespace: "team" }, "gone")).found).toBe(false);
    expect(missing).toHaveBeenCalledTimes(1);
  });

  // Fails if a deleted revision, which leaves its `delete` act and no `save`, is counted.
  it("counts the revisions that were saved and not deleted", () => {
    const history = [act("save", 1), act("save", 3), act("delete", 2), act("publish", 1), act("save", 3)];
    expect(heldRevisions(detail({ history }))).toEqual([1, 3]);
    expect(heldRevisions(detail({}))).toEqual([]);
  });
});

describe("saveSkill and deleteSkill", () => {
  // Fails if a save from the browser names a source: the browser knows no repository or
  // commit the files are from.
  it("saves the files on top of the revision named, with no source", async () => {
    const fetchMock = stubFetch({ written: true, conflict: false, revision: 3, refusals: [], current: null });
    const files = [{ path: "SKILL.md", text: "---\nname: deploy-notes\n---\n" }];
    const saved = await saveSkill({ org: "acme", namespace: "team" }, files, 2);
    expect(saved.revision).toBe(3);
    expect(String(fetchMock.mock.calls[0][0])).toMatch(/\/v1\/skill\.save$/);
    expect(sent(fetchMock)).toMatchObject({ org: "acme", namespace: "team", files, expected_revision: 2 });
    expect(sent(fetchMock)).not.toHaveProperty("source");
  });

  // Fails if a save that was given no evidence sends the field (a revision that named none
  // would be saved as one that names an empty list on purpose), if a save given entries
  // sends other than those, or if an empty list, which says "cite none", is left out.
  it("saveSkill sends evidence only when given", async () => {
    const files = [{ path: "SKILL.md", text: "---\nname: deploy-notes\n---\n" }];
    const none = stubFetch({ written: true, conflict: false, revision: 3, refusals: [], current: null });
    await saveSkill({ org: "acme", namespace: "team" }, files, 2);
    expect(sent(none)).not.toHaveProperty("evidence");

    const evidence = [{ kind: "memory", namespace: "team", id: "0b0e7a52-3c1d-4f6e-9a57-2f4d8f0c6a11" }];
    const given = stubFetch({
      written: true,
      conflict: false,
      revision: 3,
      refusals: [],
      current: null,
      ignored_args: ["evidence"],
    });
    const saved = await saveSkill({ org: "acme", namespace: "team" }, files, 2, { evidence });
    expect(sent(given)).toMatchObject({ files, expected_revision: 2, evidence });
    expect(saved.ignored_args).toEqual(["evidence"]);

    const empty = stubFetch({ written: true, conflict: false, revision: 3, refusals: [], current: null });
    await saveSkill({ org: "acme", namespace: "team" }, files, 2, { evidence: [] });
    expect(sent(empty).evidence).toEqual([]);
  });

  // Fails if a save without a note sends the field (also as an empty text), or if a note
  // given with evidence is dropped or replaces it.
  it("saveSkill sends the note only when given", async () => {
    const files = [{ path: "SKILL.md", text: "---\nname: deploy-notes\n---\n" }];
    const answer = { written: true, conflict: false, revision: 3, refusals: [], current: null };
    const none = stubFetch(answer);
    await saveSkill({ org: "acme", namespace: "team" }, files, 2);
    expect(sent(none)).not.toHaveProperty("note");
    const empty = stubFetch(answer);
    await saveSkill({ org: "acme", namespace: "team" }, files, 2, { note: "" });
    expect(sent(empty)).not.toHaveProperty("note");

    const evidence = [{ kind: "run", namespace: "team", id: "run-9" }];
    const both = stubFetch(answer);
    await saveSkill({ org: "acme", namespace: "team" }, files, 2, { evidence, note: "Adds the rollback step." });
    expect(sent(both)).toMatchObject({ expected_revision: 2, evidence, note: "Adds the rollback step." });
    expect(sent(both)).not.toHaveProperty("source");
  });

  // Fails if a reworded refusal is placed at an entry it does not name, or if a refusal of
  // another rule that happens to start the same way marks an entry.
  it("reads the place a refused evidence entry names", () => {
    const sentence = (n: number) =>
      `evidence entry ${n} names no row this token can read: it does not exist, or its namespace is not this token's to read`;
    const note = (code: string, message: string) => ({ code, path: "", line: 0, message });
    expect(evidencePosition(note("evidence_unreadable", sentence(3)))).toBe(3);
    expect(evidencePosition(note("evidence_unreadable", sentence(50)))).toBe(50);
    expect(evidencePosition(note("skills_max", sentence(3)))).toBe(0);
    expect(evidencePosition(note("evidence_unreadable", "an entry of the evidence names no row"))).toBe(0);
    expect(evidencePosition(note("frontmatter_name", "SKILL.md:2 the name is not a skill name"))).toBe(0);
  });

  // Fails if the whole skill's delete leaves the revision out: the op reads a missing
  // number as 0 today, and the request says which delete it is.
  it("deletes a revision, or with 0 the whole skill", async () => {
    const fetchMock = stubFetch({ deleted_revisions: 1, archived: false, text_removed: false });
    const answer = await deleteSkill({ org: "acme", namespace: "team" }, "deploy-notes", 2);
    expect(answer.text_removed).toBe(false);
    expect(String(fetchMock.mock.calls[0][0])).toMatch(/\/v1\/skill\.delete$/);
    expect(sent(fetchMock)).toMatchObject({ org: "acme", namespace: "team", name: "deploy-notes", revision: 2 });
    await deleteSkill({ org: "acme", namespace: "team" }, "deploy-notes", 0);
    expect(sent(fetchMock, 1)).toMatchObject({ name: "deploy-notes", revision: 0 });
  });
});

describe("draftSkillFromMemories", () => {
  // Fails if the request sends files beside the memories (the server refuses both), names
  // the draft (the person does, in the editor), or drops what the server did not read.
  it("asks skill.check for a draft of the memories named, with no files and no name", async () => {
    const draft = "---\nname:\ndescription:\n---\n\n## deploy-steps\n\nRun the migration first.\n";
    const evidence = [{ kind: "memory", namespace: "team", id: "0b0e7a52-3c1d-4f6e-9a57-2f4d8f0c6a11" }];
    const fetchMock = stubFetch({ ok: false, refusals: [], draft, evidence, ignored_args: [] });
    const memories = [{ namespace: "team", key: "deploy-steps" }];
    const answer = await draftSkillFromMemories({ org: "acme", namespace: "team" }, memories);
    expect(String(fetchMock.mock.calls[0][0])).toMatch(/\/v1\/skill\.check$/);
    expect(sent(fetchMock)).toMatchObject({ org: "acme", namespace: "team", files: [], from_memories: memories });
    expect(sent(fetchMock)).not.toHaveProperty("name");
    expect(sent(fetchMock)).not.toHaveProperty("description");
    expect(answer).toMatchObject({ draft, evidence, ignored_args: [] });
  });
});

describe("forkSkill", () => {
  // Fails if the call site is absent, or the browser sends files: the server reads the
  // original's bytes, so the copy cannot differ from what was published.
  it("forkSkill posts to the fork op", async () => {
    const original = { namespace: "platform", name: "deploy-notes", revision: 4, content_sha256: "a".repeat(64) };
    const answer = { written: true, conflict: false, revision: 1, refusals: [], current: null, forked_from: original };
    const fetchMock = stubFetch(answer);
    const forked = await forkSkill({ org: "acme", namespace: "apps" }, "platform", "deploy-notes", 0);
    expect(forked.forked_from).toEqual(original);
    expect(String(fetchMock.mock.calls[0][0])).toMatch(/\/v1\/skill\.fork$/);
    expect(sent(fetchMock)).toMatchObject({
      org: "acme",
      namespace: "apps",
      from_namespace: "platform",
      name: "deploy-notes",
      expected_revision: 0,
    });
    expect(sent(fetchMock)).not.toHaveProperty("files");
    expect(sent(fetchMock)).not.toHaveProperty("source");
  });

  // Fails if a fork without a note sends the field, or if a note given is dropped.
  it("forkSkill sends the note only when given", async () => {
    const answer = { written: true, conflict: false, revision: 1, refusals: [], current: null, forked_from: null };
    const none = stubFetch(answer);
    await forkSkill({ org: "acme", namespace: "apps" }, "platform", "deploy-notes", 0);
    expect(sent(none)).not.toHaveProperty("note");
    const given = stubFetch(answer);
    await forkSkill({ org: "acme", namespace: "apps" }, "platform", "deploy-notes", 2, { note: "For the apps team." });
    expect(sent(given)).toMatchObject({
      namespace: "apps",
      from_namespace: "platform",
      name: "deploy-notes",
      expected_revision: 2,
      note: "For the apps team.",
    });
  });
});

describe("decideSkill", () => {
  // Fails if a decision sends a field it does not take: the server refuses a hash on a
  // reject, a note on a publish and a revision on an archive.
  it("sends each decision its own fields and no other", async () => {
    const answer = { revision: 2, state: "published", revision_state: "published", published_revision: 2 };
    const fetchMock = stubFetch(answer, answer, answer, answer);
    const id = { org: "acme", namespace: "team" };
    const sha = "d".repeat(64);
    // What every call names: the skill, and the consumer each dashboard call carries.
    const named = { consumer: "loom-ui", org: "acme", namespace: "team", name: "deploy-notes" };
    await decideSkill(id, "deploy-notes", { decision: "publish", revision: 2, approvedSha256: sha });
    expect(String(fetchMock.mock.calls[0][0])).toMatch(/\/v1\/skill\.decide$/);
    expect(sent(fetchMock)).toEqual({ ...named, decision: "publish", revision: 2, approved_sha256: sha });
    await decideSkill(id, "deploy-notes", { decision: "reject", revision: 2, note: "Names the wrong tag." });
    expect(sent(fetchMock, 1)).toEqual({ ...named, decision: "reject", revision: 2, note: "Names the wrong tag." });
    await decideSkill(id, "deploy-notes", { decision: "archive" });
    expect(sent(fetchMock, 2)).toEqual({ ...named, decision: "archive" });
    await decideSkill(id, "deploy-notes", { decision: "archive", note: "Replaced by the runbook." });
    expect(sent(fetchMock, 3)).toMatchObject({ decision: "archive", note: "Replaced by the runbook." });
    expect(sent(fetchMock, 3)).not.toHaveProperty("revision");
  });
});
