/**
 * A repository's possibly stale sections, grouped by the commit that changed their code: the
 * stale list of `knowledge.list` with `repo`, in every namespace the caller reads, oldest
 * mark first. A listed document's marks of other repositories are left out. A commit's group
 * offers Still accurate for every moved section of it, and Confirm all back to anchored text
 * for the sections whose code came back; each confirms the sections with that commit as the
 * one read, in the documents the caller may write. A code mark served with no commit (as one
 * whose change the caller cannot read is) is listed under no commit, with the server's note
 * of who can check it, and built-from marks under their own group; neither offers a group
 * action.
 */
import { useState } from "react";
import { Badge } from "@clickhouse/click-ui/Badge";
import { Button } from "@clickhouse/click-ui/Button";
import { type KnowledgeEntry, listKnowledge, type MarkOut } from "../api";
import { type GroupItem, GroupConfirmDialog, writableItems } from "../components/docs/GroupConfirmDialog";
import { sectionName } from "../components/docs/MarkCallout";
import { Loading, Unavailable } from "../components/ui";
import { BusyButton } from "../components/ui/BusyButton";
import { ListTime } from "../components/ui/ListTime";
import { SectionHeading } from "../components/ui/SectionHeading";
import { docsText, shortCommit } from "../lib/docsText";
import { errorLine } from "../lib/errorWords";
import { useAbortableEffect } from "../lib/hooks";
import { useWriterReason } from "../lib/namespaceRole";
import { notApplied, notSupportedLine, refusedField } from "../lib/notApplied";
import { markTone, trustLabel, trustOf } from "../lib/trust";

const PAGE = 50;
/** The fields the stale list sends this release adds: a server that ignores one lists more. */
const SENT = ["stale", "repo"];

/** The code marks of one commit (`commit` "" for those served with none), or the built-from
 *  marks (`source`). */
export interface CommitGroup {
  commit: string;
  source: boolean;
  author: string;
  changedAt: string;
  items: GroupItem[];
}

/** A group's key; the built-from group's never equals a commit's. */
const SOURCES = "sources";
const groupKey = (g: Pick<CommitGroup, "commit" | "source">) => (g.source ? SOURCES : `commit:${g.commit}`);

/** The rows' code marks of repository `repoId` by the commit that last changed them, in the
 *  order listed, and the built-from marks last. A row's marks are its document's, whatever
 *  repository they name. */
export function groupByCommit(org: string, repoId: string, rows: readonly KnowledgeEntry[]): CommitGroup[] {
  const groups = new Map<string, CommitGroup>();
  for (const row of rows)
    for (const mark of row.marks ?? []) {
      // A decision mark names no commit; this view groups none yet.
      if (mark.cause === "decision") continue;
      const source = mark.cause === "source";
      if (!source && !mark.repos?.includes(repoId)) continue;
      const commit = source ? "" : (mark.latest_commit ?? "");
      const key = groupKey({ commit, source });
      const group = groups.get(key) ?? {
        commit,
        source,
        author: mark.latest_commit_author ?? "",
        changedAt: mark.changed_at,
        items: [],
      };
      group.items.push({
        org,
        namespace: row.namespace ?? "",
        sourceUri: row.source_uri,
        title: row.title || row.source_uri,
        mark,
      });
      groups.set(key, group);
    }
  const sources = groups.get(SOURCES);
  groups.delete(SOURCES);
  return [...groups.values(), ...(sources ? [sources] : [])];
}

/** A group action: the items it confirms and its words. */
interface Action {
  title: string;
  items: GroupItem[];
}

/** A commit's group actions; the back count counts the sections the caller may confirm.
 *  A group with no commit has none: a confirm sends the commit read. */
function groupActions(group: CommitGroup, writerReason: (namespace: string) => string | null): Action[] {
  if (!group.commit) return [];
  const of = (trust: MarkOut["trust"]) => group.items.filter((it) => trustOf(it.mark) === trust);
  const moved = of("code_moved");
  const back = of("back");
  const n = String(writableItems(back, writerReason).length);
  return [
    ...(moved.length ? [{ title: docsText("ui.repo.confirm_commit"), items: moved }] : []),
    ...(back.length ? [{ title: docsText("ui.callout.confirm_back", { n }), items: back }] : []),
  ];
}

function Group({
  group,
  writerReason,
  onAction,
}: {
  group: CommitGroup;
  writerReason: (namespace: string) => string | null;
  onAction: (action: Action) => void;
}) {
  return (
    <li className="space-y-1 border-b border-border py-2 last:border-b-0">
      <p className="m-0 flex flex-wrap items-center gap-x-2 text-xs">
        {group.source ? (
          <span className="font-semibold">{docsText("ui.repo.source_group")}</span>
        ) : (
          <>
            <span className={group.commit ? "font-mono font-semibold" : "font-semibold"}>
              {group.commit
                ? docsText("ui.callout.commit", { c: shortCommit(group.commit) })
                : docsText("ui.repo.no_commit_group")}
            </span>
            {group.author && <span>{docsText("ui.callout.by", { author: group.author })}</span>}
            <ListTime time={group.changedAt} />
          </>
        )}
      </p>
      <ul className="m-0 list-none space-y-1 p-0 text-xs">
        {group.items.map((it) => (
          <li
            key={`${it.namespace}\n${it.sourceUri}\n${it.mark.mark_id}`}
            className="flex flex-wrap items-center gap-2"
          >
            <Badge text={trustLabel(it.mark)} state={markTone(it.mark)} size="sm" />
            <span className="text-text-muted">{it.title}</span>
            <span>{sectionName(it.mark)}</span>
            {!it.mark.change_readable && it.mark.cannot_check_note && (
              <span className="text-text-muted">{it.mark.cannot_check_note}</span>
            )}
          </li>
        ))}
      </ul>
      {groupActions(group, writerReason).map((action) => {
        // With no document the caller may write, the action stays in view with why.
        const reasons = action.items.map((it) => writerReason(it.namespace));
        const locked = reasons.every(Boolean) ? reasons[0] : null;
        return (
          <Unavailable key={action.title} reason={locked}>
            <Button type="secondary" htmlType="button" onClick={() => onAction(action)}>
              {action.title}
            </Button>
          </Unavailable>
        );
      })}
    </li>
  );
}

type Read =
  | { kind: "loading" }
  | { kind: "ready"; rows: KnowledgeEntry[]; cursor: string | null }
  | { kind: "not_supported"; field: string }
  | { kind: "error"; message: string };

export function RepoStaleByCommit({ org, namespace, repoId }: { org: string; namespace: string; repoId: string }) {
  const [read, setRead] = useState<Read>({ kind: "loading" });
  const [more, setMore] = useState(false);
  const [nonce, setNonce] = useState(0);
  const [action, setAction] = useState<Action | null>(null);
  const writerReason = useWriterReason();
  const page = (cursor: string | undefined, signal?: AbortSignal) =>
    listKnowledge({ org, namespace }, { stale: true, repo: repoId, order: "stale_since", limit: PAGE, cursor, signal });

  useAbortableEffect(
    async (signal, live) => {
      setRead({ kind: "loading" });
      try {
        const answer = await page(undefined, signal);
        if (!live()) return;
        const ignored = notApplied(answer, SENT);
        setRead(
          ignored.length
            ? { kind: "not_supported", field: ignored[0] }
            : { kind: "ready", rows: answer.rows, cursor: answer.next_cursor },
        );
      } catch (e) {
        if (!live()) return;
        const field = refusedField(e, ["order"]);
        setRead(field ? { kind: "not_supported", field } : { kind: "error", message: errorLine(e) });
      }
    },
    [org, namespace, repoId, nonce],
  );

  const loadMore = async () => {
    if (read.kind !== "ready" || !read.cursor) return;
    setMore(true);
    try {
      const answer = await page(read.cursor);
      // A replica a release behind answered this page without the filter: it lists more.
      const ignored = notApplied(answer, SENT);
      setRead(
        ignored.length
          ? { kind: "not_supported", field: ignored[0] }
          : { kind: "ready", rows: [...read.rows, ...answer.rows], cursor: answer.next_cursor },
      );
    } catch (e) {
      setRead({ kind: "error", message: errorLine(e) });
    } finally {
      setMore(false);
    }
  };

  const groups = read.kind === "ready" ? groupByCommit(org, repoId, read.rows) : [];
  return (
    <section aria-label={docsText("ui.repo.stale_title")} className="space-y-1">
      <SectionHeading level={3} label={docsText("ui.repo.stale_title")} />
      {read.kind === "loading" && <Loading label={docsText("ui.repo.stale_title")} className="h-8" />}
      {read.kind === "not_supported" && <p className="m-0 text-xs text-text-muted">{notSupportedLine(read.field)}</p>}
      {read.kind === "error" && (
        <p className="m-0 text-xs text-text-muted" role="status">
          {read.message}
        </p>
      )}
      {read.kind === "ready" && groups.length === 0 && (
        <p className="m-0 text-xs text-text-muted">{docsText("ui.repo.none_stale")}</p>
      )}
      {groups.length > 0 && (
        <ul className="m-0 list-none p-0">
          {groups.map((g) => (
            <Group key={groupKey(g)} group={g} writerReason={writerReason} onAction={setAction} />
          ))}
        </ul>
      )}
      {read.kind === "ready" && read.cursor && (
        <BusyButton type="secondary" htmlType="button" busy={more} onClick={loadMore}>
          {docsText("ui.dialog.load_more")}
        </BusyButton>
      )}
      {action && (
        <GroupConfirmDialog
          open
          onOpenChange={(open) => !open && setAction(null)}
          title={action.title}
          items={action.items}
          writerReason={writerReason}
          onDone={() => setNonce((n) => n + 1)}
        />
      )}
    </section>
  );
}
