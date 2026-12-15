import type { WaitingOnHold } from "../api/admin";

/** "H-7", "H-7 and H-9", "H-7, H-9 and H-12". */
export function holdList(names: readonly string[]): string {
  if (names.length <= 1) return names[0] ?? "";
  return `${names.slice(0, -1).join(", ")} and ${names[names.length - 1]}`;
}

/** Each hold of the waits once, named with its namespace when they span several. */
function holdNames(waiting: readonly WaitingOnHold[]): string[] {
  const spread = new Set(waiting.map((w) => w.namespace)).size > 1;
  const names = waiting.flatMap((w) =>
    w.hold_id === null ? [] : [spread ? `${w.hold_id} in ${w.namespace}` : w.hold_id],
  );
  return [...new Set(names)];
}

const documents = (n: number) => `${n} document${n === 1 ? "" : "s"}`;
const count = (waiting: readonly WaitingOnHold[]) => waiting.reduce((sum, w) => sum + w.documents, 0);

/** The sentence for documents whose hold was released and that the release leg has not
 *  erased yet. */
function releasedTip(n: number): string {
  return n === 1
    ? "1 document whose legal hold was released is erased on the release leg's next pass."
    : `${documents(n)} whose legal holds were released are erased on the release leg's next pass.`;
}

/** The badge an erasure whose documents wait on legal holds carries, with its tooltip;
 *  null when nothing waits. */
export function holdBadge(waiting: readonly WaitingOnHold[] | undefined): { text: string; tip: string } | null {
  if (!waiting?.length) return null;
  const held = waiting.filter((w) => w.hold_id !== null);
  const released = count(waiting) - count(held);
  const n = count(held);
  if (!n) return { text: `${released} finishing`, tip: releasedTip(released) };
  const names = holdNames(held);
  const several = names.length > 1;
  const on = `on legal hold${several ? "s" : ""} ${holdList(names)}`;
  const tip =
    n === 1
      ? `1 document ${on} is not erased yet. It is erased when the hold is released.`
      : `${documents(n)} ${on} are not erased yet. They are erased when the ${several ? "holds are" : "hold is"} released.`;
  return { text: `${n} on legal hold`, tip: released ? `${tip} ${releasedTip(released)}` : tip };
}

/** The label of an erasure's "Left behind" row: only the namespaces whose holds the caller
 *  reads are counted when the scope reaches others. */
export function leftBehindLabel(partial: boolean | undefined): string {
  return partial ? "Left behind, in namespaces you can read" : "Left behind";
}

/** "1 document waits on", per hold, before its link; for documents whose hold was
 *  released, the whole phrase. */
export function waitsOn(w: WaitingOnHold): string {
  if (w.hold_id === null)
    return `${documents(w.documents)} ${w.documents === 1 ? "is" : "are"} erased on the release leg's next pass`;
  return `${documents(w.documents)} wait${w.documents === 1 ? "s" : ""} on`;
}
