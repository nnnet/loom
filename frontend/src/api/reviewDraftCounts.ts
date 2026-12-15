import { post } from "../api";
import type { Identity } from "../api";

export interface ReviewDraftKinds {
  skills: boolean;
  documents: boolean;
}

export interface ReviewDraftCounts {
  skillDrafts: number | null;
  documentDrafts: number | null;
}

/** Count the drafts the caller can decide on without loading their rows. A missing total
 *  leaves that count unknown even if the other kind was counted. */
export async function countReviewDrafts(
  id: Pick<Identity, "org" | "namespace">,
  kinds: ReviewDraftKinds,
): Promise<ReviewDraftCounts> {
  const wanted: string[] = [];
  if (kinds.skills) wanted.push("skill_draft");
  if (kinds.documents) wanted.push("document_draft");
  const answer = await post<{ kinds?: { kind: string; total: number }[] }>("/v1/namespace.worklist", {
    org: id.org,
    namespace: id.namespace,
    kinds: wanted,
    limit: 1,
    count_only: true,
  });
  return {
    skillDrafts: kinds.skills ? (answer.kinds?.find((kind) => kind.kind === "skill_draft")?.total ?? null) : null,
    documentDrafts: kinds.documents
      ? (answer.kinds?.find((kind) => kind.kind === "document_draft")?.total ?? null)
      : null,
  };
}
