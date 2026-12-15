// The address of a run's detail on the Runs page, and the navigation that opens it from
// any other page.
import { useStore } from "./state";

/** The address that opens a run's detail on the Runs page: `?run=` and, when the run's
 *  namespace is not the page's, `?run_namespace=`. */
export function runQuery(namespace: string, runId: string, pageNamespace: string): Record<string, string> {
  return namespace && namespace !== pageNamespace ? { run: runId, run_namespace: namespace } : { run: runId };
}

/** Opens a run's detail from any page (the Why panel, the review brief drawer, the question
 *  panel): a navigation, so Back returns to the place left, which `back` names. */
export function openRun(namespace: string, runId: string, back?: string): void {
  const { navigate, identity } = useStore.getState();
  navigate("runs", { query: runQuery(namespace, runId, identity?.namespace ?? ""), ...(back ? { back } : {}) });
}
