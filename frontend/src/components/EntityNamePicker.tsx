import { useEffect, useRef, useState, type KeyboardEvent } from "react";
import { Button } from "@clickhouse/click-ui/Button";
import { TextField } from "@clickhouse/click-ui/TextField";
import { entityHistory, type NameMatch } from "../api/entity";
import { errorLine } from "../lib/errorWords";
import * as E from "../lib/entityIdentity";
import { Loading, Tip } from "./ui";

type Found =
  | { state: "short" }
  | { state: "loading" }
  | { state: "read"; matches: NameMatch[] }
  | { state: "failed"; message: string };

/**
 * The name picker of the decision dialog: a WAI-ARIA combobox with a listbox popup (focus stays
 * on the field, `aria-activedescendant` names the option), as the Graph omnibox is. It asks for
 * the stored names a prefix matches (the whole name, or a path segment or word of it) from 2
 * characters, 200 ms after the last keystroke, and drops an answer older than the newest
 * request. `exclude` leaves out the name the decision is about. Typing after a pick drops the
 * pick, so the decision never names a name the field no longer shows; Escape closes the list
 * until the next keystroke.
 */
export function EntityNamePicker({
  scope,
  id,
  exclude,
  value,
  onPick,
}: {
  scope: { org: string; namespace: string };
  id: string;
  exclude?: string;
  /** The name picked; the field shows it until another is typed. */
  value: string;
  onPick: (name: string) => void;
}) {
  const [text, setText] = useState(value);
  const [found, setFound] = useState<Found>({ state: "short" });
  const [hi, setHi] = useState(0);
  const [closed, setClosed] = useState(false);
  const [retries, setRetries] = useState(0);
  const typed = text.trim().toLowerCase();
  const asked = useRef(0);
  const { org, namespace } = scope;
  useEffect(() => {
    setHi(0);
    if (typed.length < E.MIN_PREFIX || typed === value) {
      setFound({ state: "short" });
      return;
    }
    setFound({ state: "loading" });
    const ctl = new AbortController();
    const mine = ++asked.current;
    const wait = window.setTimeout(() => {
      entityHistory({ org, namespace }, { prefix: typed, only: "matches" }, { signal: ctl.signal })
        .then((r) => {
          if (mine === asked.current)
            setFound({ state: "read", matches: (r.matches ?? []).filter((m) => m.name !== exclude) });
        })
        .catch((e: unknown) => {
          if (mine === asked.current && !ctl.signal.aborted)
            setFound({ state: "failed", message: errorLine(e, { read: true }) });
        });
    }, E.PREFIX_WAIT_MS);
    return () => {
      window.clearTimeout(wait);
      ctl.abort();
    };
  }, [org, namespace, typed, exclude, value, retries]);

  const matches = found.state === "read" ? found.matches : [];
  const open = matches.length > 0 && !closed;
  const pick = (m: NameMatch) => {
    setText(m.name);
    onPick(m.name);
  };
  const type = (next: string) => {
    setText(next);
    setClosed(false);
    if (value && next !== value) onPick("");
  };
  const onKey = (e: KeyboardEvent<HTMLInputElement>) => {
    if (!open) return;
    if (e.key === "ArrowDown") {
      e.preventDefault();
      setHi((h) => Math.min(h + 1, matches.length - 1));
    } else if (e.key === "ArrowUp") {
      e.preventDefault();
      setHi((h) => Math.max(h - 1, 0));
    } else if (e.key === "Enter") {
      e.preventDefault();
      pick(matches[hi]);
    } else if (e.key === "Escape") {
      e.preventDefault();
      setClosed(true);
    }
  };
  const listId = `${id}-list`;
  return (
    <div className="space-y-1">
      <TextField
        id={id}
        label={E.PICK_LABEL}
        role="combobox"
        aria-expanded={open}
        aria-controls={listId}
        aria-autocomplete="list"
        aria-activedescendant={open ? `${id}-${hi}` : undefined}
        value={text}
        onChange={type}
        onKeyDown={onKey}
        autoComplete="off"
        spellCheck={false}
      />
      <ul
        id={listId}
        // biome-ignore lint/a11y/noNoninteractiveElementToInteractiveRole: APG combobox with a listbox popup — focus stays on the input, aria-activedescendant names the option
        role="listbox"
        aria-label={E.PICK_LABEL}
        hidden={!open}
        className="m-0 max-h-56 list-none overflow-auto rounded-lg border border-border p-0 text-xs"
      >
        {matches.map((m, i) => (
          // biome-ignore lint/a11y/useFocusableInteractive: APG combobox option — never focused itself, the input points at it with aria-activedescendant
          <li
            key={m.name}
            id={`${id}-${i}`}
            // biome-ignore lint/a11y/noNoninteractiveElementToInteractiveRole: APG combobox option inside the listbox above
            role="option"
            aria-selected={i === hi}
            onMouseDown={(e) => {
              e.preventDefault();
              pick(m);
            }}
            onMouseEnter={() => setHi(i)}
            className={`flex cursor-pointer items-center gap-2 px-2.5 py-1.5 ${i === hi ? "bg-surface-2" : ""}`}
          >
            <span className="min-w-0 flex-1 truncate font-mono">{m.name}</span>
            {m.display_name !== m.name && <span className="truncate text-text-muted">{m.display_name}</span>}
            {m.hidden && <span className="text-text-muted">{E.HIDDEN}</span>}
            <Tip content={E.CO_MENTIONS_TIP}>
              <span className="tabular-nums text-text-muted">{E.coMentions(m.degree ?? 0)}</span>
            </Tip>
          </li>
        ))}
      </ul>
      {found.state === "short" && typed !== value && <p className="m-0 text-xs text-text-muted">{E.TYPE_TWO}</p>}
      {found.state === "loading" && <Loading layout="inline" label={E.LOADING_NAMES} />}
      {found.state === "read" && matches.length === 0 && (
        <p role="status" className="m-0 text-xs text-text-muted">
          {E.noStoredName(typed)}
        </p>
      )}
      {found.state === "failed" && (
        <div role="alert" className="flex items-center gap-2 text-xs text-danger">
          <span className="min-w-0 flex-1">{found.message}</span>
          <Button type="secondary" htmlType="button" onClick={() => setRetries((n) => n + 1)}>
            {E.RETRY}
          </Button>
        </div>
      )}
    </div>
  );
}
