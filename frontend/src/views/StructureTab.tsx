import { useEffect, useRef, useState } from "react";
import { Badge } from "@clickhouse/click-ui/Badge";
import { Button } from "@clickhouse/click-ui/Button";
import { Checkbox } from "@clickhouse/click-ui/Checkbox";
import { Select } from "@clickhouse/click-ui/Select";
import { Table } from "@clickhouse/click-ui/Table";
import { TextAreaField } from "@clickhouse/click-ui/TextAreaField";
import { TextField } from "@clickhouse/click-ui/TextField";
import {
  RECORD_LIMIT,
  clearProfileSchema,
  decideRecordSchema,
  getProfileSchema,
  listCategories,
  listOntology,
  listRecordSchemas,
  queryRecords,
  recordConflicts,
  recordHistory,
  registerCategory,
  registerOntologyTerm,
  registerRecordSchema,
  setProfileSchema,
  type Category,
  type OntologyEntry,
  type OntologyKind,
  type ProfileSchema,
  type RecordConflict,
  type RecordSchema,
  type SchemaField,
  type SchemaFieldType,
  type TypedRecord,
} from "../api/structure";
import { useIdentity, useStore } from "../lib/state";
import { useAbortableEffect } from "../lib/hooks";
import { ApiError } from "../lib/errors";
import { humanizeError } from "../lib/errorWords";
import { callReason } from "../lib/callReason";
import { useNamespaceRoleRead } from "../lib/namespaceRole";
import { confirmAction } from "../components/ConfirmDialog";
import { toast, toastError } from "../components/Toast";
import { PastTimeControl, timeChosen, usePastTime } from "../components/PastTimeControl";
import { NO_STATED_DATE, NOT_ANSWERED, RECORDED, SINCE } from "../lib/pastTimeWords";
import { ListState } from "../components/ui/ListState";
import { Modal, ModalFooter } from "../components/ui/Modal";
import { Alert, ListTime, Loading, Panel, SectionHeading, Unavailable } from "../components/ui";
import { EntityIdentityPanel } from "./EntityIdentityPanel";

/**
 * Settings → Structure: what a namespace declares about the shape of its memory. The
 * typed-record schemas (and the records written against them), the schema profiles are
 * built to, the graph's entity types and relations, which stored entity names are one
 * entity (the Entity identity panel), and the category registry. Anyone
 * who reads the namespace sees them; each change is offered to the role its op asks, and
 * shown unavailable, with the role it needs, to anyone else.
 * Setup keys it by namespace, so a switch starts it afresh.
 */
export function StructureTab() {
  const identity = useIdentity();
  const whoami = useStore((s) => s.whoami);
  const roleRead = useNamespaceRoleRead(identity.namespace);
  const why = (op: Parameters<typeof callReason>[0]) => callReason(op, roleRead, whoami, identity.namespace);
  return (
    <div className="max-w-4xl space-y-6">
      <RecordSchemas registerReason={why("memory_schema.register")} decideReason={why("memory_schema.approve")} />
      <ProfileSchemaPanel setReason={why("profile_schema.set")} clearReason={why("profile_schema.clear")} />
      <Ontology registerReason={why("namespace.register_ontology")} />
      <EntityIdentityPanel readReason={why("entity.history")} decideReason={why("entity.decide")} />
      <Categories addReason={why("namespace.register_category")} />
    </div>
  );
}

/** One section's read: the rows, a failure with Retry, and a reload after a change.
 *  `asked` names what the read is of: when it changes the rows shown are dropped and read
 *  again. */
function useSection<T>(read: (signal: AbortSignal) => Promise<T>, asked = "") {
  const [data, setData] = useState<T | null>(null);
  const [error, setError] = useState<unknown>(null);
  const [reload, setReload] = useState(0);
  useAbortableEffect(
    (signal, live) => {
      setError(null);
      if (asked) setData(null);
      read(signal)
        .then((d) => live() && setData(d))
        .catch((e) => live() && setError(e));
    },
    [reload, asked],
  );
  return { data, setData, error, refresh: () => setReload((n) => n + 1) };
}

/** What a section shows before its rows: the failure with Retry, or that it is loading. */
function SectionState({
  error,
  loading,
  things,
  onRetry,
}: {
  error: unknown;
  loading: boolean;
  things: string;
  onRetry: () => void;
}) {
  if (error) return <ListState kind="error" things={things} error={error} onRetry={onRetry} />;
  return loading ? <Loading label={`Loading ${things}`} /> : null;
}

// ─── Record schemas ────────────────────────────────────────────────────

const SCHEMA_BADGE: Record<string, "warning" | "neutral"> = { proposed: "warning", rejected: "neutral" };

/** Each `…Reason` is why the caller cannot make that change (the role it needs), or null. */
type Reason = string | null;

function RecordSchemas({ registerReason, decideReason }: { registerReason: Reason; decideReason: Reason }) {
  const identity = useIdentity();
  const { data, error, refresh } = useSection((signal) => listRecordSchemas(identity, { signal }));
  const [adding, setAdding] = useState(false);
  const [records, setRecords] = useState<RecordSchema | null>(null);
  const [deciding, setDeciding] = useState<string | null>(null);

  const decide = async (name: string, decision: "approve" | "reject") => {
    setDeciding(name);
    try {
      await decideRecordSchema(identity, name, decision);
      toast(decision === "approve" ? `Approved ${name}` : `Rejected ${name}`, "ok");
      refresh();
    } catch (e) {
      toastError("Failed", e);
    } finally {
      setDeciding(null);
    }
  };

  return (
    <Panel>
      <SectionHeading
        label="Record schemas"
        level={2}
        caption="Named fields typed records are written against."
        actions={
          <Unavailable reason={registerReason}>
            <Button type="secondary" htmlType="button" iconLeft="plus" onClick={() => setAdding(true)}>
              New schema
            </Button>
          </Unavailable>
        }
      />
      <SectionState error={error} loading={data === null} things="record schemas" onRetry={refresh} />
      {data?.schemas.length === 0 && (
        <p className="mt-2 text-sm text-text-muted">
          {registerReason ? "No record schema yet." : "No record schema yet. Add one with New schema."}
        </p>
      )}
      <ul className="mt-2 divide-y divide-border">
        {data?.schemas.map((s) => (
          <li key={s.name} className="flex flex-wrap items-center gap-2 py-2">
            <div className="min-w-0 flex-1">
              <div className="flex items-center gap-2">
                <span className="font-mono text-sm">{s.name}</span>
                {s.status !== "active" && (
                  <Badge text={s.status} state={SCHEMA_BADGE[s.status] ?? "neutral"} size="sm" />
                )}
              </div>
              <div className="text-xs text-text-muted">{s.fields.map((f) => `${f.name}: ${f.type}`).join(", ")}</div>
            </div>
            {s.status === "proposed" && (
              <>
                <Unavailable reason={decideReason}>
                  <Button
                    type="secondary"
                    htmlType="button"
                    disabled={deciding !== null}
                    onClick={() => void decide(s.name, "reject")}
                  >
                    Reject
                  </Button>
                </Unavailable>
                <Unavailable reason={decideReason}>
                  <Button
                    type="secondary"
                    htmlType="button"
                    disabled={deciding !== null}
                    onClick={() => void decide(s.name, "approve")}
                  >
                    Approve
                  </Button>
                </Unavailable>
              </>
            )}
            {s.status === "active" && (
              <Button type="empty" htmlType="button" onClick={() => setRecords(s)}>
                Records
              </Button>
            )}
          </li>
        ))}
      </ul>
      {adding && (
        <NewSchemaDialog
          existing={data?.schemas ?? []}
          onClose={(added) => {
            setAdding(false);
            if (added) refresh();
          }}
        />
      )}
      {records && <RecordsDialog schema={records} onClose={() => setRecords(null)} />}
    </Panel>
  );
}

const FIELD_TYPES: SchemaFieldType[] = ["string", "number", "integer", "boolean"];
const blankField = (): SchemaField => ({ name: "", type: "string", required: false, identity: false });

function NewSchemaDialog({ existing, onClose }: { existing: RecordSchema[]; onClose: (added: boolean) => void }) {
  const identity = useIdentity();
  const [name, setName] = useState("");
  const [description, setDescription] = useState("");
  const [fields, setFields] = useState<SchemaField[]>([blankField()]);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const named = fields.filter((f) => f.name.trim());
  const ready = name.trim() !== "" && named.length > 0 && !busy;
  // Schemas are keyed by name: registering one that exists replaces its fields.
  const replaces = existing.some((s) => s.name === name.trim());
  const edit = (i: number, change: Partial<SchemaField>) =>
    setFields((fs) => fs.map((f, j) => (j === i ? { ...f, ...change } : f)));

  const submit = async () => {
    if (!ready) return;
    setBusy(true);
    setError(null);
    try {
      await registerRecordSchema(
        identity,
        name.trim(),
        description.trim(),
        named.map((f) => ({ ...f, name: f.name.trim() })),
      );
      toast(`${replaces ? "Replaced" : "Registered"} ${name.trim()}`, "ok");
      onClose(true);
    } catch (e) {
      setError(humanizeError(e));
      setBusy(false);
    }
  };

  return (
    <Modal open onOpenChange={(v) => !v && onClose(false)} title="New record schema" className="w-full max-w-[640px]">
      <form
        onSubmit={(e) => {
          e.preventDefault();
          void submit();
        }}
      >
        <div className="space-y-4">
          <TextField id="schema-name" label="Name" value={name} onChange={setName} />
          {replaces && <Alert state="warning" text={`${name.trim()} exists: registering replaces its fields.`} />}
          <TextField id="schema-description" label="Description" value={description} onChange={setDescription} />
          <fieldset className="space-y-2">
            <legend className="text-sm text-text mb-1">Fields</legend>
            {fields.map((f, i) => (
              <div key={i} className="flex flex-wrap items-end gap-2">
                <TextField
                  id={`schema-field-${i}`}
                  label={`Field ${i + 1}`}
                  value={f.name}
                  onChange={(v) => edit(i, { name: v })}
                />
                <div className="w-32">
                  <Select
                    value={f.type}
                    onSelect={(v) => edit(i, { type: v as SchemaFieldType })}
                    triggerProps={{ "aria-label": `Type of field ${i + 1}` }}
                  >
                    {FIELD_TYPES.map((t) => (
                      <Select.Item key={t} value={t}>
                        {t}
                      </Select.Item>
                    ))}
                  </Select>
                </div>
                <Checkbox
                  label="Required"
                  checked={f.required}
                  onCheckedChange={(c) => edit(i, { required: c === true })}
                />
                <Checkbox
                  label="Identity"
                  checked={f.identity}
                  onCheckedChange={(c) => edit(i, { identity: c === true })}
                />
                {fields.length > 1 && (
                  <Button
                    type="empty"
                    htmlType="button"
                    iconLeft="trash"
                    aria-label={`Remove field ${i + 1}`}
                    onClick={() => setFields((fs) => fs.filter((_, j) => j !== i))}
                  />
                )}
              </div>
            ))}
            <Button
              type="empty"
              htmlType="button"
              iconLeft="plus"
              onClick={() => setFields((fs) => [...fs, blankField()])}
            >
              Add a field
            </Button>
          </fieldset>
          {error && <Alert role="alert" state="danger" text={error} />}
        </div>
        <ModalFooter>
          <Button type="secondary" htmlType="button" onClick={() => onClose(false)}>
            Cancel
          </Button>
          <Button type="primary" htmlType="submit" disabled={!ready} loading={busy}>
            Register
          </Button>
        </ModalFooter>
      </form>
    </Modal>
  );
}

function formatCell(v: unknown): string {
  return v === null || v === undefined ? "—" : typeof v === "object" ? JSON.stringify(v) : String(v);
}

// Under 769 px Click UI's Table lays each row out as a card of wrapping cells: with a time
// chosen the key and the recorded time take a whole line each.
const CARD_WIDE = "[@media(max-width:768px)]:min-w-0 [@media(max-width:768px)]:basis-full";

/** The records of one schema as they stand, or with a time chosen as they were then,
 *  each with when its version was recorded, a mark where it states no date and what
 *  happened to it since; and the fields where a newer record disagreed with the one it
 *  superseded, where a disagreement opens the superseded record's versions. The two times
 *  are kept in the address. An answer for a time that carries no coverage is not shown:
 *  it is today's. */
function RecordsDialog({ schema, onClose }: { schema: RecordSchema; onClose: () => void }) {
  const identity = useIdentity();
  const [time, setTime] = usePastTime();
  const then = timeChosen(time);
  const records = useSection(
    async (signal) => {
      const answer = await queryRecords(identity, schema.name, {
        signal,
        known_as_of: time.knownAsOf,
        as_of: time.asOf,
      });
      if (then && !answer.coverage) throw new Error(NOT_ANSWERED);
      return answer;
    },
    `${time.knownAsOf ?? ""}|${time.asOf ?? ""}`,
  );
  const conflicts = useSection((signal) => recordConflicts(identity, schema.name, { signal }));
  const [prior, setPrior] = useState<{ key: string; rows: TypedRecord[] } | null>(null);
  const [opening, setOpening] = useState(false);
  // One prior record is read at a time (the buttons hold meanwhile); closing aborts it.
  const priorRead = useRef<AbortController | null>(null);
  useEffect(() => () => priorRead.current?.abort(), []);
  const openPrior = async (c: RecordConflict) => {
    const ctrl = new AbortController();
    priorRead.current = ctrl;
    setOpening(true);
    try {
      const r = await recordHistory(identity, c.prior_record_id, { signal: ctrl.signal });
      if (!ctrl.signal.aborted) setPrior({ key: c.memory_key, rows: r.rows });
    } catch (e) {
      if (!ctrl.signal.aborted) toastError("Couldn't read the prior record", e, { read: true });
    } finally {
      if (!ctrl.signal.aborted) setOpening(false);
    }
  };
  const rows = records.data;
  // The schema's fields in order, then any key an older field set left in a record.
  const columns = [
    ...new Set([...schema.fields.map((f) => f.name), ...(rows?.rows ?? []).flatMap((r) => Object.keys(r.record))]),
  ];
  return (
    <Modal
      open
      onOpenChange={(v) => !v && onClose()}
      title={`Records of ${schema.name}`}
      className="w-full max-w-[880px]"
    >
      <div className="mb-3">
        <PastTimeControl time={time} onChange={setTime} coverage={then ? rows?.coverage : null} />
      </div>
      <SectionState error={records.error} loading={rows === null} things="records" onRetry={records.refresh} />
      {rows?.rows.length === 0 && (
        <p className="text-sm text-text-muted">{then ? "No record then." : "No record yet."}</p>
      )}
      {!!rows?.rows.length && (
        <>
          <Table
            aria-label={`Records of ${schema.name}`}
            size="sm"
            headers={[
              { label: "Key" },
              ...(then ? [{ label: RECORDED }, { label: "Since then" }] : []),
              ...columns.map((c) => ({ label: c })),
            ]}
            rows={rows.rows.map((r) => {
              const since = r.since ? SINCE[r.since] : undefined;
              return {
                id: r.record_id,
                items: [
                  {
                    className: then ? CARD_WIDE : undefined,
                    label: <span className="font-mono text-xs">{r.memory_key}</span>,
                  },
                  ...(then
                    ? [
                        {
                          className: CARD_WIDE,
                          label: r.recorded_at ? (
                            <span className="inline-flex flex-wrap items-baseline gap-x-1.5 text-xs">
                              <ListTime time={r.recorded_at} quiet />
                              {r.valid_basis === "first_write" && (
                                <span className="text-xs text-text-muted">{NO_STATED_DATE}</span>
                              )}
                            </span>
                          ) : (
                            ""
                          ),
                        },
                        { label: since ? <Badge size="sm" state={since.state} text={since.text} /> : "" },
                      ]
                    : []),
                  ...columns.map((c) => ({ label: <span className="text-xs">{formatCell(r.record[c])}</span> })),
                ],
              };
            })}
          />
          {rows.truncated && (
            <p className="mt-1 text-xs text-text-muted">
              The {RECORD_LIMIT} most recently {then ? "recorded" : "updated"} records.
            </p>
          )}
        </>
      )}
      <div className="mt-4">
        <SectionState
          error={conflicts.error}
          loading={conflicts.data === null}
          things="disagreements"
          onRetry={conflicts.refresh}
        />
      </div>
      {!!conflicts.data?.rows.length && (
        <section className="mt-4">
          <SectionHeading label="Disagreements" level={3} count={conflicts.data.rows.length} />
          <ul className="mt-1 space-y-1 text-xs">
            {conflicts.data.rows.map((c) => (
              <li key={`${c.incoming_record_id}-${c.field_name}`} className="flex flex-wrap items-center gap-2">
                <span className="font-mono">{c.memory_key}</span>
                <span>
                  {c.field_name}: {formatCell(c.prior_value)} → {formatCell(c.incoming_value)}
                </span>
                {c.detected_at && <ListTime time={c.detected_at} quiet />}
                <Button
                  type="empty"
                  htmlType="button"
                  disabled={opening}
                  aria-label={`Prior record of ${c.memory_key}`}
                  onClick={() => void openPrior(c)}
                >
                  Prior record
                </Button>
              </li>
            ))}
          </ul>
          {conflicts.data.truncated && (
            <p className="mt-1 text-xs text-text-muted">The {RECORD_LIMIT} newest disagreements.</p>
          )}
        </section>
      )}
      {prior && (
        <section className="mt-4">
          <SectionHeading label={`The prior record of ${prior.key}`} level={3} count={prior.rows.length} />
          <ul className="mt-1 space-y-1 text-xs">
            {prior.rows.map((r, i) => (
              <li key={i} className="font-mono">
                {r.status} · {JSON.stringify(r.record)}
              </li>
            ))}
          </ul>
        </section>
      )}
      <ModalFooter>
        <Button type="secondary" htmlType="button" onClick={onClose}>
          Close
        </Button>
      </ModalFooter>
    </Modal>
  );
}

// ─── Profile schema ────────────────────────────────────────────────────

// A schema the server takes: 1-64 properties, each with a type and a description.
const PROFILE_EXAMPLE = JSON.stringify(
  { type: "object", properties: { timezone: { type: "string", description: "The user's IANA time zone" } } },
  null,
  2,
);

function ProfileSchemaPanel({ setReason, clearReason }: { setReason: Reason; clearReason: Reason }) {
  const identity = useIdentity();
  const { data, setData, error, refresh } = useSection<ProfileSchema>((signal) =>
    getProfileSchema(identity, { signal }),
  );
  const [draft, setDraft] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);
  const shown = draft ?? (data?.found ? JSON.stringify(data.json_schema, null, 2) : "");
  let parseError: string | null = null;
  if (draft !== null && draft.trim()) {
    try {
      const parsed: unknown = JSON.parse(draft);
      if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) parseError = "Must be a JSON object";
    } catch {
      parseError = "Not valid JSON";
    }
  }

  const save = async (clear: boolean) => {
    if (clear && !(await confirmAction({ title: "Remove the profile schema?", danger: true }))) return;
    const replacing = !clear && data?.found;
    if (
      replacing &&
      !(await confirmAction({
        title: "Replace the profile schema?",
        message: "A change to its properties leaves every user's profile out of date until it is rebuilt.",
        confirmLabel: "Replace",
      }))
    )
      return;
    setBusy(true);
    try {
      if (clear) {
        // Clear answers the schema it removed, so the panel goes empty itself.
        await clearProfileSchema(identity);
        setData({ found: false, json_schema: {}, updated_by: "", updated_at: null });
      } else {
        // Set answers the schema as it now stands: shown at once.
        setData(await setProfileSchema(identity, JSON.parse(shown)));
      }
      toast(clear ? "Profile schema removed" : "Profile schema saved", "ok");
      setDraft(null);
    } catch (e) {
      toastError("Failed", e);
    } finally {
      setBusy(false);
    }
  };

  return (
    <Panel>
      <SectionHeading label="Profile schema" level={2} caption="The JSON Schema a user's structured profile follows." />
      <SectionState error={error} loading={data === null} things="the profile schema" onRetry={refresh} />
      {data && (
        <div className="mt-2 space-y-2">
          <TextAreaField
            id="profile-schema"
            label="JSON Schema"
            value={shown}
            onChange={setDraft}
            rows={8}
            disabled={!!setReason}
            placeholder={setReason ? "No profile schema." : PROFILE_EXAMPLE}
            error={parseError ?? undefined}
          />
          {data.updated_by && (
            <p className="text-xs text-text-muted">
              Set by {data.updated_by} {data.updated_at && <ListTime time={data.updated_at} quiet />}
            </p>
          )}
          <div className="flex justify-end gap-2">
            {data.found && (
              <Unavailable reason={clearReason}>
                <Button type="secondary" htmlType="button" disabled={busy} onClick={() => void save(true)}>
                  Remove
                </Button>
              </Unavailable>
            )}
            {/* Unavailable, it stays focusable so its reason is read: never natively disabled. */}
            <Unavailable reason={setReason}>
              <Button
                type="primary"
                htmlType="button"
                disabled={!setReason && (busy || draft === null || !shown.trim() || !!parseError)}
                onClick={() => void save(false)}
              >
                Save schema
              </Button>
            </Unavailable>
          </div>
        </div>
      )}
    </Panel>
  );
}

// ─── Ontology ──────────────────────────────────────────────────────────

const KIND_LABEL: Record<OntologyKind, string> = {
  entity_type: "Entity type",
  relation_verb: "Relation",
  attribute: "Attribute",
};

function Ontology({ registerReason }: { registerReason: Reason }) {
  const identity = useIdentity();
  const { data, error, refresh } = useSection<OntologyEntry[]>((signal) => listOntology(identity, { signal }));
  const [kind, setKind] = useState<OntologyKind>("entity_type");
  const [name, setName] = useState("");
  const [busy, setBusy] = useState(false);
  // A registration replaces the entry, so a listed name is accepted from its row, not added again.
  const listed = data?.some((e) => e.kind === kind && e.name === name.trim()) ?? false;

  const accept = async (e: OntologyEntry) => {
    setBusy(true);
    try {
      await registerOntologyTerm(identity, e);
      toast(`Accepted ${e.name}`, "ok");
      refresh();
    } catch (err) {
      toastError("Failed", err);
    } finally {
      setBusy(false);
    }
  };
  const add = async () => {
    setBusy(true);
    try {
      await registerOntologyTerm(identity, { kind, name: name.trim(), description: "", cardinality: "" });
      toast(`Added ${name.trim()}`, "ok");
      setName("");
      refresh();
    } catch (err) {
      toastError("Failed", err);
    } finally {
      setBusy(false);
    }
  };

  return (
    <Panel>
      <SectionHeading label="Graph ontology" level={2} caption="The entity types and relations the graph uses." />
      <SectionState error={error} loading={data === null} things="the ontology" onRetry={refresh} />
      {data?.length === 0 && (
        <p className="mt-2 text-sm text-text-muted">
          {registerReason ? "No term registered." : "No term registered. Add one below."}
        </p>
      )}
      <ul className="mt-2 divide-y divide-border">
        {data?.map((e) => (
          <li key={`${e.kind}-${e.name}`} className="flex flex-wrap items-center gap-2 py-1.5">
            <span className="text-xs text-text-muted w-24">{KIND_LABEL[e.kind] ?? e.kind}</span>
            <span className="font-mono text-sm min-w-0 flex-1 truncate">{e.name}</span>
            {e.status === "pending" && <Badge text="pending" state="warning" size="sm" />}
            {e.status === "pending" && (
              <Unavailable reason={registerReason}>
                <Button
                  type="secondary"
                  htmlType="button"
                  disabled={busy}
                  aria-label={`Accept ${e.name}`}
                  onClick={() => void accept(e)}
                >
                  Accept
                </Button>
              </Unavailable>
            )}
            {e.description && <span className="basis-full text-xs text-text-muted break-words">{e.description}</span>}
          </li>
        ))}
      </ul>
      {/* The form is for whoever can register; anyone else sees its button, unavailable. */}
      {registerReason && (
        <div className="mt-3">
          <Unavailable reason={registerReason}>
            <Button type="secondary" htmlType="button">
              Add term
            </Button>
          </Unavailable>
        </div>
      )}
      {!registerReason && (
        <div className="mt-3 flex flex-wrap items-end gap-2">
          <div className="w-40">
            <Select
              value={kind}
              onSelect={(v) => setKind(v as OntologyKind)}
              triggerProps={{ "aria-label": "Kind of term" }}
            >
              {(Object.keys(KIND_LABEL) as OntologyKind[]).map((k) => (
                <Select.Item key={k} value={k}>
                  {KIND_LABEL[k]}
                </Select.Item>
              ))}
            </Select>
          </div>
          <TextField
            id="ontology-name"
            label="Name"
            value={name}
            onChange={setName}
            error={listed ? "Already listed" : undefined}
          />
          <Button
            type="secondary"
            htmlType="button"
            disabled={busy || !name.trim() || listed}
            onClick={() => void add()}
          >
            Add term
          </Button>
        </div>
      )}
    </Panel>
  );
}

// ─── Categories ────────────────────────────────────────────────────────

function Categories({ addReason }: { addReason: Reason }) {
  const identity = useIdentity();
  const { data, error, refresh } = useSection<Category[]>((signal) => listCategories(identity, { signal }));
  const [name, setName] = useState("");
  const [description, setDescription] = useState("");
  const [busy, setBusy] = useState(false);
  // A category's id comes from its name and a registration replaces the whole row, so a
  // listed name is not registered again, and the add is refused when the name was
  // registered after this list was read.
  const listed = data?.some((c) => c.name === name.trim()) ?? false;
  const add = async () => {
    setBusy(true);
    try {
      const r = await registerCategory(identity, name.trim(), description.trim(), "absent");
      if (r.written === false) toast(`Already registered with this description: ${name.trim()}`, "info");
      else if (r.ignored_args?.includes("if_match_sha256"))
        toast("Saved. The server that answered is older and did not check for an existing category.", "info");
      else if (r.embedded) toast(`Added ${name.trim()}`, "ok");
      else toast(`Added ${name.trim()}, but category search cannot find it: it could not be indexed`, "info");
      setName("");
      setDescription("");
      refresh();
    } catch (e) {
      if (e instanceof ApiError && e.status === 409 && e.code === "PRECONDITION_FAILED") {
        // What was typed stays: the list read again shows the category that took the name.
        toast("A category of this name was registered since this list was read.", "info");
        refresh();
      } else toastError("Failed", e);
    } finally {
      setBusy(false);
    }
  };
  return (
    <Panel>
      <SectionHeading label="Categories" level={2} caption="The categories agents file memories under." />
      <SectionState error={error} loading={data === null} things="categories" onRetry={refresh} />
      {data?.length === 0 && (
        <p className="mt-2 text-sm text-text-muted">
          {addReason ? "No category yet." : "No category yet. Add one below."}
        </p>
      )}
      <ul className="mt-2 divide-y divide-border">
        {data?.map((c) => (
          <li key={c.category_id} className="flex items-center gap-2 py-1.5">
            <div className="min-w-0 flex-1">
              <div className="text-sm truncate">{c.name}</div>
              {c.description && <div className="text-xs text-text-muted truncate">{c.description}</div>}
            </div>
            <span className="text-xs text-text-muted tabular">
              {c.item_count} {c.item_count === 1 ? "memory" : "memories"}
            </span>
          </li>
        ))}
      </ul>
      {addReason && (
        <div className="mt-3">
          <Unavailable reason={addReason}>
            <Button type="secondary" htmlType="button">
              Add category
            </Button>
          </Unavailable>
        </div>
      )}
      {!addReason && (
        <div className="mt-3 flex flex-wrap items-end gap-2">
          <TextField
            id="category-name"
            label="Name"
            value={name}
            onChange={setName}
            error={listed ? "Already listed" : undefined}
          />
          <TextField id="category-description" label="Description" value={description} onChange={setDescription} />
          <Button
            type="secondary"
            htmlType="button"
            disabled={busy || !name.trim() || listed}
            onClick={() => void add()}
          >
            Add category
          </Button>
        </div>
      )}
    </Panel>
  );
}
