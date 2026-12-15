# Grade runs from CI

A pipeline that starts an agent session grades the session's runs once its own check has
passed or failed. `run.grade` writes the verdict on every closed run of the session, and
`run.revision_runs` then shows it beside the revision of each fact the session was
served. The job can also post the checks it ran on the session's runs. This guide covers
the token the job needs, where the session id comes from, the grading call and its
answer, how to read the result and how to post checks.

The commands use one set of example names: the namespace `alice-home` holds the run, the
team namespace `team-metrics` holds the fact `metric/active-users`, the session is
`build-4821` and the check is `https://ci.example.com/builds/4821`.

## What it is for

A pipeline grades the runs of a session it started: it knows which session it ran and
whether the result held up. A session a person drives is graded by that person
([a person's session](#a-persons-session)).

## What the pipeline needs

- A token with the `writer` role on the namespace that holds the run, and the `viewer`
  role on the team namespace for
  [the read of what the session was served](#see-the-grade-on-what-the-session-was-served),
  which is refused to a token narrowed to a user or a session.
  [Headless bots](headless-bots.md) and
  [bots and CI jobs](without-the-dashboard.md#bots-and-ci-jobs) say how a job signs in.
- A server that serves `run.grade` and `run.revision_runs`, and `run.progress` with
  `checks` to [post checks](#post-checks-from-ci). All three are experimental
  ([status](../reference/status.md)).

## Where the session id comes from

`run.grade` addresses every closed run of one `session_id`. The pipeline learns that id
in one of three ways:

1. **The pipeline's own client chooses it**: `session_id` on `run.begin`, or
   `agent.run.scope(goal=..., session_id="build-4821")` in the Python SDK.
2. **A coding agent the pipeline runs headless.** The plugin's hook stores the host's
   session id as the run's `session_id`. The pipeline passes the id in where the host
   takes one, or reads it from the host's machine-readable output.
3. **Neither.** The pipeline puts a marker in the first 2,000 characters of the first
   prompt, which the hook stores as the run's goal. It then finds the run by that marker
   and grades it by `run_id`:

```console
$ loom call run.list namespace=alice-home agent='*' q=build-4821 fields:='["run_id","session_id","status"]'
```

`loom call` sends its own agent name, `loom-cli`, with every call, and `run.list` keeps
one agent's runs, so each `run.list` on this page names every agent with `agent='*'`.

## Grade the session

```console
$ loom call run.grade namespace=alice-home session_id=build-4821 grade=pass source=ci ref=https://ci.example.com/builds/4821
```

The answer says what the call did:

| Field            | Meaning                                                                               |
| ---------------- | ------------------------------------------------------------------------------------- |
| `graded`         | The runs whose grade was written.                                                     |
| `run_ids`        | The ids of those runs.                                                                |
| `skipped_active` | The session's runs that are still open. A run is graded after it closed.              |
| `unchanged`      | The closed runs that already carried this grade with the same source, reason and ref. |

- **Grade after the session ended.** An open run is skipped. A run its client never
  completes is closed by the server after the idle time
  ([a run its client never completes](../features/runs.md#a-run-its-client-never-completes)),
  and a grade lands on it from then on.
- **A repeat is safe.** The same call sent again changes nothing and counts in
  `unchanged`. Another verdict, source, reason or ref replaces the grade.
- **Not graded** is `graded` and `unchanged` both 0: the job fails, or grades again
  later.

## Check the grade

```console
$ loom call run.list namespace=alice-home agent='*' session_id=build-4821 fields:='["run_id","status","grade","grade_source","grade_ref"]'
```

Each run of the session lists its `grade`, the `grade_source` and the `grade_ref` the
call sent.

## See the grade on what the session was served

```console
$ loom call run.revision_runs namespace=team-metrics key=metric/active-users run_namespaces:='["alice-home"]'
```

The run counts under the revision of the fact it was served, with its grade
([what an item's revisions were served to](../features/runs.md#what-an-items-revisions-were-served-to)).
Without `run_namespaces`, the run counts under `runs_elsewhere` and takes no grade
([runs stored where the call did not read](../features/runs.md#runs-stored-where-the-call-did-not-read)).
A named namespace the caller may not read refuses the call. A run in a namespace the
call did not name is counted and never graded or listed.

For a coding-agent plugin's session the grade shows under the revisions the hooks'
context packs served. What the model read over MCP is under the MCP session's own run,
which holds no grade
([what each client records](../features/runs.md#what-each-client-records)).

## Post checks from CI

The job posts each check it ran to a run of the session with `run.progress` and
`source` `ci`, beside the grade or without one. Find the run ids as above, then:

```console
$ loom call run.list namespace=alice-home agent='*' session_id=build-4821 fields:='["run_id","status"]'
$ loom call run.progress namespace=alice-home run_id=<run_id> checks:='[{"check_id":"build-4821-pytest","name":"pytest","result":"pass","command":"pytest -q","summary":"212 passed","source":"ci","requirement":"R2"}]'
```

A job that builds a pull request finds the runs that produced it instead, each with its
`run_id` and `namespace`, and posts to each run in its own namespace
([runs of a pull request](../features/runs.md#runs-of-a-pull-request)):

```console
$ loom runs --pr 851 --repo github.com/acme/api --json
```

- **One check per id.** A `check_id` the job derives from its build and the check's
  name (letters, digits and `._:/-`, at most 64) makes a re-run of the job store one
  check, not two; the answer's `checks_recorded` counts the ids stored.
- **Closed runs too.** A check lands on a run whatever its status, so the job posts
  after the session ended, as it grades. It changes nothing of the run's live state.
- **Requirements.** When the run's caller set requirements, `"requirement": "<id>"` on
  a check names the one it covers, and `run.get` marks the requirement covered once a
  check naming it passed and no later check of the same name failed.
- **The token.** It needs the `writer` role on the namespace that holds the run; a run
  the token cannot read answers 404, and so does one the list shows only as presence
  (`presence_only` true).

`run.get` lists the run's checks by name with the newest result and how many in a row
ended the same, and its newest checks with the principal that posted each
([checks](../features/runs.md#checks)).

## A person's session

The runs that hold no grade yet, the open ones included:

```console
$ loom call run.list namespace=alice-home agent='*' grade=ungraded
```

A person grades a closed one of them, whose `status` is not `active`, with `run.grade`
addressed by its `run_id`, or with the grade control the dashboard shows on a closed run.

## What no client does

No plugin grades a run, and none guesses what a session relied on: a hook closes its run
with no outcome and names no memory as relied on. A grade comes from whoever can judge
the result.

## Related

- [Runs](../features/runs.md#graded-runs): what a grade counts toward.
- [Use Loom without the dashboard](without-the-dashboard.md): `loom call` and its
  arguments.
