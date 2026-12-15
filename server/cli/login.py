"""`loom login | logout | whoami | call | token | connect | pointers | curator | skill |
copy-rule | proposals | review | history | corrections | reports | worklist | holds |
memory | namespace | instructions | repo-group | docs | agent-use | rename-plan | suites |
definitions | learnings | stewardship | tasks | git-hook | runs | guardrails | why |
catch-up | questions`:
use a Loom server from the terminal with the session `loom login` stores. They are the
Python SDK's commands (`loom.cli`), so the CLI and `loom.login()` share one implementation and one
credentials file; `main` hands their arguments straight to the SDK's parser.
Registered here by name only, so `loom --help` lists them."""

from __future__ import annotations

import sys
from typing import Any

SDK_COMMANDS = {
    "login": "Sign in to a Loom server on any browser with a one-time code.",
    "logout": "End the stored session on the server and forget it here.",
    "whoami": "Show who the stored session signs you in as.",
    "call": "Call any operation or API route with the stored session (`loom call --help`).",
    "token": "Make, list and revoke your own tokens for CI and agents (`loom token --help`).",
    "connect": "Print the dashboard link to connect your own Google, Notion or Linear account.",
    "pointers": "Print the code pointer block for the task prompt on standard input.",
    "curator": "Report what in a namespace needs a person, ask a model about chosen proposals, "
    "set its curator mode and name its reminders inbox (`loom curator --help`).",
    "skill": "List and read the server's skills, check a skill folder, save one as a draft, "
    "publish, reject, archive or delete it, write a published skill to a folder, report "
    "which revisions were fetched, and fork another namespace's skill (`loom skill --help`).",
    "copy-rule": "Preview a namespace's copy rule or run it to propose each new match, "
    "consent to its schedule, and list a namespace's rules (`loom copy-rule --help`).",
    "proposals": "List a namespace's pending proposals, read one whole, accept or reject by "
    "the hash of the text that was read, and read or set the namespace's review rule "
    "(`loom proposals --help`).",
    "review": "Read a meeting or chat decision with the quote it was mined from, and confirm "
    "it or withdraw your confirmation by the hash of the text you read (`loom review --help`).",
    "history": "Read what a memory key or a namespace held at another time, or what a run "
    "was served, with what the answer covers (`loom history --help`).",
    "corrections": "List a namespace's corrections, read one, cancel an open one, and accept "
    "or reject a change plan (`loom corrections --help`).",
    "reports": "List a namespace's reports on memories and documents, read, file and settle "
    "one (`loom reports --help`; `loom report` prints a bug report about Loom itself).",
    "worklist": "Print what waits for a person's decision in a namespace, by kind, and one "
    "kind's rows (`loom worklist --help`).",
    "holds": "Place, change, list, read and release a namespace's legal holds, with what each "
    "covers and what a release lets run (`loom holds --help`).",
    "memory": "Preview one change over a set of memories and apply a plan file; preview the "
    "merges of an agent's near-duplicates and merge the clusters named by hash; make a "
    "memory kept for one session, branch or person apply everywhere; list, dismiss and "
    "undecline user corrections (`loom memory --help`).",
    "namespace": "List the namespaces you reach, show and set a namespace's settings, list "
    "and apply its tune drafts, and take a namespace up (`loom namespace --help`).",
    "instructions": "Render one instruction file into the files other coding agents read, "
    "and check the copies for drift (`loom instructions --help`).",
    "repo-group": "List, set and delete the repository groups of an org: named sets of code "
    "namespaces a maintainer of every member edits (`loom repo-group --help`).",
    "docs": "Loom's documents from a terminal with the stored session (`loom docs --help`; "
    "`loom knowledge`, in the server package, manages their sources and schema checks).",
    "agent-use": "Print how coding agents used the code index, one row per repository "
    "(`loom agent-use --help`).",
    "rename-plan": "Print the code index's plan to rename a definition, or with `--patch` "
    "the whole diff for `git apply` (`loom rename-plan --help`).",
    "suites": "List and read a namespace's regression suites, publish one from a file, retire "
    "one, dismiss draft cases, and read or record the results of its cases "
    "(`loom suites --help`).",
    "definitions": "List the names whose definitions in a namespace differ, and record by hash "
    "that two both apply or that they disagree, or withdraw that record "
    "(`loom definitions --help`).",
    "learnings": "List the candidates that wait for review in a namespace, read one whole, "
    "and accept, reject or rewrite it, a curator's draft by the hash of the text read "
    "(`loom learnings --help`).",
    "stewardship": "List who answers for a namespace's shared memories and documents, read "
    "one with its reviews, assign a steward, and record a review by the hash of the content "
    "read (`loom stewardship --help`).",
    "tasks": "List the tasks of an inbox or the ones you posted, read one with a weekly "
    "reminder's counts, and accept, complete, dismiss or reassign it (`loom tasks --help`).",
    "git-hook": "Add or remove the opt-in Loom-Run commit trailer hook in a repository, and "
    "say whether it is installed (`loom git-hook --help`).",
    "runs": "List your active runs and a PR's runs, read one run whole, grade a closed run "
    "and retract a run's credit (`loom runs --help`; `loom history run` prints the text a "
    "run was served).",
    "guardrails": "Show, set and clear the extraction rules of an org or a namespace, and "
    "list, add, remove and sweep the patterns a namespace never saves "
    "(`loom guardrails --help`).",
    "why": "Print why lines of a file exist: the merged pull requests that last changed them, "
    "the runs behind each and the decisions linked to the file (`loom why --help`).",
    "catch-up": "Print what merged in a folder, a file or a symbol since your last catch-up "
    "there, with the runs behind each pull request (`loom catch-up --help`).",
    "questions": "List the agent questions for you, read one, answer it or dismiss it "
    "(`loom questions --help`).",
}


def run_sdk_command(argv: list[str]) -> int:
    try:
        from loom.cli import main
    except ImportError:
        print(
            f"loom {argv[0]} needs the Python SDK: pip install clickhouse-loom "
            "(from a clone: pip install ./sdk/python)",
            file=sys.stderr,
        )
        return 1
    return main(argv, prog="loom")


def add_login_parsers(sub: Any) -> None:
    for name, help_text in SDK_COMMANDS.items():
        sub.add_parser(name, help=help_text, add_help=False)
