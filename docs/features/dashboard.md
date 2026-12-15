---
description: Inspect agent memories and runs, review conflicting facts, and manage access from the dashboard served by your Loom instance.
seo:
  title: Self-hosted agent memory dashboard
---

# The dashboard

The dashboard is a React single-page app the Loom server serves at its root URL. It calls the same operations agents call,
with the signed-in person's token, so it shows what that person may read and nothing more. It is where people decide
what Loom leaves to them: conflicts, proposals, triaged tasks, grant requests and policy modes.

![The Memories view of the dashboard](../images/dashboard-memories.png)

## Serving it

The server serves the built bundle from `frontend/dist/`. Without a build, every dashboard
page answers **503** with `Dashboard not built. Run npm --prefix frontend run build or
use the published Docker image.`

The server origin is the dashboard: open `http://localhost:7777/`, and a page's URL is
the origin plus its path (`<server>/settings`). The API (`/v1/*`), MCP (`/mcp`), OAuth
(`/oauth/*`, `/.well-known/*`) and the bundle's own files (`/assets/*`) keep their paths;
no page uses them.

| How you run Loom                | What to do                                                                                     |
| ------------------------------- | ---------------------------------------------------------------------------------------------- |
| The published Docker image      | Nothing: the image's frontend stage runs `npm ci` and `npm run build`.                         |
| From a checkout (`make server`) | `make frontend-build` (or `npm --prefix frontend run build`) once, and after frontend changes. |
| Working on the frontend         | `make frontend-dev`: a Vite dev server on `:5173` that proxies `/v1` and `/mcp` to `:7777`.    |

`LOOM_DASHBOARD_REDIRECT_URL`, when set on a deployment that requires auth, makes a dashboard page load
redirect (302) to another entry point instead, for a Loom that sits behind an
aggregating front end. `/me`, where a sign-in lands with its token in the URL
fragment, is the exception: it always serves the page, so the token never
follows the redirect to another origin.

## Signing in

Sign-in depends on the deployment's identity mode:

| Deployment                                                                    | What the person sees                                                                                                                                                                                                                                                                |
| ----------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Auth off (`LOOM_AUTH_REQUIRED=false` or `LOOM_IDENTITY_PROVIDER=single-user`) | No sign-in and no **Sign out**; boot forgets a token a past sign-in left here, without ending its session. The page acts as the single user (`you`, in `LOOM_SELF_SIGNUP_ORG`) every call without a token acts as, and the picker lists that user's namespaces. A laptop mode only. |
| Auth on, password accounts                                                    | **Sign in** with an email or namespace and a password; the server mints the token and the page stores it without showing it.                                                                                                                                                        |
| Auth on, `LOOM_SELF_SIGNUP=open`                                              | A **Sign up** tab creates an account on a fresh namespace.                                                                                                                                                                                                                          |
| Auth on, `LOOM_OAUTH_LOGIN_PROVIDER=oidc`                                     | One **Sign in with SSO** button to the identity provider ([single sign-on](../operations/sso.md)); no password or sign-up form.                                                                                                                                                     |
| A token minted with `loom mint-token`                                         | Open `<server>/me#token=<jwt>`, the sign-in landing page, which never redirects. The page scrubs the token from the URL and asks to confirm the account it names, unless it names the account already signed in. A `?token=` query is ignored and removed.                          |
| Behind a reverse proxy that adds `Authorization`                              | The page sends no token of its own; the proxy's header authenticates every call.                                                                                                                                                                                                    |

A `#token=` link signs this browser in as whoever the token names, so the page stores one
without asking only when it answers the SSO sign-in this tab started from the sign-in screen
within the last ten minutes, or when it names the same subject and org as the token already
held. The sign-in screen sends a nonce it keeps in the tab to `/oauth/sso?n=<nonce>`, and
the server hands it back as `/me?n=<nonce>#token=<jwt>`; a token without that nonce, such as
one from an SSO sign-in started by typing `/oauth/sso`, is not the tab's own. Any other
link's token is first asked about with whoami: one the server refuses is dropped without
asking, and one it accepts waits on a screen that names the account the server says it signs
in as, and the account the browser is signed in as: **Sign in as …** stores it, and
**Cancel** drops it and keeps the session the browser had. Until then the token is held only
in the page's memory. A same-account token is stored only once the server accepts it, so a
refused one leaves the held token as it was. `/me?sign_in=sso` opens a sign-in screen that
starts SSO by itself with a nonce of that tab's own when a Loom page sent the browser there
(the server reads the load's `Sec-Fetch-Site`, or its `Referer` from a browser that sends
none); from another site, or typed, it shows the **Sign in with SSO** button. **Sign in in a
new tab** on the session-ended card opens it, and so does **Start again** when the server
could not finish an SSO sign-in. A `#token=` link behind a proxy that adds `Authorization`,
or with auth off, is dropped without asking.

`loom init --agent NAME` signs an agent up on its own and prints a claim code a person enters
once at `/oauth/agent-claim`, with a password of their own, to claim the namespace; they then
sign in here with the namespace name and that password. The token sits in the browser's local
storage; a stored token the server refuses (expired or revoked) ends the session on the next
call, from any page, and so does another tab dropping the token; a sign-out in another tab
reloads this one to the sign-in screen instead. Mid-session a card among the toasts says so,
over any open dialog (a pointer reaches it at once; a keyboard user closes the dialog to reach
it), and the page stays as it is. **Sign in in a new tab** signs in there, and this tab uses
the new token: a token another tab stores for someone else reloads the page as soon as the tab
hears of it, and no call of this page goes out under it; for the same person, the card goes
away once the server accepts the token. **Reload** signs in in this tab instead. While the page
loads, a refused token shows the sign-in screen saying the session ended. When that token was a
sign-in session's, with SSO on, the screen starts the sign-in again by itself (once in five
minutes per tab), so a person still signed in at the identity provider returns to the page they
were on. A minted token, and a refused `#token=` link, wait for a click instead, since either
may be the way in while the identity provider is down. **Sign out** forgets the token here, and
ends the server-side session of a sign-in session's token (the dashboard's SSO token, or a
`loom login` access token opened with `#token=`). A minted token opened with `#token=` is only
forgotten here: it may be the one a CLI or CI job uses.

## The pages

The left rail groups pages into Context (Memories, Review queue, Library, Skills, Profile), Agent activity
(Conversations, Runs, Tasks), and Sources (Repositories). Documentation and Settings
sit below the rail. On a phone, Memories, Library, and Runs are in the bottom bar, and
**More** opens the other pages in the same groups. The header selects the namespace.
The account menu names the organization. Every page has a shareable URL.

| Page                         | URL                   | What it is for                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| ---------------------------- | --------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **Profile**                  | `/profile`            | The always-loaded context every AI client receives (`profile.*`), which clients read it and how (`profile.activity`).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| **Memories**                 | `/memories`           | Browse and search the namespace's memories, open its [guide](namespaces-and-sharing.md#a-namespaces-guide) from the header, with its history (who changed it, when and why); open one to see its versions, provenance and verification, add or edit, bring an earlier version back (**Restore this version** under its **History** shows that version's text and writes it as a new version over the one shown; a redacted version offers none, and the guide's history has **Restore** beside each earlier revision: [bringing an earlier version back](memory/history-and-provenance.md#bringing-an-earlier-version-back)), and restore a deleted one within its recovery window. Under **History**, **As recorded at** and **About the date** with **Show** read what the memory held then, in place of the version list, with what the answer covers ([past-time reads](memory/past-time-reads.md)); the two times stay in the address, and **Today** returns to the version list. **Show** under a memory's **History** also switches the list behind it to that time, and **Today** switches it back. **Another time** above the list (on a phone, in the row the **Filters** button opens) takes the same two times and lists what the namespace held then, in key order, a page at a time with **Load more**: each row says when its version was recorded and whether the key changed or was deleted since, a redacted or withheld row shows no text and says which, the list does not refresh itself, and search, the status filter and recently deleted are off until **Today**. Its **Insights** button opens the [Ask AI panel](#ask-ai) on its starters, which read the namespace as a whole. **Expire by filter** in the header (not on a phone) sets an expiry, and under **At expiry** what the expiry does, on the memories of one agent that a tag, a type, a key prefix or a creation date selects: **Preview** lists them with the pinned, verified and file-rule ones marked, pinned and verified memories are left out unless their boxes are unticked, and the write is offered only for the request that was previewed. It is for someone who can write in the namespace and stays in view, unavailable with the reason, for anyone else ([bulk expire](memory/retention-and-erasure.md#writer-set-expiry)). Ticking memories puts **Pin**, **Change…**, **Expire…** and **Delete…** in the toolbar for someone who can write in the namespace. **Change…**, **Expire…** and **Delete…** open a review that takes a reason, for a change what it sets (the paragraph on **Change…** under this table) and, for an expiry, how long until the memories expire and, under **At expiry**, what the expiry does: **Preview** reads exactly the ticked memories, each under its own writer, and lists them with the pinned, verified and file-rule ones marked and what the write would do to each. A memory written since the page listed it is refused there, to be read and ticked again. The write changes only the memories the preview answered, each at the version it showed, and says what happened to each; one written since is refused and listed under **Changed since the preview**, where **Preview again** reviews the memories that were not changed. A review takes memories of at most ten writers, and a preview older than ten minutes is made again before it is applied. A deleted memory can be restored for 14 days. A search hit opens in the namespace it was read in; a passage hit, a piece of a conversation with no memory of its own, is a preview that opens nothing and says so. For someone who can write there, an empty namespace, when the account reaches only its personal one (with auth off, any empty namespace), shows **Getting started** above the list, and it comes back on later visits, as one line with **Continue** once the namespace holds memories, until it is hidden or every step is done: connect an agent (the token form opens in place; the step ticks at the token's first call or an agent's first memory here), the first memory, and, for whoever can set them, the models while none is set (the list says all set only once they are; after both steps are done, **Settings** › **Models & keys** sets them). Each step ticks from what Loom holds; **Hide** keeps it hidden for that account and namespace in this browser. |
| **Recall** (tab of Memories) | `/recall`             | "Why did this rank here": the rows the Memories list shows for a query with no filters set, in its order (keyword matches newest first, then `memory.search` hits with their ranking terms), and read past searches with every key and score they returned (`memory.search_trace_log`). With a time chosen (`?known_as_of=`, `?as_of=`) the search reads what the namespace held then: each hit shows when its version was recorded, what happened to its key since and whether it matched by meaning or by words, and the keyword list is not shown. The scope picker beside the query chooses what the search reads: **This namespace** (the default, the request the Memories list sends) or **This and the ones you took up**, which sends `namespace_scope: "taken_up"` and shows, below the scores, the hits of the namespaces you took up: under each namespace, each hit with its key, value, author and similarity, then the namespaces the search did not read and any part of the answer that is missing. A key of another namespace is text: switch to that namespace to open it. The second value is unavailable, with the line "You have taken up no other namespace", when your namespace list shows none taken up, and with "A search at another time reads this namespace alone" while a time is chosen. A server that refuses the value returns the picker to **This namespace**, searches again without it and says "This server does not take that scope" with the server's message and the request id. A search that abstained or found nothing offers **Report missing knowledge…**, which files a report that names the search ([knowledge reports](knowledge.md#knowledge-reports)).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| **Copy rules**               | `/copy-rules`         | A tab of Memories: the namespace's [copy rules](namespaces-and-sharing.md#copy-rules), its saved criteria for copying memories into it from another namespace, each with what it selects, its owner, its revision and its schedule. A rule's owner adds, revises, enables, pauses, schedules, runs and deletes it; a writer previews what a run would propose, and the page lists what each rule's last scheduled run did and the past previews and runs. See [Copy rules](#copy-rules).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| **Review queue**             | `/admin/review_queue` | Conflicts, learnings, auto-resolved memories, exceptions, proposals, skill drafts, document drafts, duplicates, definitions, stewardship, schema checks, problem reports, the curator's view and corrections, a tab each ([the Review queue](#the-review-queue)). See [conflicts and refusal](memory/conflicts-and-refusal.md).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| **Library**                  | `/library`            | Knowledge documents in the namespace, **My files** and the collections: add, preview, edit, move and delete them, and find a passage in them ([the Library](#the-library)). See [knowledge](knowledge.md).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          |
| **Checks** (in the Library)  | `/library?checks=1`   | The document check of the namespace shown, opened by the Library's **Checks** button (`knowledge.inspect`): broken and unusable anchors, broken links to Loom documents and sources that are gone under Links and anchors, the repositories whose marks were mostly confirmed under Repositories, and near-duplicate sections and documents or sections over their size budget under Content. Each finding lists its places, each opening its document, and **Load more** pages the rest (`finding` with `sample_cursor`). A rule that did not run reads `Not checked:` with its reason, never as clean, and shared boilerplate is dimmed and not counted. **Leave out of content checks**, on each place of a content finding and in a document's preview, keeps that document out of the content checks (`knowledge.update_metadata` with `check: false`; a writer). A repository's card has **Check documents**, which runs the check of its trunk code namespace when pressed, never on its own, and opens it here. See [the document check](living-documents.md#the-document-check).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| **Skills**                   | `/skills`             | The skills the server and your namespaces hold (`skill.list`), each on its own page with its text and files (`skill.get`), a check of a folder against the package rules (`skill.check`), a draft saved from the editor or a folder (`skill.save`), a fork to another namespace (`skill.fork`), a delete (`skill.delete`), and an administrator's review of a draft: publish, send back or archive (`skill.decide`), and which revisions of a skill were fetched (`skill.usage`). See [Skills](#skills).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| **Conversations**            | `/conversations`      | Stored conversation threads, replayed turn by turn (a writer renames a thread; **Delete my session** deletes one for good, for its writer or an admin), searched by words, an exact phrase or meaning, or only your own sessions, each hit opening the turns around it (`?ref=`), and the saved session briefs, which a writer forgets. See [conversations and sessions](conversations-and-sessions.md).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| **Runs**                     | `/runs`               | Two tabs. **Active**, the page's first, is the board of your runs and other people's in the namespaces you read, with their state, overlaps and open questions, and **Compare** for 2 to 4 of them ([on the dashboard](runs.md#on-the-dashboard)); the sidebar's Runs entry counts your runs that need you. **History** (`?runs_tab=history`) is the run ledger of the selected namespace: goal, how it ended, what it relied on and wrote, and in the replay its live state, summary, checks and requirements, commits and PRs, intents, decisions and questions, what it recalled, observed and cost, and what it read: the revision of each item and what the agent reported relying on; a writer grades a closed run by whether it held up. The address carries the open run (`?run=<id>`, with `run_namespace` for a run of another namespace), so a link, a reload and Back reopen it ([a link to a run](runs.md#a-link-to-a-run)), and a run with a session links to that session's code lookups. The address also carries a request, to show what it served (`?request=<id>`), a served item, to list the runs that were served it (`?served_key=<key>`, with `served_kind` for a document or a skill), and an agent, to list its runs (`?agent=<name>`); each opens History. The run detail opens over either tab. See [runs](runs.md).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| **Tasks**                    | `/tasks`              | The task inbox board. Tiles count what needs a person (triage, blocked on a person, failed, leases about to end); rows group as Triage, To do, In progress, Waiting, Closed, as a list or a board, with Accept / Won't do inline; the panel's buttons or a drag onto another group move a task. A [weekly reminder](../architecture/stewardship.md#reminders) shows the counts of the moment it was posted, the accounts that should act and a link to the Stewardship tab, and offers two moves, Dismiss and Cancel. When the namespace had sources with withheld copies it says how many and when the first deletion is due, with a link to the Library's Sources section of that namespace. A fifth tile counts the questions agents asked the person across the namespaces they read and opens the inbox of the oldest; a question's panel shows its options, precedents and asking run, and answers or dismisses it ([answering on the Tasks page](tasks-and-decisions.md#answering-on-the-tasks-page)). A task's `http(s)` origin is a link. See [tasks and decisions](tasks-and-decisions.md).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| **Repositories**             | `/repositories`       | Indexed code repositories, each with Health, Explore, PR packs, Access and Agent use tabs, the open one in `?tab=` (the Health tab: each language's coverage [tier](code-index/overview.md#language-support), the languages searched only as text and the command that re-reads one not re-read yet; [the Agent use tab](code-index/agent-use.md#the-agent-use-tab): how coding agents used the index); a session's code lookups at `/repositories?session=<id>`, opened from the Agent use tab or a run ([a session's timeline](code-index/agent-use.md#a-sessions-timeline)); a PR's change diagram and a symbol's calls diagram to copy as Mermaid ([draw a diagram of a change](../guides/diagram-a-change.md)); the org's repository groups, which their maintainers create and edit, with Request access on a member you cannot read ([repository groups](code-index/repositories.md#repository-groups)); and the org's trackers; a branch's admin re-indexes it after one of its commits. An opened repository lists its documents and their sources, each with its last sync; a source's name opens its settings, who reads its copies, its sync state and the documents it wrote (`knowledge.source.inspect`), and a caller with the role the [sources table](knowledge.md#document-sources) names adds, checks, edits, syncs, rotates and retires a source there. Under the documents, **Markdown files as documents** shows whether the repository's Markdown files are documents too, how many and at which commit; its maintainer turns that on or off and sets the paths, the link template and the anchor options there ([Markdown files as documents](code-index/repositories.md#on-the-repositorys-card)), and its **Documents** panel lists the files with their stale sections by commit ([living documents in the dashboard](living-documents.md#repositories)). Here and in the Library's **Sources**, a source's details and **Add a source** word who reads its copies from the rule the server states, and Add stays off until a check's answer states one ([who reads a source's copies](knowledge.md#who-reads-a-sources-copies)). On the Explore tab each result has **Docs covering this file**, and an opened symbol **Docs covering** its name: the document sections that cover it, nearest first (`knowledge.covering`, asked as the namespace picked at the top), each with the anchor that ties it to the code, its mark's class and note, and why coding sessions' file hook does not offer it when it does not; a section opens its document in the Library, and a repository's own file at its code host ([`loom docs covering`](living-documents.md#from-a-terminal-loom-docs-covering)). See [code index](code-index/overview.md) and [tracker](tracker/overview.md).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| **Settings**                 | `/settings`           | **Tokens** (one form for every token: what it reads, where it saves, its expiry; the setup for each MCP client or a script; the list, with what each token reads); **Memory** (`?tab=memory`: patterns never to save, each added as text to find or as a regular expression, with a sweep of the memories it already matches, seeding memory from a document, and the webhooks that receive its memory changes and their deliveries); **Structure** (`?tab=structure`, on a memory namespace: the record schemas, each one's records, as they stand or as they were at a chosen time, when the table adds a **Recorded** column with when each record's version was recorded and "no stated date" beside it on a record whose period is counted from its first write, and disagreements with the record each disagreement superseded, the profile schema, the graph ontology, the entity identity panel (names, decisions, automatic joins and the upgrade's separations: [correcting identity](entity-graph.md#correcting-identity)) and the categories; an admin registers and approves schemas, sets or clears the profile schema, accepts and adds ontology terms and records identity decisions, a writer adds categories); and **Models & keys** for a platform admin.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |

Open **Namespaces in your org**
(`/spaces`, the namespaces you manage and the org's public namespaces to join, with each one's
[guide](namespaces-and-sharing.md#a-namespaces-guide) summary, and the guide itself for
a namespace you belong to) from the namespace picker. Open **Graph** (`/graph`) from
an entity to see its connections; the Inspector's Identity section shows which stored
names are that entity, and `/graph?seed=<name>&panel=identity` opens it. See
[entity graph](entity-graph.md) and [correcting identity](entity-graph.md#correcting-identity).

**Memories** lists and counts memories across the users and sessions your token can
read. If its [read scope](../concepts/identities-and-namespaces.md#read-scope-inside-a-namespace)
requires a user or session it does not name, enter the requested **User id** or
**Session id** and choose **Show memories**. Use the session id the agent saved the
memory under.

In a memory's drawer, an **Edit** or the **Restore** of a superseded memory that a
required regression suite refuses is shown as a notice in place: under the text field of
the edit, or under the Status row of the restore. The editor stays open with the text as
typed, and a superseded memory keeps showing the text its restore would write. The
notice names the held key, the suite and its revision, the state of the suite's checks
for that text, and the **Content hash** results are recorded under, with **Copy hash**.
For a memory in the namespace the page shows, an administrator of that namespace reads
there to record passing results for the hash from a runner
(`knowledge.suites.submit_results`) and gets a link to the suite's page and one to
[how a runner records results](regression-suites.md#record-results-from-a-runner);
anyone else, and anyone reading a memory from another namespace, reads that an
administrator records them. A token narrowed below the namespace is shown no state, and a refusal that serves
no hash shows the server's sentence, which names the read that answers the hash. Where
the refusal served a hash, the administrator who gets the link also has **Show the
cases** under the notice. Nothing is read until it is pressed, and closing it and
opening it again reads again. It shows the suite's state for the held hash and its
cases as a proposal's review draws them, with "No results are recorded for this hash
yet." when none is. A read that fails says "The results could not be read." with the
reason and **Retry**, and a server a release behind says that it cannot show the cases
yet. The notice stays until the edit closes, a later attempt succeeds or fails for
another reason, or the drawer moves to another memory. See
[requiring passing results](regression-suites.md#require-passing-results).

In the Library, **Add document** with pasted text that a required regression suite
refuses keeps the form open with the title, the address and the text as typed, and shows
the same notice above its buttons, with the document's address in place of a key. An
administrator of the place the document goes to, when that place is the page's namespace
or a shared collection, reads there to record passing results for the hash from a
runner, under the document's address (`knowledge.suites.submit_results` with
`source_uri`), and gets the link to the suite's page, which for a collection opens that
collection's suites, and **Show the cases** as under a memory's notice; anyone else
reads that an administrator records them. The notice stays while the person types. Each
**Add** starts without it, so a second refusal is announced again, and it is never drawn
beside an error line: a link refused before sending or an error from another tab shows
alone.

A file is read by a job, so a held file's line reads "Held by a required regression
suite:" followed by the server's sentence, which names the address, the suite and the
hash, and the file stays chosen. In an upload of several files the held file's row
carries that line and the badge **Held by a suite** beside the rows of the files that
were stored. The summary counts it as held by a suite, apart from the failed ones, and
**Retry failed** does not send it again: it is stored when it is uploaded after results
exist for its hash. See
[requiring passing results](regression-suites.md#require-passing-results).

The drawer's **History** lists a memory's newest 20 versions. **Show older versions**
reads the next 20, beside a line that says how many are shown ("Showing the newest 20
versions"), and the header counts the versions only once all of them are loaded. A page
that fails says "Older versions could not be read." with the reason, keeps the rows and
offers **Retry**. A version is labelled **Current** or by the time it was written; the
list shows no version number
([versions](memory/history-and-provenance.md#versions-memoryhistory)). Under a version
that is not a delete, the list says the period its text holds for: "Holds from {time}
({basis})", then "to {time}" where the period has an end, with the basis in words ("date
stated", "counted from its first write" or "the event date it carries"), or "Holds from
an unknown time to {time}". A version that corrects a past period carries the mark
**Amended period**
([corrections of a past period](memory/past-time-reads.md#corrections-of-a-past-period)).
A redacted version reads "Redacted:" and its reason, or "Redacted: removed when the
memory expired" for an expiry that removed the text
([scrubbing history](memory/history-and-provenance.md#scrubbing-history-memoryredact)),
and a retired one reads "Retired" and the time.

The answer under **As recorded at** and **About the date** carries the same period line
and the same redaction line. Under **Another time**, once a record time is chosen,
**Changed since** lists what changed in the namespace after that time
([what changed between two times](memory/history-and-provenance.md#what-changed-between-two-times-memorychanges)).
Its filter row has **Until**, a day, then **Agent**, a select that opens on **Every
agent**, and beside **Load more** it reads "Showing 200 of 320": the rows listed, of the
keys that changed. A list the filters empty says which of them narrowed it: one agent,
the kinds chosen or an end to the period.

**Change…** on ticked memories opens the review that **Expire…** and **Delete…** open,
with a **Change** choice of **Label**, **Lock** and **Lower confidence**. A label takes
tags and a **Mode** of **Add**, **Replace all** or **Remove**. A lock is **Read-only**
or **No delete**, lasts **Until unlocked** or **For** a chosen time, and needs a reason,
which is stored as each memory's lock reason; only a namespace admin unlocks a memory. A
lowering takes **Multiply by** or **Subtract** with an **Amount** from 0.01 to 1, and
**Not below**, from 0 to 1, under which no memory ends. The preview lists what the write
would do to each memory, a lowering with a **Confidence** column that shows each
memory's confidence and what it becomes. The write button reads **Apply to** and the
count of memories, and is unavailable with "No selected memory can be changed." when no
previewed memory would change. A token narrowed to one user or session sees **Change…**
unavailable with the reason. **At expiry**, in **Expire…** and in **Expire by filter**,
chooses what an expiry does: **As set on each memory**, **Remove**, **Lower its
confidence** or **Remove its text**, each with one line under the select that says what
happens ([bulk expire](memory/retention-and-erasure.md#writer-set-expiry)).

The drawer of a memory the whole namespace shares has **Schema check** under its other
sections, with the state, the findings, **Run check**, **History** and the admin's
controls that a document's preview shows in the Library. It reads when it is opened, so
opening a memory reads no check, and one user's or one session's memory and a sensitive
memory have no such section. See
[schema checks](../architecture/schema-checks.md#in-the-dashboard).

The **Status** filter of Memories has **Verified by another person**: the memories a
person other than their writer verified at their current text
([reviewed rows only](memory/search-and-ask.md#reviewed-rows-only)). The search applies
this filter, so the choice shows rows only for a search:

- **No search typed.** The list shows no row and reads "Search to see the memories another
  person verified".
- **A search.** The list holds the ranked hits that pass. Keyword matches are hidden while
  the filter is on, and a line under the search box says so; the list has no pages.
- **Nothing passes.** "No memory here was verified by another person", with **Clear search**.
- **Not applied.** A server a release behind names the filter in `ignored_args`. The page
  shows none of its hits and says "This server did not apply the filter."
- **Reviews not read.** When the search could not check the reviews, the page shows no
  memory, says "Reviews could not be checked, so no memory is shown." and offers **Retry**.
  A search that failed offers **Retry** too.

A Memories search whose answer is missing a part shows "Part of this answer is missing:"
over one line for each cause, above the hits it did find. Recall, the Library's **Find a
passage** and the [Ask AI panel](#ask-ai)'s **Worklist** card show the same notice. The
search an opened report names lists the same lines in a row labelled **Degraded**, with
no such sentence over them.

A memory that a repository's instruction file carries
([instruction-file refs](../architecture/memory-architecture.md#instruction-file-refs))
shows a badge on its row, one per repository: "In AGENTS.md · acme/widgets" while the
file holds its current text, "AGENTS.md has an older wording · acme/widgets" after the
memory changed (Loom serves it there until the line is updated), and "Declined in review
· acme/widgets" for a line a reviewer refused. The badge's tooltip names the commit. The
**Status** filter has **In an instruction file** and **Declined in review**, which list
those memories; a server a release behind serves no badge and ignores the filter, so the
filter then lists nothing. A marker pasted into the search
(`loom:` followed by 12 and 8 hex digits) lists the memory that carries it in the current
namespace, or says "No memory in {namespace} carries this marker." with a hint to switch
namespace. A memory's panel has **Copy id**, and its edit form warns when an instruction
file carries the memory: the next plan rewrites that line.

A search hit that is a definition whose name another live definition holds with different
text shows a badge: on its row of a ranked search in Memories, beside its suggested use in
the header search and in the Recall tab, and under **Why this result**. The badge reads
**Disputed** (nobody decided between the definitions), **Disagreement confirmed** (a
reviewer confirmed that they disagree), **Alternatives** (each declares another team,
product or period) or **Both apply** (an admin recorded that both apply). No badge shows when the
dispute was not read or when no other definition holds the name. Under **Why this
result** and in the Recall tab, **Other definitions** opens the list: what this definition
applies to, then each other definition with its key, its writer, what it applies to and
its text (or "Its text is not shown." when the search serves none), one line that says
what the state means, a line that says the list may not be complete when a definition
or part of its text is left out, and **Open in the Review queue**, which opens the Definitions tab filtered to the name. The list
marks no definition as the right one. In the Review queue's Definitions tab a name nobody
decided reads **Disputed** too, and a name an admin allowed reads **Allowed**.

On the Definitions tab each definition of a name that differs shows who wrote it and how
it entered memory ("Written by …"), its source when it has one, as plain text, and one
chip for each open problem report the server serves the reader about the text on screen,
with the report's kind and state: every report for an admin, the reader's own for anyone
else. **More reports** follows the chips when more exist than the twenty listed, and one
line under the list says when the reports could not be read, with **Read them again**.
**Report a problem…** on a definition opens the [report dialog](../architecture/knowledge-reports.md#dashboard)
for the row saved for the whole namespace: it files nothing when the definition changed
since the list was read, and the names are read again when it closes. It is unavailable,
with the role it needs, below writer.

A name of exactly two definitions that needs review offers an admin two decisions:
**Allow both…** and **Confirm disagreement…**, which records with a reason that the two
disagree as they read now and settles nothing. A confirmed name reads **Disagreement
confirmed**, is listed after the names that need review and before the alternatives and
the allowed ones, and still offers **Allow both…**. Its line says who confirmed it, when
and why, and **Withdraw** asks first and then removes the record. Once either definition
is edited the line reads **Changed since it was confirmed** and the name needs review
again, with both decisions. Below admin the three controls stay in view, unavailable
with the role they need.

The Definitions tab has **As recorded at**: with a time and **Show**, the tab lists the
shared definitions as they were recorded at that time, under "Definitions as recorded at
{time}. Editing is off." The edit controls stay in view, unavailable with "Return to
today to edit." The names whose definitions differ stay today's and say so: "Today's
names and definitions, not those of the time asked." A time with no shared definition
reads "No definition was shared in this namespace at that time.", and **Today** returns.
The control is drawn for a caller who may read the list of shared definitions, an admin;
a caller below that reads the role the list needs and has no control. See
[typed records and definitions](memory/past-time-reads.md#typed-records-and-definitions).

The drawer of a definition the whole namespace shares has **Definitions of this name**:
the state's badge, then each other definition that holds the name with its term, its key
(which opens that definition), what it applies to and the first 600 characters of its
text, and the link to the Definitions tab filtered to the name. It reads
`memory.definitions.disputes` for the one name when the drawer opens and again when a
memory changes; a read that fails shows its reason with **Retry**. The section is absent
for every other memory, for a role that cannot call the read, on a server that refuses or
does not serve it, and when no other definition holds the name. When the definitions of
the name were too long to compare, it says so in one line with the same link. See
[definitions that differ](../concepts/identities-and-namespaces.md#definitions-that-differ).

In the Library, the list is sorted by **Latest upload** (newest write first) or **Newest
at the source** (newest first by the date of each document at its source, or its write
time when it has none: `knowledge.list` with `order: "recent"`), both ordered and paged
by the server, or by title, chunks or size over the documents loaded so far. A server a
release behind lists by upload only, so the sort goes back to **Latest upload** and says
the other is not available. See [listing by date](knowledge.md#listing-by-date).

In the Library, a document's preview has **Check a quote** (`knowledge.citations.check`):
it says whether the words you paste stand in the document's text, exactly and on whole
words, and shows the sentence they stand in. A document that a connected source serves
is not checked. See [checking a quote](knowledge.md#checking-a-quote).

In the Library, the add dialog's **Source link** takes the https address a document came
from; a link that is not https is refused before anything is sent. Its **Document date**
takes the day the source last changed, a date from 1970 to 2099, and search and lists
order and filter by it; after a write to a server a release behind, which did not store
the date, the line that reports the write says so. A document's preview shows the link,
which opens in a new tab, and the date as its **Source date**, and its row shows the
source date in place of the upload time. A document with neither shows no link and no
source date. A passage that **Find a passage** finds is headed by its document's title;
one whose document has a source date shows it as **Source date**, and one whose document
has a link has **Source link** beside it, which opens that link in a new tab. **Edit
content** fills the link from the document and sends the document's source date back
with the new content, because a write that leaves either out stores the document without
it. See [source link and source date](knowledge.md#source-link-and-source-date).

In the Library, **Stewardship…** in a document's row menu shows who answers for the
document: its steward, its review interval and its review's state to every reader, and
to a namespace admin the fields that name or change them. A review is recorded from the
Review queue. A document whose text was stored again after its review, with the same
content hash, carries the mark **Text stored again since the review** beside its state,
here and on the Review queue's Stewardship tab, with a link that opens the document; the
state's own label stays. The Stewardship tab also shows **Open marks: n** on a document
whose sections may be stale ([living documents](living-documents.md)). See [stewardship](memory/history-and-provenance.md#stewardship).

In the Library, a document's preview has **Schema check**: whether the tables and
columns the document names still exist in the registered source it is checked against.
The section reads when it is opened and stays open for the session once it is. It shows
the check's state in words (passed, drift, could not check and why, never run, attached
to earlier content, target missing), the source's name, when and by whom it was last
checked, each object that is not as declared and how many are. A writer runs the check
again with **Run check**, which a role below writer sees unavailable with the role it
needs; **History** lists the earlier results. On a check in drift, **Report this
result…** beside **Run check** reports the item with the check's newest result as
evidence; a role below writer sees it unavailable with the role it needs. Every reader
of the check sees what it declares and who attached it: **Declares**, a count of columns
that unfolds the list of them, **Attached by** and **Attached**, each drawn only where
the answer holds it. A namespace admin declares the check there:
**Attach check** and **Change check** open a dialog that takes a registered source and
the tables and columns the content depends on, **Keep these objects for the current
content** attaches the same declaration after the content changed, and **Detach** removes
the check after a confirmation. A role below admin sees each of them unavailable with the
role it needs, and the source's name is shown to everyone who reads the item. See
[schema checks](../architecture/schema-checks.md#in-the-dashboard).

The Library's **Sources** section adds a source to a destination picked in the dialog:
the place in view, or a collection you write. Under the pick the dialog says who can see
it, from its grants and those of each collection above it. Check and Add go to the pick,
a change of pick asks for a new check, and Add reads who can see it once more and adds
nothing when that changed or could not be read. A source added elsewhere than the place
in view is reported with that place's title and an **Open** action. **My files** take no
source: **Add a source** in their header (its icon alone on a phone) opens the same
dialog with nothing picked, and **New collection** beside the Destination creates the
collection to add to, saying who will see it before Create. See
[document sources](knowledge.md#document-sources).

For the kind **Slack channels** (a namespace admin's shared credential), the form takes
the channels' links or ids, one per line, the bot token, how many days of earlier
threads to read, and an optional contact for removal requests, which is added to the
notice and never sent. A passed **Check** lists each channel by name and shows the
notice to post in each one, with **Copy notice**; the box that says the members were
told stays off until a check of the form as it stands passed, and is cleared by any
change to the channels, the window or the contact. **Add** stays off until the box is
ticked. A refused check lists one line per channel that cannot be read, with the
`/invite` command for a channel the app is not in. **Edit items** on a Slack source lists
its channels to remove, and channel links to add go through the same check, notice and
box; a link to a channel the source already reads is named, to be removed, before the
check. The source's details list its channels with the time each is read from, the
earlier threads it reads, and its notice. See
[read Slack channels into a namespace](../guides/slack-channels.md).

While a source of the place has copies that are withheld, the **Sources** button carries
a warning mark and its name says how many sources have withheld copies; the source's
row says how many copies, since when nobody verified its connection, and when they are
deleted
([how long an unverified source's copies are served](knowledge.md#how-long-an-unverified-sources-copies-are-served)).
The open section is in the address, so a reload and a copied link show it:
`/library?namespace=<namespace>&sources=open`. A switch of namespace closes it.

A source assigned to a worker subject whose last full listing dropped more documents
than one turn may retire carries the badge **Retirement held**, and the **Sources**
button's name counts such sources ("1 holds a retirement"). Its row says how many
documents the source no longer lists, that Loom kept them, and that they stay searchable
until a full sync lists them again or someone accepts the loss. While the source holds a
retirement, its row menu lists **Accept the loss…** after **Sync now** for every reader:
the subject that assigned the source or a platform administrator uses it, unless the
source is paused or its access withdrawn, and anyone else reads who can. Its dialog,
"Accept the loss of 3 documents?", says that accepting requests a full sync that retires
every copy the source no longer lists, that retired copies leave search and that a later
sync imports a document the source lists again; the button is **Accept and sync**. A
server a release behind requests the full sync and does not accept the loss, and the
dialog says so. The source's details have **Retirement held** and **Last full listing**
with its time. See [turns](knowledge.md#turns).

An assigned source whose turn failed carries the badge **Sync failed** and says why, in
the badge's tip and on its row: the source limited how often Loom may ask, did not
answer, took too long or answered in a form Loom could not read, or Loom failed while it
synced; any other reason is shown as sent. An assigned source's row also says how many
documents were not imported because the source is at its document limit, or because the
model gateway refused their embedding call for the namespace.

A source that keeps an exclusion list, one assigned to a worker subject or one added
with a shared credential whose copies are in the namespace itself, has an **Excluded**
section in its details, with **Let back in** on each entry and "No document is
excluded." when there is none. Where the details list the source's documents, each has
**Exclude**. An assigned source's details list none: opened from the Library they read
"This source's documents are listed in the Library." and offer **Show its documents**,
which closes the dialog and filters the Library to them, and opened from a repository's
card they say that a worker source's documents are not shown. A mirrored source and a
source worker's registration have no such section, and a server a release behind answers
no list, so none is drawn. **Exclude** asks first: the document leaves search at once
and later syncs skip it, and the source itself is not changed. **Let back in** asks
first and requests a full sync, which imports the document again if the source still
lists it. An administrator of the place changes the list, or for an assigned source the
subject that assigned it or a platform administrator; anyone else sees both controls
unavailable with that reason. The source's row counts its exclusions ("3 excluded"), and
a Library document that is a source's copy has **Exclude from its source…** in its row
menu. An assigned source's details show **Assigned to**, **Reader**, **Reads**,
**Document limit**, **Assigned by** and **Address prefix**. A source whose exclusion
list Loom cannot read is not synced, and its details say so. See
[excluding a document of a source](knowledge.md#excluding-a-document-of-a-source).

A source whose files a required regression suite holds counts them on its row ("2 held
by a suite") beside what its last sync listed and wrote, here and on a repository's
card, and the detail of its files that were not converted reads "held by a required
suite". The source's details list them under **Held by a required regression suite**:
each file's address, the suite and its revision, the state of its checks, and the hash
results are recorded under, with a **Copy hash** button named for the address. For an
administrator of the place, and for nobody else, each held file that has a hash also has
**Show the cases**, named for the file's address. Past the 20 files the server lists,
the section says how many more are held. The stored revision
of a held file stays served, and the next sync writes the file once an administrator of
the namespace recorded passing results for its hash with
`knowledge.suites.submit_results`. A source assigned to a worker subject counts and
lists the documents a suite holds the same way, and the next listing that names a
document stores it once results exist. A token narrowed below the namespace is shown no
state, and a source whose copies are in a mirror shows no held file. See
[requiring passing results](regression-suites.md#require-passing-results).

Where the server answers a member's own source worker accounts, the open section shows
**Worker accounts**: the worker profiles the collection approves, with **Connect my
account** and **Disconnect** for the member's account on each
([document sources](knowledge.md#document-sources)). A connected account there, and the
row menu of a source worker's registration for its owner, open **What this server
supports**: eight lines that each read Yes, No or Not known
([what a worker account's server supports](knowledge.md#seeing-what-a-worker-accounts-server-supports)).
A connected account there also offers **Add a source** wherever the section offers it: a
dialog names the source, takes how it is read and its resources, typed or picked from
the account's list, and adds it only after a preview
([registering a worker source](knowledge.md#registering-a-worker-source)).

Above the rows the section says how many of the place's sources assigned to a worker
subject were not verified for more than a day, and how many lost their copies to the age
bound this week; the line is absent when both are zero. A silent source's row says for
how many days nobody verified it
([how long an unverified source's copies are served](knowledge.md#how-long-an-unverified-sources-copies-are-served)).

While sync is on, a source added to the place in view is reported with "The first sync
runs at the next scheduled pass." and, when everyone who can see the place reads its
copies, a **Sync now** action. **Sync now**, there and in a source's row menu, records a
request and says when the sync starts: within a minute; at a time, for a source synced a
moment ago; at the next scheduled pass, for an assigned source at its worker's next
check, or for a source worker's registration at its next turn; or not until sync is on,
where it is off on the deployment, and for a registration not until stored worker copies
are on too. See [syncing a source](knowledge.md#syncing-a-source).

A worker source's row menu holds **Pause** or **Resume**, **Sync now** and **Retire**, to
the callers the server serves each for: a source worker's registration to its owner with
the writer role or a namespace admin, and a source assigned to a worker subject to the
subject that assigned it, who pauses it with the writer role and resumes it with the
admin role, with Sync now for any writer and Retire for a platform admin.
Each asks first and then says what the server answered of the stored copies. The owner
of a source worker's registration, with the writer role, also gets **Edit selection**: a
dialog lists the source's resource ids, which are typed or picked from the account's
list, previews how many resources a change adds,
removes and keeps and how many stored copies go, and saves only a previewed selection
([changing a source worker's selection](knowledge.md#changing-a-source-workers-selection)).
The subject that assigned a source, with the admin role, also gets **Edit assignment**:
a dialog edits the source's document ids and document limit, reviews who will read the
copies and how many documents the change adds, removes and keeps, and saves only a
reviewed assignment
([a source assigned to a worker subject](knowledge.md#a-source-assigned-to-a-worker-subject)).
A paused source carries a **Paused** badge for every reader, and its **Sync now** stays
listed and cannot be chosen, with the reason "Paused" (for an assigned source, "Paused
by" the subject that assigned it). A registration's row shows its owner and a namespace
admin how its last turn ended and when. See
[a worker source's row menu](knowledge.md#document-sources).

**Add a source** offers a third account, **A worker subject's connection**, listed
wherever an account is chosen. A caller who does not administer the place sees it
unavailable with the role it needs there, admin, or on a repository that it needs a
maintainer; with no place picked yet it is unavailable and says what the choice is. The
form takes the name, **Worker subject** (not the caller's own), **Reader**, the three
values copied from the worker's host under **From the host** (**Connection reference**,
**Generation** and **Profile digest**), **Selection** (**Documents named one by one**,
or **One container, listed on every pass** with **Changed since**), **Items**,
**Document limit** and **Start paused**. The dialog reads nothing from the host: every
value is typed or pasted. A review says who will read the copies before anything is
saved, and a save is taken only for the review on screen: a change of who can see the
place since the review saves nothing and asks for a new review. A name already assigned
there is reported and not changed from this form, and the caller's own subject is
refused. After a save the source imports at the worker's next turn, or stays paused
until it is resumed from its row. See
[a source assigned to a worker subject](knowledge.md#a-source-assigned-to-a-worker-subject).

A source connected with another person's account, whose sync state is not shown to
you, reads "Sync state is not available to you" on its card. An administrator of the
place reads instead who connected it: "Connected by" the owner, "who sees its sync
state. Ask them to reconnect it if results are missing." The source's details show the
owner in a **Connected by** row, to the owner and to an administrator.

A source's details show a **Permissions** row under Access for a connected source whose
copies the provider's permissions decide. Its owner reads there whether a current
listing of those permissions stands behind the copies: current; not listed yet, until
the first sync completes; not current, with a warning badge, when nobody can read the
copies and **Sync now** on the source's row starts a listing; or that the state could
not be read. Any other reader is told the row is shown to the source's owner. A source
no person owns (one added with a shared credential, or a crawl) whose copies the
provider's permissions decide shows the row to the place's administrators: current; not
current, with a warning badge, when nobody can read the copies until a sync completes
its listing; or not known. Other readers of such a source see no row. A state
this dashboard does not know reads as one that could not be read. See
[whether a source's permissions are current](knowledge.md#whether-a-sources-permissions-are-current).

On the Runs page, `/runs?request=<id>` shows what one request served. A chip that reads
"Request" and the first 8 characters of the id sits over the list and removes the
request, and a panel headed "Served by request" and the same 8 characters lists the
memories, documents and skills the request served. A request that served nothing
recorded says "This request served nothing that was recorded.", a read that fails says
"The request could not be read." with **Retry**, and a server a release behind says that
it cannot show what a request served yet. A search that finds no run and reads as a
request id offers **Look for a request with this id**. `served_key`, with `served_kind`
for a document or a skill, filters the list to the runs that were served one item, under
a chip that reads "Served:" and the key and removes the filter. **What this request
served** opens the request's panel: it is in the details of an Audit log row of the
picked namespace, in the search an opened report names and under Recall's scores.
**Runs that read this**, in the **More** menu of a memory of the page's namespace, opens
the list on that memory, and **Runs that were served this** does so under a document's
preview in the Library and on a skill's **Fetches** tab, for a document or a skill of
the picked namespace. A served skill's chip in a run opens the skill. See
[what one request was served](runs.md#what-one-request-was-served) and
[the runs an item was served to](runs.md#the-runs-an-item-was-served-to).

In Repositories, **Add a tracker** says under its database field that Loom reads the
database and does not fill it, with the link **Set up a feed**. A tracker that holds no
issue and no pull request, and for which no feed run was reported, is marked **Nothing
fills it yet**, in the Trackers list and on the tracker's line of an opened repository
card, with one line that says to run a feed; a tracker read through a mapping is never
marked. An opened repository card's **Settings** show, in the tracker's block, **Filled
by**, which names what filled the tracker or reads "Not reported" until a feed run
reported; then **Last filled** with the time after a run that succeeded, or **Last feed
error** with one sentence for the cause and the time after one that failed. The two last
rows are never shown together, a row of the Trackers list has the mark and its line
only, and a server a release behind shows none of the three. The causes are that the
provider refused the feed's credential ("Give the feed a valid token or key."), the
provider did not answer, the run reached its page limit, the feed refused to run, the
run passed its time limit or the feed stopped on an error; any other code is shown as
sent. The rows are read by whoever the card draws **Settings** for: its maintainer, or
an admin of one of its branches. See
[what fills a tracker](tracker/overview.md#what-fills-a-tracker).

**Documentation** opens the [Loom docs site](../index.md) in a new tab. The
site describes the latest `main`, which can be ahead of the running release.

On Namespaces in your org, a search for the exact name of a namespace the list does not
show offers **Request access**, which is how a private namespace is asked for by name; a
repository's or collection's name points to Repositories or the Library instead.
**Invite** on a namespace you manage opens its members on the add field. The field takes
a person's login handle, which their account menu shows under **Signed in as**, an
email, or a service account `sa:<name>`. A collection's **Share** also takes a group
`group:<id>`, an agent `agent:<id>` or `everyone`. A login handle that owns no active
namespace and holds no live grant is refused. An email is granted at once only when it
is verified for an account; any other email gets an
[invitation](namespaces-and-sharing.md#membership-and-grants). The add shows its link to
copy, and each link stays shown through later adds while the members dialog or the
Access tab stays open, until its invitation is cancelled: Loom keeps only its hash. When
the server sends mail, it emails only an address an account of the org signs in with:
the link to a password account's, and a notice to a person granted by a verified email.
The members dialog and a repository's Access tab list each open invitation under
**Invited**, with who made it and **Cancel**, until it is accepted, cancelled or
expired. One whose maker's admin, account or tokens no longer stand behind it admits
nobody now and is marked stopped while that lasts; it stays listed until it is cancelled
or expires. Where sign-in is single sign-on only, the email is granted instead and
reaches that person at their first sign-in. With auth off, any other handle, or an email
no account has verified, is granted as typed instead. Whoever opens the link signed in
accepts it on Namespaces in your org, which then switches to the namespace; a collection
opens in the Library, a repository in Repositories and a tracker namespace on its bug
board, none of them saved as the namespace a visit starts in. With sign-in on,
**Settings** › **Tokens** links to Namespaces in your org for giving a person access: a
token is for a tool, agent or script.

A collection's **Share**, and the members of a namespace or a repository, tell whoever can
change the members what a change does to the documents imported there, one sentence per
[rule its sources state](knowledge.md#who-reads-a-sources-copies). Anyone added reads every
copy of the sources named, whatever the provider permits, and a copy of a permission-checked
source only where the provider also admits them; a source that states no rule is counted as
one the change may open. Anyone added also reaches the collections inside and what their
sources imported. Where a connected source is listed, the dialog says that removing a
person, or lowering them below writer, stops a connected source they own there and deletes
its copies, and **Remove** on a person asks with the same warning. Moving a collection
under another says the same of everyone who reaches the new parent; a move to the top
level, which lets nobody in, says nothing. The sources are read each time the dialog opens.
When they cannot be read, the dialog says the change may open imported documents and
offers **Retry**, and its other controls stay available.

**Settings** on a namespace you manage changes its description, visibility, spend caps,
join rule and capture consent. On a memory namespace it also sets the
[proposal policy](memory/writing.md#proposals): the counts of passed and failed graded
runs that mark a proposal ready to accept, and the count of failed graded runs that marks
one ready to reject, which also rejects it when rejecting is automatic. Loom never accepts
a proposal; an admin of the namespace who did not propose it does. The same dialog sets
the extraction
[coverage sweep](memory/extraction.md#operator-extraction-policy) to always, never, or
left to Loom, which runs it only on fact-dense turns. **Curator** sets the
[namespace's curator mode](../architecture/curator.md#the-namespaces-mode): **Off**,
**Findings only, no model**, under which a scheduled pass reports what in the namespace
needs a person, or **Findings, opinions and drafts, uses a model**, under which the pass
also asks the deployment's model whether each pending proposal fits the namespace's
guide, and to draft an answer to a question people keep asking, or to an open
missing-knowledge report, from a shared document that answers it. A drafted answer waits in the **Review queue** until an admin accepts
it, rejects it or saves it in their own words with **Rewrite**
([the review in the dashboard](../architecture/curator.md#the-review-in-the-dashboard)). Before that third mode is saved, the dialog says what is sent to the model
provider, how much the curator's share of the namespace's daily cost cap allows in 24
hours, and each thing the curator still needs, with what it is needed for and who can
change it. Saving is allowed while some are missing. The pass runs only where the
deployment's operator has turned the curator on. On a person's own namespace the control
is disabled and says why.

On a memory namespace the dialog's **Independent review** turns the namespace's
[review rule](memory/writing.md#the-review-rule) **On** or **Off**. Under it the dialog
says who the rule covers: "Shared-memory writes by service accounts (tokens made for
agents, scripts and CI) and by Loom's own pipelines wait for a person. An agent signed in
as a person writes as that person and is not covered." A pick of **On** first lists what
changes and saves from **Save**: new shared facts from service accounts and pipelines
become proposals; they cannot revise a shared fact, settle a conflict between shared rows
or save the namespace guide; a fact is changed through a correction that a person
accepts, or by a person. A pick of **Off** saves at once. A stored rule the dashboard
does not set is listed under its own name and reads as on. The server takes a change
only from a signed-in person who administers the namespace
([registering a namespace](namespaces-and-sharing.md#registering-a-namespace)), so for
anyone else the control shows the stored rule read-only, with one reason: "Sign-in is off
on this server, so independent review cannot be turned on.", "A service account cannot
change this. Sign in as a person.", or the dialog's own reason for a caller who may not
change its settings. A turn-on that the server refuses while a rollout is under way says
"Not every replica enforces the policy yet. Try again when the rollout is done." under
the control, and any other refusal shows the server's message there. After a refusal the
control shows the rule the namespace holds. Under the rule a person edits the
namespace's [guide](namespaces-and-sharing.md#a-namespaces-guide): to a service account
that may otherwise edit it, **Edit** and **Restore** in the guide's dialog stay in view,
unavailable, with "This namespace requires independent review: a person saves the
guide." From a terminal, `loom proposals review-policy` reads and sets the rule
([without the dashboard](../guides/without-the-dashboard.md)).

For whoever can manage a memory namespace, the dialog's **Extraction rules** block shows,
read-only, what extraction never stores there: the rules **For the org**, those **Added
for this namespace** and both as extraction follows them (**In force**), each with a
line that says so when there are none
([operator extraction policy](memory/extraction.md#operator-extraction-policy)). The
org's admin sets them on the **Guardrails** page. A caller the server does not show the
rules to sees no block.

On a namespace that holds documents, the dialog's **Document vector search** block sets
the [vector search method](document-vector-search.md): **Brute force (full scan)**, the
default, or **HNSW index**. Under the choice it says what each method found of every
1,000 true top-ten results in the benchmark, the p95 time of a search under each, and
what an index of this namespace takes in storage, ClickHouse memory and minutes to build.
Every figure is the server's; where the benchmark has no row at the deployment's vector
width, the block says so. Picking a method sends nothing: **Build index** builds the
index and **Remove index** removes it, and neither goes through the dialog's other saves.
While the method may not be set, **HNSW index** is disabled and the reason is under the
control. Below it the block says the state of the index: how many chunks a build has
copied (read again every ten seconds), that a ready index is in use with the recall
checked on the namespace's own chunks and its size on disk and in memory, or why
searches are ranked by brute force. Under a ready index one line adds what the server
answers of it: the embedding model and its dimensions, when the index was built and
last verified, its parts and the share of its rows that are dead. A failed build offers
**Build index** again. A viewer sees the method and the state; an admin of the namespace
changes them.

For every kind of namespace, the dialog's **SQL read access** line says who reads the
namespace through the [SQL views](../reference/sql-surface.md#who-can-see-a-grant):
"SQL read access: none", or the count of SQL users and the views they hold, as in
"SQL read access: 3 SQL users (memories, runs)". Opened, it shows the server's sentence
and a row for each grant: the SQL user's name, its views, whether the grant names the
namespace, every namespace of the organization or the whole deployment, and when it was
last changed. The line is read-only: an operator grants and revokes with
`loom sql-access`. A member who does not administer the namespace opens the same line
from **SQL read access** in the namespace's row menu on Namespaces in your org, and
sees the grants with no names. Where the users' views were not read, where nobody holds
a view, where the namespace is restricted and where the list stops at 500 users, the
line shows the server's sentence. A read that fails says that SQL read access could not
be read, with the server's message. A server that does not serve the operation shows no
line in the settings, and the dialog the row menu opens says that the server does not
report SQL read access.

The Library's **Find a passage** names, beside the count of passages, the method that
ranked their vector leg: **HNSW index**, **Brute force** or both. Where a namespace with
an index was ranked by brute force it says why in words, such as "index building" or
"filtered search", with the place in a search of several. After it, it names what ranked
their lexical leg: **Postings** (a namespace's stored term counts), **Text** (its chunks'
text) or both. A leg the search did not run is not named. When more passages matched the
words equally than the page holds, the line ends "More passages matched the words
equally than this page holds; the closest in meaning are shown."

The panel lists **Live sources** when the person has connected sources that keep no copy
in the places searched. Up to three can be picked; the next **Find** searches them in the
same call, and their hits and one line per source (searched, skipped, unavailable, cut
off or not found, with the reason) show under the passages. A live hit links to its
source and opens no document. See
[searching named live sources](knowledge.md#searching-named-live-sources).

Under the query the panel has one row of filters, each a field of `knowledge.search`:

- **From** and **To** keep the passages of documents dated inside the range (`since`,
  `until`): each is a day in the browser's time zone, sent as the instant it starts or
  ends.
- **All of these tags** keeps the documents that carry every tag the list is filtered by
  (`tags` with `tags_every`). It is off, and cannot be set, until the list is filtered by
  a tag; while it is off the search reads every document, whatever the tag filter.
- **Folder** keeps the documents whose address starts with the text typed
  (`uri_prefix`).
- **Match** is **Meaning and words** or **Words** (`search_mode: "lexical"`). In **Words**
  the row also has **Order**, **Most relevant** or **Newest at the source**
  (`order: "recent"`, one passage per document). The order is offered in **Words** alone,
  and not for a search at a record time. **All words** (`match: "all"`) and **Exact
  text** (`contains`, at most 200 characters) are offered in both modes.

A change to the row searches the query on screen again from its first page, and the row
is in the page's address (`passage_from`, `passage_to`, `passage_tags`, `passage_folder`,
`passage_mode`, `passage_order`, `passage_match`, `passage_text`), so a reload and a
copied link keep it.
The states of a filtered search:

- **Loading.** The passages on screen stay, dimmed, and the row's controls stay
  enabled. An answer still on its way when a filter changes is dropped.
- **Nothing matches.** "No passage matches these filters." with **Clear filters**, which
  empties the row and searches again. A search with no filter that finds nothing says
  "No passage matches." An answer that is missing a part and lists no passage shows its
  count over the notice of what is missing, and neither sentence.
- **Refused.** The server's words show under the control the refusal is about: the order
  (`ORDER_RECENT_NEEDS_LEXICAL`, `ORDER_RECENT_NEEDS_A_WORD`), the date range
  (`DATE_RANGE_EMPTY`) or the query (`TOO_MANY_TOKENS`). The passages on screen stay.
  A search that names live sources takes no filter on stored passages, and its refusal
  shows as the panel's own line.
- **Not applied.** A server a release behind names the filters it did not read in
  `ignored_args`. The panel then says "Not every filter was applied. Search again." above
  the passages and offers no **Show more**.
- **More.** A search by date is paged by the server's cursor: **Show more** reads the
  next page and adds it, takes no second press while the page loads, and is gone after
  the last page. A cursor refused as made for other filters (`CURSOR_FILTERS_CHANGED`)
  starts the list again from its first page. In the other order **Show more** asks for
  ten more passages, up to a hundred.

An answered search has **Report missing knowledge…** in its status row, with passages or
with none, which files the search as Recall's button does. Under a search of several
places it is unavailable with "A report is filed in one place. Search one place to
report what is missing from it." The entry is not drawn before the first answer, after a
search that failed, for an answer whose response carried no request id, or for a search
at a record time.

The documents list has its own **From** and **To** under the toolbar, sent to
`knowledge.list` as `since` and `until` and kept in the address as `from` and `to`, so
the range covers the documents not loaded yet. The list is read again once the two fields
have held still, so a year typed a digit at a time is one read. A range that holds no
document reads as a filter that matches nothing, and **Find a passage** stays offered. A
range the server refuses (`DATE_RANGE_EMPTY`) says why under its two fields. A server a
release behind lists documents of any date: when it answers the first page or a later
one, the range is dropped with a line that says so and the list is read again without
it. See [filtering by date](knowledge.md#filtering-by-date).

The dashboard's text follows the
[copy rules](../development/dashboard-design.md#rules-a-change-is-checked-against): its
sentences name what you see, never an operation or an API path; an operation's name shows
only where you copy it (a details panel, a code field, a tooltip); and an instruction only an
operator can carry out says so.

A page with nothing to list says what will appear there and offers the action that fills it.
Memories are filled by an agent or by hand; runs, conversations and connected clients only
by an agent. Where an agent fills it, **Connect an agent** opens the token form in a dialog
on that page (with auth off, the plugin's install lines), so connecting needs no trip to
**Settings**; Conversations offers it only while **Record conversations** is on. It is
offered only to someone who can write in the namespace; a viewer's empty Memories, Runs or
Conversations page says who can fill it instead. Where only an operator or an admin fills
it, the page says so, and names a deployment setting only to whoever runs the deployment (a
platform admin, or anyone with auth off). A viewer's empty Memories page also opens the
namespace's members, where its admins are listed.

A control your role cannot use stays in view, unavailable, and says what it needs and who
grants it: "Needs writer on team. An admin of it can grant that." Choosing it sends
nothing. While your role is still loading the control says that instead, and a control
gated on the token's own claim says which claim it needs. A control whose role the
dashboard cannot know says the server decides and stays unavailable, except the Library's
writes on a memory namespace, which stay available and let the server decide. A list's
selection, which holds only its bulk writes, shows only where they are available: the
Library's for a role that writes or is the server's to decide, the others' for a role that
writes. This holds on every page, with these exceptions, offered only where the dashboard
can tell the token may use them: the Library's Sources section; on Repositories a
repository's Docs and Sources facets and a tracker's record sources; a repository card's
maintainer controls (its Settings, a branch's Re-index and Remove branch, Add branch, and
Remove repository…); and a tracker's Edit mapping, Rotate and Retire. The repository's
Access tab shows a reader its access controls with their reasons. A restricted namespace's
own gate (a token of its org that names it, and a direct grant) is checked by its
settings, its budget cap, a repository's Access tab and Refresh now; its other controls
follow the role, and the server refuses a token that gate does not admit. The header's New
menu (below 768 px the **New** group at the top of the phone's **More** sheet, so the top
bar stays one row) follows the role the dashboard knows, and the server decides the rest;
with no namespace selected it is unavailable, with the reason. On a repository's
namespace, a member's memory writes (add, and edit or delete a row) stay available
whatever its role, and the server checks that the row is the member's. Only what is for
the org or the platform rather than a namespace is left out: the platform pages, Health's
Workers, Operation mix and Projection failures tabs, Settings › Models & keys and the
admin drawer's navigation.

### Undecided memories

A memory a coding session stored from an idea nobody decided reads `stage=undecided`
([stage and speaker](memory/extraction.md#stage-and-speaker)). In Memories its card shows
an **Undecided** badge and leads its tags with an **undecided** chip, and its drawer shows
the badge beside the key with **About undecided**. The chip and that button say:
"Undecided: put forward in a session, never decided. Left out of session start and the
profile; search still finds it, labelled. To decide it, pin it or edit it."

The chip filters the list by **Status → Undecided**, and a second press goes back to
**Live**. The server applies that status over the whole namespace
(`memory.list undecided_only`). A replica a release behind, during an upgrade, sends no
stage, so the status can show no memory; pick it again once the upgrade is done.

Tags keep their stored text, except two. On a card `decision:proposed` gets no chip (the
**undecided** chip stands for it; from a server a release behind, which sends no stage,
its chip reads **undecided**), and in the drawer its chip reads **undecided** while the
memory reads undecided; once a pin decided it, the drawer leaves the tag out too.
`source_role:assistant` reads **said=assistant** unless a `source_role:user` tag is beside
it. A tag's chip still filters by the stored tag.

A person's pin or edit decides an undecided memory. In a namespace named `team`:

- **Pin.** The drawer's **More** menu offers **Pin and decide**, and the message after it
  reads "Pinned and decided: it loads at session start for everyone using team."
- **Edit.** Under **Save new version** the form reads "Saving marks this memory decided:
  it will load at session start for everyone using team." Tick **Keep it undecided** to
  reword the idea without deciding it.

In your own namespace both sentences end "for your sessions." instead.

Both write the tags `memory.get` serves as `kept_tags`, so the memory reads decided whether
or not it is pinned. Adding a tag or changing the expiry writes the memory's own tags and
decides nothing; removing `decision:proposed` or `source_role:assistant` in the drawer
changes the stage the server reads from the tags.

### Out-of-date memories

A memory that calls a PR or issue unfinished ("until #4127 lands") is out of date once the
item merges or closes after the memory was written
([memories made stale by an event](../architecture/memory-architecture.md#memories-made-stale-by-an-event)).
Its drawer shows the event, such as "Out of date: PR #4127 merged {day}, after this memory
was written", with three actions:

- **Still true** asks "Mark as still true, signed as you?" and verifies the text the drawer
  shows. It always verifies, also on a memory verified before the event, so the label
  goes, and the drawer then reads "Marked still true; the out-of-date label is cleared."
  When the memory has another writer, or none is recorded, the question says that it will
  count as verified by another person. Only a person verifies: a service account's session
  sees it unavailable, and so does a server without sign-in that no single user owns (a
  container stack), where the coding agent marks the memory still true instead.
- **Edit** and **Delete** are the drawer's own, with the role they need.

When the memory was verified before the event, the drawer also says who verified it and
on which day, so its "Verified by" and "Out of date" both read true.

The **Out of date** chip beside the **Status** filter counts the namespace's out-of-date
memories, in the repositories you may read, and a press lists them in place of the list:
each one's key, what happened and who wrote it, with "Showing 50 of {n}" past 50. A press
on a row opens the memory. The count shows only where the checks ran:

- **Some repositories partly checked.** With memories out of date, the label reads
  "Out of date (3) · partial", and its tooltip names up to three repositories that are not
  fully checked, why, and who fixes it (an operator's setting, or **Add repository** on
  the Code page).
- **Nothing out of date, and a repository not checked.** The chip is unavailable, and its
  tooltip lists those repositories.
- **No memory names a PR or issue.** The chip is unavailable: "No memory here names a PR
  or issue in a repository you may read". A server a release behind serves no
  out-of-date memories and reads the same way.
- **The check could not be read.** "Out of date — could not be read; try again".

"Out of date (0)" means every repository the memories name is checked and none is out of
date.

In the header search, the Recall tab and **Why this result**, an out-of-date hit's suggested
use names the event as well, such as "Suggested use: recheck source · Out of date: PR #4127
merged {day}", in place of the bare reason "event recheck needed".

### Upstream changes

A memory that rests on another (a `depends_on` or `derived_from` link) has an upstream note
once that upstream changes after the memory was written or last confirmed
([when what a fact rests on changes](../concepts/memory.md#when-what-a-fact-rests-on-changes)).
The dashboard shows the notes in the Review queue's **Upstream changes** tab and in the
memory's drawer, and warns before a change that would raise them. Reading the notes takes
the viewer role; settling one takes the writer role (`memory.link`), and a viewer sees the
actions unavailable.

**The tab.** The Review queue shows **Upstream changes** when the namespace's
`memory.health` read counts a flagged memory, when that count could not be read, and when
the address names the tab (`/admin/review_queue?tab=upstream`). It reads
`namespace.worklist` with the kind `upstream_changed`: up to 100 memories, one group per
changed upstream, newest change first, with "3 of 12 changed upstreams" above them and
"Older ones show here as these are settled." when the list is cut. A group's header names
the upstream, what happened to it, who did it and when, how many memories rest on it and
the row that replaced it. Inside a group the memories are split by the text of the upstream
they last stood behind, and each step has **Compare** (that text beside the text now; an
expiry has none), **Open upstream**, and, with two memories or more, its actions for all of
them. Each memory's row has the settles its entry offers, **Edit** and **Open**:

- **Still holds after this change** re-affirms the edge (the entry's `keep_call`).
- **Rest on {key} instead**, on an upstream replaced at another key, re-points the edge to
  the row that replaced it.
- **Still holds; keep resting on {key}** re-affirms a replaced upstream where it is.
- **No longer rests on {key}** removes the link.

None of them marks the text verified. A settle over more than one memory, one that also
settles rows of other writers at the key, and a removal ask first; the confirm says how many
rows it settles and how many of them other writers wrote. A bulk settle shows its progress,
then announces "12 re-affirmed, 1 refused" and lists each refusal: the link was removed, or
what replaced the upstream changed since the page loaded. Settled memories leave the list at
once, focus moves to the next row's **Open**, and the list is read again in the background.
**Show only this upstream** lists one group's memories,
`/admin/review_queue?tab=upstream&upstream=<key>`, with **Back to all upstreams**. A server
a release behind lists nothing: "This list becomes available when every server runs this
release."

**The drawer.** A memory with upstream notes has an **Upstream changes** section that names
each changed upstream, with **Open upstream**, **Compare** and the same settles. **Still
true** and **Save** on an edit settle every note of the row without a question per
upstream: Still true's confirm says which notes go, and a line above **Save** says what an
edit settles (opened with **Edit** from a group of the tab, it names the other upstreams the
memory rests on). For an upstream replaced at another key, a ticked **Rest on {key} instead
of {upstream}** re-points the edge first, so its next change is watched. When a re-point
leaves the edge on the old key because other rows replaced it too, the tab and the section
offer **Rest on {key} too** for each of them. A row whose upstream notes could not be read
says "Could not check what this rests on." A superseded memory's status names the row that
superseded it.

The **Links** section lists what the memory rests on, each link with the day it was last
confirmed and **No longer rests on {key}**, which asks first. **Rests on…** searches the
namespace's memories and links the one picked with `depends_on`; a key the memory already
rests on cannot be picked, and when that key changed, a link leads to its line in the
Upstream changes section.

**Elsewhere.** The rail's **Review queue** entry carries a dot while upstream notes wait,
read with the rail's counts. In a search on the Memories page, a flagged hit carries the
**Upstream changed** badge, and the assistant's worklist card links each group to its view of the tab.

**Before a change.** Where a memory has others resting on it, the surfaces that change it say
how many, from `memory.backlinks` (`dependents_total`, at most 20 keys counted for a change
over many rows):

| Surface                                       | What it says                                                                                 |
| --------------------------------------------- | -------------------------------------------------------------------------------------------- |
| The drawer's edit form                        | "12 memories rest on this; saving new wording flags them."                                   |
| Delete, in the drawer, Duplicates and Profile | "12 memories rest on this and will be flagged."                                              |
| Restore a version                             | "12 memories rest on this key; restoring text other than what they stood behind flags them." |
| Each side of a conflict                       | "12 memories rest on this"                                                                   |
| **Accept selected** in Conflicts              | how many rest on the memories the decisions retire                                           |
| A near-duplicate merge                        | how many rest on the memories it deletes                                                     |
| **Forget memories**                           | how many rest on the rows it retires                                                         |
| A Repairs rollback                            | how many rest on the rows it changes                                                         |

A count that is not known when a confirm opens is left out rather than waited for, except
in a Repairs rollback, which reads its count before its confirm opens. A namespace with no
watched edge reads no count.

### Skills

**Skills** (`/skills`) lists the [skills](skills.md) the server holds and the ones your
namespaces hold, one row a skill. The namespace in the header comes first, then your other
namespaces, then the skills built into the server under their own heading, which links to
[skills without the plugin](integrations/standalone-skills.md). A built-in row shows its
name and description. A namespace's row also shows its namespace, its state (**Published**,
**Not published** or **Archived**), the revision that is served, when it last changed, and
**A draft waits** when a draft of it waits for review. The server lists every skill of a namespace
to its writers. Any other reader of the namespace sees its published skills, each as the
revision that is served, and no draft. The Library's empty state and a procedural memory's
drawer link to the page.

A draft can also be started from memories. **Start a skill draft**, in the drawer of a
procedural memory and on the **Startup budget** and **Pins to remove** cards of the Review
queue's Curator tab, opens the editor of a new skill of the namespace on a text the server
built from those memories, with each of them as the draft's evidence
([start a draft from memories](skills.md#start-a-draft-from-memories)). The editor opens
over the drawer or the tab, and nothing of a memory is put in the page's address. The
control stays in view when it cannot be used, with the reason.

The toolbar searches names and descriptions and shows the server's count of the skills that
match: "73 skills", or "50 of 73 skills" while the list shows fewer than match. **Load
more**, under the rows, reads the next page with the same search and filters and adds its
rows; a change of the search, a filter or the header's namespace starts again from the
first page. When a later page cannot be read, the rows stay and **Retry** reads that page
again. The filters are sent with the read: all your namespaces or the header's alone, a
state, **Waiting for review**, and **Built into this server**. When the server left some of
your namespaces out of the read, the toolbar says how many. On a server that runs without
sign-in, the empty state says that skills saved there stay drafts.

Above the list, the page names the namespaces whose published skills your sessions are not
[listed](skills.md#what-a-session-is-listed): you can read them and have not opened them.
Picking one in the namespace picker takes it up.

A row opens the skill's own page. Its address (`?skill=builtin/<name>`, or
`?skill=<namespace>/<name>&revision=<n>` for a namespace's skill) reopens the page after a
reload, from a copied link and with Back. A row whose draft waits opens that draft on
**Changes** (`&tab=changes`) for an administrator of the row's namespace, whichever
namespace the header shows; a skill that holds one revision has no **Changes** and opens on
**Files**. The page shows the server's notice, the
description, and `SKILL.md` as stored. **Rendered** draws the text's emphasis, lists, tables
and code; a link or an image in it shows as written, and nothing is fetched. The **Files**
tab lists every other file with its size, and a file's text is read when the file is
picked. **Download**, beside `SKILL.md` and beside each file, saves the file as the
server stores it, under the file's own name and with no lock file. An address that names
no skill the server holds, or one you may not read, shows one not-found state. The
**Source** row says [where the text of the revision shown lives](skills.md#where-a-skills-text-lives)
(**Built into this server**, **Repository-backed** with the repository, path and commit its
save declared, or **Loom-managed**) and how that text changes. A built-in skill is the server's, so its page stays open when the
header's namespace changes, and is read again under the new one.

A namespace's skill opens at the revision its address names, and at its latest revision
when the address names none. Its page adds the skill's state, the revision with its own
state and when it was saved, its author and its contributors. The text of a revision that
is not published stands under the server's notice that it was not reviewed: read it, do
not follow it. A reader who may not write to the namespace opens the published revision,
or by its number one that was published before it. That page does not say when the
revision was saved: a skill's history is its writers'.

A namespace's skill page opens with **In the session listing**: the line a session's
context lists the revision by, how many of the description's characters the line carries,
the whole description, how a listing chooses among skills, and how many published skills
of the namespace can be listed. A skill kept out of the listing reads **Not listed: reached
by name only**. The editor shows the same line under the text once the text is checked.

The page names each [state](skills.md#a-namespaces-skills) in its own words. A draft is
**Waiting for review** and a rejected revision is **Sent back**, as the button that rejects
it reads. The notice above a sent-back revision's text is the server's, with one word
changed: it says the revision was sent back, where the server's notice says rejected. A
**Superseded** revision was replaced by a newer published one, and a **Withdrawn** one was
published before the skill was archived. A skill that is **Not published** says what it
waits for: an administrator other than its author, signed in as a person. When the server
says the draft shown [may have nobody to publish it](skills.md#when-a-draft-may-have-nobody-to-publish-it),
the **State** row prints why and what fixes it in place of that line: the server runs
without sign-in, or no other administrator of the namespace holds a grant. A revision that
declares a source shows the repository, the path and the commit, marked as declared by the
author: Loom did not fetch it.

A namespace's skill that is **Published** has a **Get it** tab, for every reader. It
names the two routes to the skill. A client connected to Loom runs nothing: a session
that reads the namespace on this server is offered the skill. A client that reads a
skills folder and does not load Loom's context gets the files from
[`loom skill pull`](skills.md#pull-a-skill-to-a-folder); the tab shows the commands with
the address of the server that served the page and the skill's name. The tab says that
Loom does not see which skills a client loads, and to use one route per client.

The **Fetches** tab shows [which revisions were fetched](skills.md#see-which-revisions-were-fetched)
from the server (`skill.usage`), for a published skill to every reader and for any other
skill to its writers. It prints the server's own sentences: what the skill's counts say,
then what every count means and what Loom cannot see. Between them a table has one row a
revision that was fetched: the sessions and the principals that fetched it, each as "at
least" a number, when it was last fetched, and its looks. A look is a read from the
dashboard, the assistant or a command that shows a skill; it is shown and never counted
as a fetch. For an administrator of the namespace the tab adds **Who fetched**: each
principal that read a revision, between which times, over MCP or over HTTP (the command,
an SDK or a job), and under which consumer. That read is made for an administrator alone.
The tab says "fetched" throughout: Loom does not know whether a session followed the text.
The tab's window buttons, a group named **Time window**, count the fetches of the last 7,
30 or 90 days, 30 as the tab opens.
Under the fetch counts, [Served revisions](#served-revisions) lists the runs that read each
revision and their grades, from the read record. Under the tab, for a skill of the
header's namespace, **Runs that were served this** opens the Runs page on
[the runs that were served the skill](runs.md#the-runs-an-item-was-served-to).

A skill that is stale carries a label, on its row of the list and beside its name on its
page, with one line that says what the label means. **Long wait for review**: a draft has
waited for review for more than 14 days, shown to a writer. **Draft evidence gone**: a
draft names evidence that no longer exists, so it cannot be published; save it again
without that evidence. Shown to a writer. **Names an unknown
operation**: the published revision names an operation this server does not serve.
**Original changed**: the skill this one was forked from now serves another revision; fork
it again to take the new text, or keep the skill as the namespace's own. **Original
gone**: the skill this one was forked from is no longer published, and the skill stays as
the namespace's own. The two labels of a fork are shown to a reader of the original's
namespace. The
list reads the labels of the header namespace's skills in one request, only while it shows
a skill of that namespace; rows of your other namespaces carry none. On a server that does
not serve `skill.usage` the tab says so in one line and no label shows.

To a writer of the namespace the page is also the review of the revision it shows. It adds
the last decision on that revision (who decided, when, and the note they left) and three
tabs beside **Files**:

- **Changes** compares the published revision with the latest one, or the revision picked
  in **History** with the latest one. A summary comes first: whether the description and
  `SKILL.md` changed, and which other files were added, removed, changed or left as they
  were, by the file hashes the server answered. A file's lines are compared when the file
  is picked. A file of more than 1,500 lines in either revision is shown whole on both
  sides with no line marked, beside the [`loom skill diff`](skills.md#review-a-draft)
  command that compares it. With nothing published, every file is listed as new. On an
  archived skill, which serves no revision, the tab says so and **History** picks the
  revision to compare. A side that cannot be read shows the error, with a retry. The tab
  is absent for a skill that holds one revision. A reader below `writer` gets the tab on a
  superseded revision, compared with the published one.
- **Checks** lists the operations the revision named when it was saved, and what a check
  of its files finds **Worth a look** when the tab opens. An operation this server's build
  holds also says the least role a call needs ("needs writer"), carries **Not served over
  MCP** when MCP does not serve it, and names the toolsets that list it after "in
  toolsets:".
- **History** lists every act on the skill, newest first: each save, publish, sending
  back, archive and delete, with who did it, when, and the note. **Compare** on a revision
  opens **Changes** between it and the latest one.

Under the tabs, a revision that [names what it was built from](skills.md#name-what-a-draft-was-built-from)
has an **Evidence** section, for every reader the revision is shown to. It lists each
entry in a namespace you can read: its position in the revision's list, **Memory** or
**Run**, the namespace, the id, and **Available** or **Gone**. An available entry of the
namespace the header shows has **Open memory**, which opens the memory in the drawer or
says that it can no longer be opened, or **Open run**, which opens the run on the Runs
page. An entry of another namespace, and a gone entry, has no link. Entries in namespaces
you cannot read are not listed: the section says how many there are and names the
revision's contributors, who could read them when they saved it. A revision that names no
evidence has no section.

Under it, **Decision** holds the review of a draft:

- **Publish** serves the revision to every reader of the namespace. It sends the content
  hash of the answer the page drew, so a draft that changed after the page was read is not
  published. Above the button stands who can read the namespace: the grants in force on
  it, each subject with its role.
- **Send back** rejects the draft that waits, with a note that says why. The revision
  stays, and what readers are served does not change. A send back that fails while the
  skill is as the page drew it (the namespace is busy with another write, the connection
  dropped, the server refuses the note) keeps its dialog open with the error and the note,
  to send again.
- Where the server would refuse the publish, the page shows the reason in place of a live
  button: the server runs without sign-in (other than one this machine alone reaches,
  where you publish your own drafts), the token is a service account's, you wrote the
  revision or it builds on text you saved, your role on the skill's namespace is below
  `admin`, or a newer revision was saved after this one. A service account that
  administers the namespace is still offered **Send back**.
- When the server says no other administrator of the namespace holds a grant, the section
  prints that sentence under its heading, as the **State** row does, with **Members…**,
  which opens the namespace's members to grant the admin role to a second person. Closing
  the dialog reads the skill again, so the line goes once a second administrator holds a
  grant. For anyone but an administrator of the namespace the button stays in view and
  says that only an administrator of the namespace grants roles. The sentence is a hint
  read from the grants: **Publish** and **Send back** are offered as without it. On a
  server without sign-in the reason beside **Publish** is the server's sentence for the
  draft.
- The server decides who publishes. When it refuses a decision, the page reads the skill
  again and shows the server's words under the **Decision** heading, or above the text
  when the revision has no decision left. After a decision or a refusal the keyboard's
  focus is on the **Decision** heading, or on the page's heading when the revision has no
  decision left.
- A draft that declares a source, over a published revision that declares none, is marked:
  publishing it replaces text that was edited in Loom. A draft that declares none, over a
  published revision that declares one, is marked too: publishing it makes the skill
  Loom-managed, and the declared repository no longer matches it.
- A revision that names an operation or a tool this server does not serve says so above
  **Publish**, with the names: a session that follows the skill is told to call them.
  **Publish** stays available, because a skill may name an operation of another server
  version or a tool of its host, and **Checks** lists every operation the revision names.
  The confirmation of a publish says how many such names the published revision holds. A
  revision that names operations MCP does not serve says how many above **Publish** and
  points to **Checks**.
- A draft that names evidence which no longer exists says above **Publish** that it
  cannot be published and to save it again without that evidence. The warning shows when
  an entry listed under **Evidence** is **Gone**, and on the draft that waits when the
  skill is labelled **Draft evidence gone**, which also covers entries you cannot read.
  **Publish** stays available: the server decides, and its refusal names the positions of
  the gone entries and the contributors to ask. While that refusal shows, the warning does
  not.

**Archive…**, in a row's menu and on a skill's page, stops a published skill being served;
its revisions stay. The confirmation lists who can read the namespace and says what
publishing the skill again takes: a human administrator other than the contributors of
its latest revision. It takes a **Note (optional)** of at most 500 characters, which
**History** shows with the archive. It also says that pulled copies stay where they are:
an archive does not reach a folder a pull wrote. An archived skill's page says the same,
and offers no restore. **Review revision N to publish** opens its latest revision with
the same decision, so the text is read before it
is served again, and the page says when that revision was never published. A contributor
of that revision is shown the reason in place of the button.

**Fork to another namespace…**, in a row's menu and on a skill's page,
[forks](skills.md#fork-a-skill-to-another-namespace) a published skill into a memory
namespace you write, as a draft there.

- The control stays in view where it cannot be used and says why, the first that applies:
  only a published skill is forked, your namespaces are still loading or could not be
  read, or you write no other namespace. A built-in skill's page shows it too, with the
  reason that a built-in skill is not forked and a link to adding a skill of your own
  beside it. A built-in row of the list has no menu. A page read at a past time shows
  **Edit** alone, unavailable.
- The dialog offers the memory namespaces you write other than the skill's own, the
  header's first. On opening it reads the original's published revision and checks its
  files under the original's namespace. Each line that writes the original's namespace
  out by name is listed, with what a session of the namespace picked would be told, and
  `{{loom.skill_namespace}}` as the way to name the namespace that holds the skill. A
  read that fails shows the error with **Retry**.
- For the namespace picked, the dialog says who reviews the draft there, then what the
  fork does: nothing more when the namespace holds no skill of that name; which revision
  the fork replaces, and that lines the namespace added are removed, when it holds other
  text; that the draft records where the text came from when it holds the same text; and
  that there is nothing to fork when its latest revision holds the text and records the
  original.
- **Fork** works once a namespace is picked and the three reads have answered. It names
  the latest revision of the target that the dialog showed, 0 for a namespace that holds
  no such skill, and sends the dialog's **Note (optional)**, at most 500 characters,
  which the draft's **History** shows with the save. A stored fork opens the draft's page. A conflict says which revision the
  target is at and that nothing was saved; the dialog reads the target again, and the
  next press names the revision then shown. The server's refusals and errors show in the
  dialog in the server's words, and nothing is sent again by itself.
- A fork's page has a **Fork** row: the original and its revision, with a link to the
  original's page, while the revision holds the original's text; that the text changed
  since it was forked, once it differs; or that the original is in a namespace you cannot
  read. A draft whose text changed since it was forked carries a warning in **Decision**,
  beside **Publish**: review it as the namespace's own text.
- A fork labelled **Original changed** shows **Fork the original's new revision** under
  the label's line, to a reader of the original's namespace. It opens the same dialog
  with the fork's own namespace fixed, and names the latest revision the page shows, so a
  draft saved since the page was read gives a conflict. The dialog says so before the
  press, in place of what the fork replaces: the revision the namespace is at, the one
  the page showed, and that a fork made from it saves nothing. After the fork the page reads the
  skill at its latest revision and opens **Changes**: the new draft against the published
  revision. Lines that were only in a replaced draft show when that draft is picked in
  **History**.

**Check a folder** reads a folder picked in the browser and asks the server which
[package rules](../architecture/skills.md) it breaks. The server stores nothing.

- A path with a part that starts with a dot, and a `__MACOSX` folder, is not sent. The
  answer lists what was left out.
- A file that cannot be read, is not UTF-8 text or holds more than 400,000 characters
  stops the check and is named, and nothing is sent. So does a folder of more than 256
  files.
- The answer has three lists: **Refused** (the rules the folder breaks), **Worth a look**
  (what a reviewer may want to read) and **Operations it names** (an operation the
  server's build does not hold is marked; one it holds says the role a call needs,
  whether MCP serves it and the toolsets that list it, as on a skill's **Checks** tab).
  The name, the description and the content hash the folder declares follow.
- A finding that has a section on the [skills page](skills.md#check-a-folder) links to
  it with **What to do**, here and on a skill's **Checks** tab.
- A folder with no refusal is a package Loom accepts. The check does not say whether the
  folder's text is safe to follow.

**New skill** and a skill's **Edit** open an editor for `SKILL.md`. **Send for review**
stores a [draft](skills.md#a-namespaces-skills): the namespace's writers read it, no
session is served it, and a signed-in administrator of the namespace other than its author
publishes it. The editor says so under the text, or that the server runs without sign-in
and its skills stay drafts, or, on a single-user server this machine alone reaches, that
you publish the draft yourself.

- **Edit** opens the skill's latest revision and says who saved it and when. The save
  names that revision, so it never replaces one its author did not see.
- The text is checked when the editor opens and 0.4 seconds after the last keystroke. The
  three lists of the check show under the text, the first named **Blocks saving**. **Send
  for review** works only on a check of the text now in the editor that refuses nothing.
- The skill's other files are saved with the text, unchanged. They change through
  **Import a folder**.
- Once the revision names evidence or an entry is added, **Evidence this draft cites**
  has one checkbox for each of the revision's entries in a namespace you can read. An
  available entry is checked, and unchecking it
  leaves it out of the save. A gone entry is unchecked and cannot be checked: a draft
  cannot cite a row that does not exist. The save sends the checked entries and the
  added ones. While the
  latest revision is not the published one, the same text with fewer entries is stored as
  a new revision, which is how a draft that evidence blocks is saved again without it;
  over the published revision it stores nothing. Under the
  group it says how many entries are in namespaces you cannot read and how many no longer
  exist: a save from the editor carries neither. A server one release behind stores the
  draft without its evidence, and the confirmation says so.
- **Cite a run or a memory…**, under the group, opens one row: **Run** or **Memory**,
  its id and **Add**. An added entry is in the namespace that holds the skill and is not
  read before the save; the group lists it with **Remove**. A draft cites at most 50
  entries, an entry the draft already cites is refused in the row, and an id typed and
  not added keeps **Send for review** off. When the server finds no such row, the entry
  says "No run with this id in this namespace. Nothing was saved.", or the same of a
  memory. The editor sets no source for the skill.
- **Note (optional)** takes at most 500 characters on what the revision changes and why.
  **History** shows it with the save.
- When the skill's latest revision is not the one your text started from, nothing is
  stored: someone saved or deleted a revision in between, or a new skill's name is already
  held. The editor shows the latest revision beside your text to merge, and the next save
  names it. With no revision left, the next save starts the skill as a new one. A draft
  started from memories keeps those memories as its evidence, and the editor says how many
  entries the latest revision cites that the save leaves out.
- A text saved on top of a revision keeps that skill's name: **Send for review** is off
  while the text names another skill.
- A save the server refuses, such as a namespace at its limit of skills, shows the
  server's reason and keeps the text.
- Closing the editor with unsent text, or with an entry unchecked, asks first, and so
  does leaving the page. The browser keeps no draft: work kept between sittings lives in a
  folder.

**Import a folder** reads a folder as **Check a folder** does, checks it, and names what a
save would do: start a new skill, or save a draft on top of the latest revision, with who
saved that revision and when, and who publishes the draft. **Send for review** works once
that is read, and sends the files as they were read, with the dialog's
**Note (optional)**, which is the editor's. An import sends no evidence: when
the revision it replaces cites entries, the dialog says how many and that an imported
folder cites none. **New skill** and **Import a folder** save to the namespace in
the header.

**Delete…**, in a row's menu and on a skill's page, deletes the skill and every revision it
holds; **Delete this revision**, on a skill's page, deletes the revision shown. The
confirmation names the skill and how many revisions it holds, or the revision and whether
it is the served one, and says that the audit log keeps its rows. The answer says what was
deleted and whether the text has left the server's table: **Removal started** with **Check
again**, which asks once more, or that no text is left. [Skills](skills.md#delete-a-revision-or-a-skill)
describes what a delete removes and how often a namespace may delete.

The list, a built-in skill's page and **Check a folder** need `viewer` on the namespace
the header selects. A namespace's skill is read in its own namespace: every revision by a
writer of it, what was published by any other reader.
**New skill** and **Import a folder** need `writer` on the header's namespace, **Edit**
needs `writer` on the skill's namespace, **Fork to another namespace…** needs `viewer` on
the skill's namespace and `writer` on the one picked, and the deletes, **Publish**, **Send back** and
**Archive…** need `admin` on it; a control your role cannot use stays in view and says the
role it needs. A collection, a repository and a
tracker hold no skill: with one in the header the page says so and offers no way to write
one. A server that does not serve the skill operations, as a replica of the earlier build
during a [rolling upgrade](../architecture/rolling-upgrades.md), shows one line saying
skills are not available, with no action.

### Copy rules

**Copy rules** (`/copy-rules`) is the third tab of Memories. It lists the
[copy rules](namespaces-and-sharing.md#copy-rules) stored in the namespace the header
selects, one row a rule, and reads them once when it opens. A copy rule is the namespace's
saved criteria for copying memories into it from another namespace of the org. A stored
rule copies nothing, approves nothing and gives nobody access to the source. A rule is
evaluated when someone previews it, when its owner runs it, and on the schedule its owner
turned on.

| Column   | Shows                                                                                                                                                                    |
| -------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Rule     | The rule's name. A rule keeps it.                                                                                                                                        |
| From     | The namespace the rule reads. A rule keeps it.                                                                                                                           |
| Selects  | The conditions in words, such as "key starts with runbooks/; pinned". A memory is selected when it meets every one.                                                      |
| Owner    | The person who saved the rule.                                                                                                                                           |
| Revision | A number that rises by one each time the conditions change. Enabling or pausing a rule does not change it.                                                               |
| Schedule | A **Run on a schedule** switch for the rule's owner. Anyone else reads the schedule in words. Under it, what the rule's last scheduled run did and when the next is due. |
| Enabled  | A switch for the rule's owner. Anyone else reads **On** or **Paused**.                                                                                                   |

A rule whose conditions the server cannot read, such as one a later build saved with a
condition this build does not know, says so in place of its conditions. It shows its state
and its schedule as text, and it can be deleted but not switched or revised.

| Action                                    | Who                                                                 |
| ----------------------------------------- | ------------------------------------------------------------------- |
| See the rules, their schedules and runs   | Every viewer of the namespace.                                      |
| **Add copy rule**                         | A writer of the namespace. The rule is theirs, and is saved paused. |
| Enable, pause, **Revise**                 | The rule's owner, while a writer of the namespace.                  |
| **Preview**                               | A writer of the namespace who can read the rule's source.           |
| Run a previewed rule                      | The rule's owner, signed in as a person, while the rule is enabled. |
| Schedule a rule, or turn its schedule off | The rule's owner, while a writer and while the rule is enabled.     |
| See the past runs                         | Every viewer of the namespace.                                      |
| **Delete**                                | The rule's owner, while a writer, or an admin of the namespace.     |

An action you may not take stays in the row's menu, unavailable, with its reason. The
server stores a rule only for a signed-in person, so a service account's save is refused
and the dialog shows the refusal.

**Add copy rule** opens a dialog for the rule's name, the namespace to read and the
conditions. The name is lower-case letters, digits, `_` and `-`, at most 64 characters.
**From** offers the namespaces you can read, without this one and without collections;
the server decides whether the source may be read. When your namespaces cannot be read,
**From** says why and offers none. The conditions are a type, a key prefix, tags a memory
has all of, tags it has any of, pinned only, verified by another person only, a number of
days since the last update, an agent, and **Served to at least (readers)** with **in the
last (days)**: the memory's current text was served to that many readers other than its
writer, 1 to 20, in that many days, 1 to 90. Give both numbers, or leave both empty. A
rule needs one of the first six: the days, the agent and the served-to numbers only
narrow it. **Type** offers `semantic`, `preference`, `procedural`,
`decision`, `reflection` and `episodic`. A rule may name any other type except `profile`
and `definition`: save that rule through the API, an SDK or the CLI, and **Revise** keeps
its type. A key prefix and an agent are saved as typed, with a space at either end kept. A
refusal is shown on the field it is about: a source you cannot read under **From**, a name
another person's rule holds under **Name**, and read receipts turned off under the
served-to numbers.

**Revise** opens the same dialog with the name and the source fixed. Before a save that
changes the conditions, the dialog names the revision the rule rises to. A save keeps the
rule enabled or paused as it was. For a rule that holds a schedule the dialog says that
editing the conditions turns the schedule off. **Delete** asks once and deletes the rule
alone: the memories it already copied stay.

**Preview** opens a dialog that evaluates the rule and writes no memory. It shows what a
run would do, and a count of zero has no line:

- How many memories would be proposed to the namespace's reviewers, or that there is
  nothing new to propose.
- How many the namespace already holds an unchanged copy of.
- How many wait because the rule holds 25 undecided proposals at most.
- How many are held back, with the count for each reason.

Under the counts the dialog says that everyone who can read the namespace can read a
proposal before it is decided, with **See who can read it** opening the namespace's
members, and that an administrator other than the rule's owner accepts or rejects each
proposal in the review queue. A table lists the first 200 memories, each with its key, its
agent, the first eight characters of its content hash and its outcome. A highly sensitive
memory shows no hash. A memory the namespace already holds is counted and not listed. The
dialog shows keys and hashes and no memory text. A rule that selects more than 1,000
memories is counted up to the first 1,000 with a warning, and cannot be run until its
conditions are narrowed. A refused preview, such as one of a source you cannot read, shows
the server's reason.

| Outcome                                                         | The memory                                                                         |
| --------------------------------------------------------------- | ---------------------------------------------------------------------------------- |
| Would be proposed                                               | A run would write it to the namespace as a proposal.                               |
| Proposed                                                        | The run wrote it as a proposal.                                                    |
| Already proposed and undecided                                  | Is a proposal of this rule nobody has decided yet.                                 |
| Waits for room among undecided proposals                        | Is over the 25 undecided proposals a rule holds. A later run proposes it.          |
| The copy here and the source differ. The copy is kept as it is. | Has a copy here, and the source or the copy changed since.                         |
| No longer selected. Its copy stays.                             | Has a copy here the rule proposed, and the rule no longer selects its source.      |
| The key is used here by another memory                          | Has the key of another memory here, or of an earlier memory of this evaluation.    |
| Its copy was deleted here                                       | Was copied and the copy deleted, and the source has not changed since.             |
| Its copy was rejected here                                      | Was proposed with this text and a reviewer rejected it.                            |
| Awaiting review in the source                                   | Is itself a proposal in the source, or a rejected one.                             |
| Not current in the source                                       | Is superseded, conflicted, a duplicate, expired or not active in the source.       |
| Marked highly sensitive                                         | Is graded highly sensitive in the source.                                          |
| Redacted                                                        | Is redacted in the source.                                                         |
| Profiles and definitions are not copied                         | Is a profile or a definition.                                                      |
| Already a copy from another namespace                           | Is itself a copy.                                                                  |
| Changed while the rule ran. The next run looks again.           | Changed in the source between the evaluation and the write.                        |
| Blocked by a guardrail of this namespace                        | Has a text the namespace's guardrails refuse.                                      |
| The key here is locked                                          | Has a key that is locked here.                                                     |
| Could not be written. Run again to retry.                       | Failed to write for another reason. A later run tries it again.                    |
| Held back for a reason this dashboard does not know             | Has an outcome a later build of the server names. It is never counted as proposed. |

The dialog's one primary button runs the rule at the revision the preview answered, and
its label names the count: **Propose 12 memories**. It is unavailable, with its reason,
to anyone but the rule's owner, while the rule is paused, when the rule selects more than
1,000 memories and when there is nothing new to propose. After a run the dialog shows how
many memories were proposed, how many could not be written and how many were held back,
with the run's rows; an administrator of the namespace also gets a link to the review
queue's proposals. When the rule was revised or paused after the preview, the run is
refused, the dialog says the rule changed and offers **Preview again**, which reads the
rule and its preview again. A run sent while another run of the rule is writing asks you
to try again in a moment, and any other refusal shows the server's reason; the preview
stays on screen. A replica that only previews, as one of the earlier build during a
[rolling upgrade](../architecture/rolling-upgrades.md), answers a run with a preview: the
dialog says nothing was proposed and to try again in a moment. The page has no control
that accepts or rejects a proposal: the Review queue's Proposals tab does that
([the Review queue](#the-review-queue)).

**Schedule** holds the owner's **Run on a schedule** switch, over the line "Runs propose;
someone other than you accepts". Turning it on opens the preview with one primary button,
**Save schedule**, in place of the run. Under what the preview answered, the dialog has a
**Run on a schedule** checkbox, ticked as it opens, over the schedule's fields:
**Every**, a number, and **hours** or **days**. The interval is 1 hour to 30 days, one
day as the dialog opens, and a value outside it reads "Enter 1 hour to 30 days.". The
button stores a [schedule](../architecture/copy-rules.md#schedule) at that interval for
the revision the preview answered and runs nothing. With the checkbox unticked the fields
leave, and the button stores no schedule and closes the dialog. The button is unavailable
until the preview answers, after a refused preview and
for a rule that selects more than 1,000 memories, and it is available when there is
nothing new to propose: a schedule is for what matches later. A consent the server refuses
stores nothing, the switch stays off and the dialog shows the server's reason: the rule
changed since the preview, the deployment does not require sign-in, the owner's sign-in is
revoked or deactivated, the owner's access to either namespace is not by a grant, a
namespace is restricted, or the access check could not be made. A replica of the earlier
build during a [rolling upgrade](../architecture/rolling-upgrades.md) stores no schedule:
the dialog says nothing was scheduled and to try again in a moment. Turning the switch off
saves at once, with no dialog.

Under the switch the row says the interval in words: "Runs daily", "Runs every 3 days",
"Runs every 6 hours" or "Runs every hour", whichever surface set it. A stored interval
has no edit control: the owner turns the switch off and on again, which opens the preview
with its fields at one day, whatever the rule held. Enabling, pausing and **Revise** send
no schedule. A paused rule keeps its schedule: it adds "; paused" to those words, as in
"Runs daily; paused", and its switch is unavailable until the rule is enabled. A paused
rule that holds no schedule reads "Enable the rule to schedule it." under its
unavailable switch. Anyone but the owner reads the same words, or "Not scheduled", with
no switch.

Under the schedule every viewer of the namespace reads what the rule's last scheduled or
requested run did, and when the next is due:

- "Not run yet; due" and a time, for a scheduled rule that never ran.
- "Last run", a time and "proposed" with a count, then "Undecided" with the rule's
  undecided proposals when that run ended. Writes that failed are counted on the same
  line.
- "Last run", a time and one of the lines below, for a run that waited, stopped or failed.
- "Next run" and a time. A due time that has passed reads "due now". A paused rule and a
  rule with no schedule keep their last run line and show no due time.

| Line                                                                                | The last run                                                                      |
| ----------------------------------------------------------------------------------- | --------------------------------------------------------------------------------- |
| Waiting: 25 proposals undecided. Decide some and the next run proposes more.        | Proposed nothing, because the rule held its 25 undecided proposals.               |
| Stopped: the owner no longer reads the source or writes here by a grant.            | Was refused: the owner lost a grant on the source or on this namespace.           |
| Stopped: the owner's sign-in was revoked or deactivated after they scheduled it.    | Was refused: the owner can no longer sign in.                                     |
| Stopped: a scheduled run never reads a restricted namespace.                        | Was refused: the source or this namespace is restricted.                          |
| Stopped: the rule selects more than 1,000 memories. Narrow it.                      | Was refused: a run never covers a part of what a rule selects.                    |
| Stopped: read receipts are off, so the served-to condition cannot be checked.       | Was refused: a condition on recorded reads cannot be checked.                     |
| Stopped: this server cannot read what the rule selects.                             | Was refused: the stored conditions hold one this build does not know.             |
| Failed: the owner's access could not be checked. It is tried again within the hour. | Failed while reading the owner's access.                                          |
| Failed. It is tried again within the hour.                                          | Failed for another reason. The server log holds it.                               |
| Stopped. The reason is shown to the rule's owner and to readers of the source.      | Was refused or failed, and the viewer neither owns the rule nor reads its source. |
| Stopped for a reason this dashboard does not know, with the code.                   | Has an outcome or a reason a later build of the server names.                     |

When the deployment makes no scheduled run
([the switch](../architecture/copy-rules.md#the-switch)), the page says above the rules
"Scheduled runs are turned off on this deployment. Schedules are kept.". The switch still
stores a consent, which takes effect when runs are turned on, and no due time is shown.

**Past runs**, under the rules, is closed when the page opens and reads nothing until it
is opened. It lists the previews and runs of the namespace's rules in the last 90 days
from the namespace's [audit log](observability/audit.md), newest first, 50 at a time with
**Load more**: when, the rule and its revision, by whom, the kind, and how many memories
were proposed, held back and failed. Kind reads "Preview", "Run" for the owner's own run,
"Scheduled" for a run the schedule started, or "Requested" for a run a service account
asked for. By names who asked for a preview and the owner on whose authority a run was
made; a requested run reads the owner, then "requested by" and the account. A preview's
count reads as what it would have proposed. The counts of a rule's source namespace go only to a reader
of that namespace: for anyone else the Held back cell reads "withheld", and so does the
Proposed cell of a preview, while a run's Proposed and Failed cells keep their counts,
which record what was written into this namespace. A record the dashboard cannot read
shows when and by whom alone. The list covers every rule of the namespace, a deleted rule's included, and has no
filter by rule. A namespace that holds no rule shows it under the empty state.

A repository index and a tracker namespace hold no copy rule: with one in the header the
page says what the namespace holds instead. A server that does not serve the copy rule
operations, as a replica of the earlier build during a
[rolling upgrade](../architecture/rolling-upgrades.md), shows one line saying copy rules
are not available, with no action.

### The Library

The Library (`/library`) holds knowledge documents. There a person can:

- add a file, which is uploaded for the server's extractor, badged beforehand with the
  format `knowledge.formats` says it is read as, and whose ingest is followed to the
  revision it publishes, with **Stop ingestion** (`knowledge.ingest_cancel`) while it
  runs;
- add several files at once, picked or dropped, each its own document followed in a list
  with **Retry failed** and **Stop** ([many
  files](knowledge.md#many-files-from-the-dashboard));
- add a folder, which becomes a collection with its folders nested inside it; on My
  files or a namespace, the person picks a top-level collection or files kept with their
  folder paths ([a folder](knowledge.md#a-folder-from-the-dashboard));
- add pasted text;
- preview and download a document and edit its metadata;
- move documents with **Move to…** on a row or a selection (`knowledge.move`), to a
  collection the person adds to, My files or the namespace at the top ([moving
  documents](knowledge.md#moving-documents)); beside the tree, a row dragged onto a
  place, with the selection when it is in one, opens **Move to…** set to that place, and
  only the places **Move to…** lists take the drop;
- delete documents: the notice a delete raises carries **Undo** (`knowledge.restore`),
  which restores the document's last deleted revision, whichever delete retired it; a
  bulk delete's notice has none;
- review the typed tables a document's file became from its preview's **Tables** and
  approve their column types (`knowledge.dataset_get`, `knowledge.dataset_approve`);
- find a passage inside the documents with **Find a passage** (`knowledge.search`): each
  hit is cited by its revision and place, in lines, a key, pages or slides, or rows, and
  opens its document.

Where the page is at least 1036 px wide (from a 1280 px window with the sidebar open;
**Ask AI** beside the page narrows it), a tree beside the documents lists where they can
be: **All documents**, the namespace picked at the top, **My files**, the person's
[collections](../architecture/sharing.md) nested as they sit (a button before each one
that holds others shows or hides them, which the browser remembers per person and org;
the one shown and its parents open by themselves), and **Shared with you**
(`collection.list`); **New collection** at its foot turns into a title field that says
where the collection goes: inside the collection shown when it is pressed, if the person
writes there, else at the top level. Narrower, a select above the list shows **All
documents**, the namespace or one of the collections, as a tree with each one's title
and description (its `col-…` address in **About this place**; a title shown twice
carries its address); `?collection=` names it (`?place=all` names All documents). At
every width the browser tab names the place shown.

**All documents** is one list of the documents of every place the person reads in the
Library (the namespace at the top, **My files** and the collections, in the tree's
order), read in one `knowledge.list` call that names them in `namespaces`, up to the 101
places one call takes; the rest are said to be left out. Each row says where it lives,
as a link to that place, and takes its writes from that place's role: a row of a
collection the person only reads has no checkbox and its writes say why, and **Move
to…** takes a selection from one place at a time. What the read left out is said above
the rows, never as part of the whole: when the read is refused, each place is read alone
to name the ones refused (and any whose own read then failed, with **Read again**), and
the rest are listed; a place refused is left out of later reads, still named, until the
collections answer again (they are read again the first time a place is refused, and a
grant that had not reached the reading replica yet is then read); any other failure is
the list's error, with **Retry**. The figures line counts the places read ("4 of 5
places"), or only those read ("3 places read") while the collections could not be loaded
or their list stops early. From a server a release behind that reads one place per call,
the page says only the first is shown, and a **Load more** that server cannot continue
reads the list again from the top. Its **Add document** adds to the namespace at the
top, else to **My files**.

On any other place, while something is searched, a choice under the search bar keeps the
search in **This collection** (**This namespace** on a namespace) or takes it
**Everywhere**, which reads every place, for the list and for **Find a passage** (the
places the list read, saying how many it leaves out; the panel stays open and asks again
when the scope changes), each row saying where it lives; All documents always searches
everywhere.

A collection's path from the top runs on one line above the list (beside the tree, it
ends with the collection's title): the place above, the ones above the parent folded
into a dots button, and the parent, each a link (a parent the person cannot read shows
as a dots button, which gives its address when tapped). From 640 px wide the collections
inside the one shown sit as a row of folder chips above its documents (on a phone the
select lists them), and, where the tree is not shown, on **My files** and on a
namespace, below the documents **Collections** lists the person's own top-level ones
(and their own whose parent they cannot read), with **Shared with you** below them: the
collections the person reads or writes but does not administer (one inside another
shared with them shows inside it), each list naming the parents of a collection inside
another, in words for a parent missing from the list (`collection.list` names no owner,
so one shared as admin sits with the person's own, and the role is the token's: a token
capped below admin lists the person's own here too). Each list of places in the tree
shows its first fifty (the way to the place shown always among them), the chips and each
list below the documents their first six, and each Show more adds fifty; on a phone the
path is one back button beside the select, and the select, a tree, lists the collections
inside. On a code or tracker namespace, or none, the select lists only collections; with
no namespace at the top, the Library opens **My files** (a token that is not a person's
has no files of its own: it stays on the top level, which lists the collections).

Under the path, a collection's header says who can see it, in words: the grants on it
and on the parents it inherits from, as far as the person can read them (`grants.list`,
[inheritance](../architecture/sharing.md#the-model)); **My files** say they are the
person's alone. The header then says whether the place is in the person's sessions
(`in_sessions`): a collection taken up gives the coding plugins' file hook its documents
that cover a file being read or edited (`collection.list`), and a namespace its guide
and pinned memories at session start (`namespace.list_mine`); one not taken up offers
**Take it up** (a visit, `namespace.mark_seen`), which the collection's menu also holds.
**My files**, which is in them wherever the knowledge search spans personal collections,
and **All documents** say nothing of it.

**Share**, beside **Add document** (its icon alone on a phone), opens the collection's
members in place for its admins (`grants.*`), with who else can see it through each
parent listed beneath them, read-only and linked to the parent; anyone else gets **See
who**, the same dialog with its controls unavailable. Besides **Take it up**, the
collection's menu holds **Budget…** and **Regression suites**, both unavailable below
admin, the second opening [the collection's suites](#regression-suites), and for its admins
**Move…** and **Delete collection**: they move it under another collection or to the top
(`collection.move`; beside the tree, dragging it onto a collection it may go inside, or
onto **Drop here for the top level**, opens that move set to it) and delete it, which
erases what it holds (`collection.delete`). **New collection** creates one from a title,
inside the one shown when the person writes there; the server derives its address, and a
title already used inside the same collection (at the top level, one of the person's
own) opens that one (with **Choose the address myself**, the title is kept as given)
([names and titles](../architecture/sharing.md)). The header's **New** adds to the
header's namespace, so while the Library shows a collection, or a namespace that holds
no documents, it offers no **Document**: the Library's own **Add document** adds where
the Library shows. The select finds a collection by its title, address or description as
you type.

**Sources**, in the header's actions and counting them (its icon alone on a phone),
opens the document sources of the shared namespace or collection in view below the
header, with their last sync; the [sources table](knowledge.md#document-sources) says
who changes them.

A document's row says whether its sections are possibly stale, with the **Possibly
stale** and **Mine to act on** filters, and a marked document opens on its text with a
callout above each marked section. A row a live document replaces names it (**Replaced
by …**), property filters and **Hide replaced** narrow the list (`property_equals`,
`exclude_replaced`), and the document view adds the **Built from**, **Built into** and
**Properties** panels and **Replaces…**, which sets the documents it replaces
(`knowledge.update_metadata`) ([living documents in the
dashboard](living-documents.md#library)).

A document whose original hid text carries a **Hidden text** badge (**New hidden text**
when a passage arrived after a person's review), one whose extraction did not check for
it **Not checked for hidden text**, and **Holds hidden text**, in the figures line
(under the search on a phone), lists only those holding it
(`knowledge.list holds_hidden_text`; a server a release behind lists
every document, and the page drops the filter and says so). Its preview reads the
passages (`knowledge.get include_hidden`): a banner above **Extracted text** lists each
one with where it sits in the original, and, for someone who can write there, **Show to
agents** or **Hide from agents** beside each, **Show all to agents** and **Reset**
(`knowledge.update_metadata hidden_visible`; a choice a server a release behind ignored
is said not to be available); the text shows each passage dimmed, struck through while
agents do not read it ([hidden text](knowledge.md#hidden-text)).

See [knowledge](knowledge.md).

### Library writes and the revision you opened

Each Library write of one document stores only over the document the person opened, with
`expected_revision` ([concurrent edits](knowledge.md#concurrent-edits)):

- **Add**, of a file or of pasted text, creates only: nothing is stored where a document
  is live. A file's address is checked before its bytes are sent, and its ingest carries
  the same guard, which a write that lands first fails.
- **Replace content** (**Edit content** and **Re-upload** in the preview), **Edit
  details** and **Delete** store only over the revision the preview loaded, else the one
  read as the dialog opens or as the delete is confirmed. The dialog's title,
  description, tags and source link come from the document's row in the list, which can
  be older than that revision: when the document's text was written, or its title or
  tags edited, after the list was read, the dialog or the delete sends nothing, says the
  document changed since the list was read and offers **Reload**. A delete that finds no
  document live is sent create-only, so a document added at the address meanwhile stays.
- A document stored before Loom numbered revisions is written without the guard. A
  replace numbers it; an edit of details or a delete does not.

An edit of details keeps the revision, so the guard does not see it. The list check sees
an edit of the title or tags made before the dialog opened, but not an edit of the
description alone, which it does not compare; a save stores over an edit of details
made after its dialog opened.

When another write landed first, nothing is stored. The dialog keeps what was typed and
says what is live now: its revision and when it was written, who wrote it when the
server's answer names the writer (the check of a file's address and the read as a dialog
opens do not), and the server's note; **Copy your text** copies the pasted text. A
replace, an edit or a delete offers **Reload**, which closes the dialog, reads the list
again and opens the document with its row as it is now. An add whose address is taken
offers **Replace it**, over the revision the notice names, and **Add as** the first
address after it at which no document is live (`guides/setup-2.md` after
`guides/setup.md`). A replica of the earlier build ignores the guard and stores the
write, which the dialog reads as stored
([rolling upgrades](../architecture/rolling-upgrades.md)).

The writes of many documents are not guarded: a folder or several files replace the
documents found at their addresses whatever their revision (each new one is added only
where none is live), and neither a bulk delete nor **Move to…** names a revision.

### Served revisions

**Served revisions** shows which revisions of one item reads were served, and the runs
behind each. It is a section of the memory drawer (after **Evidence**; a definition opens
in the same drawer), of a document's preview in the Library and of a skill's **Fetches**
tab. It is folded until you open it, and reads `run.revision_runs` when it opens and when
its window changes; it writes nothing. What each count means is on the
[runs page](runs.md#what-an-items-revisions-were-served-to): the section prints the
server's counts, flags and sentences and adds none of its own.

- **The window** is 7, 30 or 90 days back from now, 30 when the section opens. An item
  read too often for one request shows the server's refusal beside the control, which
  stays so a shorter window can be chosen.
- **The section lists the 10 most recently served revisions.** **Show more revisions**
  lists 10 more at a press, up to 50. Past that the section says "Set an earlier end date
  to see older ones.", and **Served before**, a date beside the window, sets that date.
  When the server cut the oldest served versions from the read, the section says so and
  to choose a shorter window.
- **A row is one revision**, the most recently served first: its versions, when a memory
  revision was written, when it was first and last served, the runs that read it, their
  grades (Pass, Fail, Ungraded), for a memory whether those runs reported relying on it
  (Reported, Retrieved only, Unknown), and its readers. Under the row stand the server's
  sentence for the revision and its flags. A document has no write time column, and a
  skill's table has the versions, the runs and the grades only. The reads whose revision
  was not recorded are one row, **Revision not recorded**, and a revision the record
  holds without a version reads **No version recorded**.
- **A row unfolds** to its readable runs: each run's id links to the run on the Runs
  page, in the namespace that stores it, with its status, grade and duration. A revision
  whose runs are all [stored where the read did not look](runs.md#runs-stored-where-the-call-did-not-read)
  says so.
- **Runs are read from the item's namespace and from the other namespaces you can read**,
  at most 100 of them: your own first, then the rest by name. When you can read more, a
  line says how many were not looked for. When the server refuses the read because of a
  namespace it names, or because their run rows are more than one request reads, the
  section reads the item's namespace alone and says how many namespaces it left out, with
  the server's reason.
- **Problem reports** show to an administrator of the namespace: how many open and closed
  [reports name the revision](runs.md#problem-reports-on-a-revision), each as a link to
  the report in the Review queue's Reports tab, and the reports the revision resolved. A
  report opened there that names a revision has a folded section, **Runs of this
  revision**, read when it is first opened, which shows this panel for the report's
  item. In that section alone, a revision's row carries the badge **Reported** or
  **Resolved here**.
- **Harm labels are not in the table**: they are counted against the key, not a version.

Two revisions that each have a recorded version can be compared. Each row has a checkbox,
and with two ticked **Compare**, beside the window, opens a **Comparison** panel under the
table. The panel reads `run.compare_revisions` for the window and the run namespaces of
the listing and prints the server's figures and sentences, which
[comparing two revisions](runs.md#comparing-two-revisions) defines; it computes none.

- **The baseline is the older revision**: the one named by the lower version, whichever
  was ticked first. The other is **Compared**. A revision is named by its lowest version
  that no other listed revision holds: the record can hold one version under two
  contents, and the operation refuses a version that two revisions hold. With two ticked,
  the other checkboxes are unavailable until one is cleared. A revision with no recorded
  version cannot be ticked, and neither can one whose every version another listed
  revision also holds. A listing with fewer than two revisions that have a recorded
  version has no checkbox and no button, and says what a comparison needs.
- **The table** has a column for each side and a row for each figure: the runs, those
  that passed, failed and are ungraded, the pass share with its interval, for a memory
  the runs by reliance, the median and the 90th percentile duration, the runs with no
  duration, the agent execution cost with its turns, and the runs with a known and with
  an unknown cost.
- **Missing data is said in words, never as zero**: a side with no graded run reads "no
  graded run" and has no interval, a side with no known cost reads "unknown", and a side
  with no duration reads "no duration recorded".
- **Under the table** stand the server's statement, the runs that were served both
  revisions, the runs the filters left out, and the work the cost does not include.
- **Filters** are chips for the agents, environments, models and clients of the two
  sides' runs, each with its runs on either side. Pressing a chip reads again for the
  runs with that value, and **Clear filters** takes every chip off. The chips stay those
  of the unfiltered comparison, so a filter can always be taken off again. A field whose
  values differ between the sides shown carries the badge **Differs between the sides**.
- **Regression suites** shows to an administrator of the namespace, for a memory: each
  suite revision that holds a
  [result set for either content](runs.md#suite-result-sets-of-the-two-contents), the
  suite's name as a link to its page. At most 50 suite revisions are listed, and a line
  says when more hold a set. A side the suite holds no set for reads "no set under this
  revision's stored hash".
- **The panel states an association, not a cause**: the server's note says so above the
  figures. It names no winner, draws no difference between the columns and ranks neither
  side.

Another window closes the panel, since its answer was read for the earlier one, and
keeps a ticked revision the new listing still names by the same version. A comparison
the server refuses as too wide shows the refusal in the panel. The window stays, so a
shorter one can be chosen; the filters stay when a comparison of the pair had already
answered, and a first comparison that is refused has none.

A read that has no record in the table may still have happened, and the section says so
under it. A server that does not serve `run.revision_runs`, as a replica of the earlier
build during a [rolling upgrade](../architecture/rolling-upgrades.md), shows no section;
one that does not serve `run.compare_revisions` answers the first press of **Compare**
with a line saying that it cannot compare revisions, and the section then draws no
checkbox and no button.

### Document rules and protection

A place's rules for its documents ([living documents](living-documents.md#protected-documents))
are set in two places, with the same two controls: **Agent drafts** (Off, or Agent
drafts, which first lists what it changes and saves from there) and **Protected
prefixes** (each with who set it and when, **Remove**, **Add a prefix**, and **Protect
every document here** for `""`). Both are unavailable, with the reason, to a token that
is not a person's and on a server without sign-in that is not single-user. Each prefix
change is applied to the prefixes read from `namespace.get` just before it is sent, so a
prefix another admin set since the dialog opened stays.

- **A namespace's** are the **Documents** section of its settings, read from
  `namespace.get` and saved through `namespace.register`, above **Automatic anchors** and
  **Documents here describe repository**. A server that serves no rules shows no section,
  and one that ignores a field says so beside the control.
- **A collection's** are in **Document rules…** in its menu (`collection.document_rules_set`),
  read from `namespace.get` as it opens; until that read answers, it offers no change.
  Its **Documents** section holds the same four controls as a namespace's. They apply to
  that collection only, and no weekly reminder covers it, which the dialog says. It lists
  the collections inside it with their rules, marks those the last save of its prefixes
  or Agent drafts named as lacking one, and **Apply to child collections** adds its
  prefixes and Agent drafts to each one the person administers, read just before,
  removing nothing they hold and listing each result. Anyone who reads the collection
  opens it; only its admins change anything.
  **Protect every document…** in the same menu adds `""` to the prefixes it reads just
  before, naming the collections inside it, which it does not cover. In the tree, a lock
  marks a collection with a protected prefix and a pencil one with Agent drafts on.

In the Library, a lock on a row says the document is protected (its words name who
protected it and when, or the prefix that covers it), and the preview says the same with
**Remove protection** for a document protected one by one. **Protected only**, beside
**Dates**, lists only protected documents (`knowledge.list` `protected`); a server that
ignores it drops the filter and says why. With documents selected, **Protect…** protects
each one (`knowledge.update_metadata` `protected`), skipping a repository's documents
(protected in the repository) and those protected already, and **Remove protection**
removes each one's protection; a document the server refuses is named with its reason.

### Draft review

An agent's draft of a document ([reviewing drafts](living-documents.md#reviewing-drafts))
opens in a dialog over the document's preview in the Library: from **Review** in the
preview, which lists its drafts of the last 30 days with their state; from the Review
queue's **Document drafts** tab; and from the link an agent's answer gives
(`/library?namespace=<ns>&doc=<uri>&draft=<id>`, or `collection=` for a collection).
Closing it leaves the preview open. A new document's draft, at an address no document
holds yet, opens on its own, and closing it leaves the address; its row in the Review
queue says it is a new document and names the documents publishing marks replaced. The
callout of a marked section an open draft clears offers **Review the draft** first, and
**Replace…** on a document with open drafts says the new revision outdates them, with
**Review the draft**. A row with an open draft shows **Draft waiting**, and **Has draft**
beside **Protected only** lists only those rows (`knowledge.list` `has_open_draft`; a
server that ignores it drops the filter and says why).

The dialog shows the change note first, then who made the draft and when, the revision it
builds on and who published the live one, the draft beside the published revision
(rendered, or as source with their diff) and, while the draft is open, what publishing
does: the address it creates for a new document, the documents it marks replaced and the
sources it records it built from (each one the person cannot replace or read says
publishing is refused), the documents it no longer marks replaced and the sources it no
longer records, the sections it clears, the marks opened after the draft, the other open
drafts it outdates and the source whose next sync overwrites the edit. A draft of the live
text says `Publishing applies its links; revision N stays live`. A character that displays
as nothing is shown as `⟨U+XXXX⟩`, and a draft that adds any says how many. **Publish**
(`knowledge.draft_decide` with the hash of the draft text shown) takes an optional note
and **Reject** a required one; a draft changed since the dialog read it is refused and
read again. An outdated draft offers only **Reject**, a decided one shows its decision,
and a token that is not a person's sees why both are unavailable. The tab's count joins
the Review queue's badge for a writer, and **Document drafts in collections** names the
other places where drafts wait. A stewardship row counts its document's open drafts.

### Ask AI

![The Ask AI panel answering a refunds question, its numbered citations checked against what Loom holds](../assets/screenshots/assistant-answer.webp)

The **Ask AI** button in the header, right after the search field (its icon alone below 1280
px), opens the chat with the [assistant](../architecture/assistant.md#surfaces) on every
page, and closes it again while it sits beside the page; no key opens it, and the search is
the other way in. Its tooltip says what it does, with the reason it cannot answer when one
is known; it looks pressed while the panel is open. After **Skip to main content**, a second
skip control, **Go to Ask AI**, opens it with the focus in its field. The button is never
disabled; its icon and name say when an answer is coming in, when one ended unseen, with the
panel closed and not shown in the search's card (until it opens again; a reload forgets the
mark), and when the assistant cannot answer, in which case the panel says why. On a
deployment whose chat is not set up it keeps its plain icon: the panel then holds the
starters, Loom's own reads.

The panel has one header row: the title, **Ask AI**, and the namespace in muted text, then
icon buttons, each named and with a tooltip: **New chat** (unavailable while an answer is
coming in), **History** (pressed while History shows), **Expand** (from 1024 px) and
**Close**; once the session has ended only **Close** stays, over the line that asks to sign
in again. The chat asks about the header's namespace under the person's own access: the
answer streams in as text with Markdown emphasis, lists, tables and code (no HTML, images or
links), each citation drawn as a number by where it first appears, as the search's card
numbers it, then its **Sources**, one row per citation as the server checked it, led by the
same number, which in the text links to its row once the check ends, named as the reader
knows it (a memory by its key, with its kind and version in the row's tooltip), a memory
or document citation found in Loom opening where the dashboard shows it (named, and opening
nothing, while the conversation is about another namespace than the header's), a help citation
found in the build's docs linking its section on the docs site, and any citation not found
reading "not confirmed" with why, and a label for the answer's
[support](../architecture/assistant.md#support), none on an answer that makes no claim,
such as a greeting or an abstention. While it answers, its working line names the latest call
it made ("Read the audit"), or "Answering…" before the first; a call that failed or was refused
reads "Couldn't read …", muted. Under the finished answer the disclosure **What it read (n)**
lists every call (see [steps](../architecture/assistant.md#steps)). **Stop** ends an answer;
closing the panel or leaving the page does not. Once the text is complete Stop goes, and the
answer shows "Checking sources…" until its check ends; the next question waits for that check.
An answer whose check never came back (the connection was lost, or the page was left) reads
"Check didn't finish". Each question goes with the conversation's newest 50 messages.

An answer's actions are small named icon buttons under it (44 px under a coarse pointer).
**Copy** copies a finished answer as stored, Markdown and citation markers included. The
last answer offers **Ask again**, which answers its question again in its place with the
page line it was asked with, after it ended or was stopped. An answer that failed says so in
one sentence, "The answer stopped before it finished. Your question is kept." for a stream
cut short, with **Retry** inside the alert where sending it again may pass (the server marks
the error retryable, or the connection was lost); its partial text keeps its numbers,
unlinked. **Edit question**, an icon button on the last question, puts it in the field while
the field is empty; Ask then replaces its answer (with sources when it was asked with them),
and **Cancel edit** empties the field; while an edit is open, Ask again and Ask again with
sources are not offered. Enter in the field asks and Shift+Enter adds a line. A label that
could not confirm the last answer offers **Ask again with sources**, which asks it again
with "Cite your sources." after it, shown with a "With sources" tag. A starter's turn asked
again reads its card again.

A question asked again replaces its answer only once new text comes: until then the turn
stays as it was, and a refusal the panel explains, or an edit that did not go, offers **Try
again** (see [asking again](../architecture/assistant.md#asking-again)).

An empty chat shows one line about what Ask AI answers, its starters, and, under the field,
"Chats are kept in this browser for 30 days." when the chat is saved: for a signed-in person
whose browser lets the dashboard store it, or with auth off for the single user (not where the
browser refused, which the panel says instead).

**Starters** list in an empty conversation, whether the assistant can answer or not, as
full-width rows, the page's own first (documents on the Library, relationships on the Graph,
a user's memories on Profile and Conversations, the worklist on the Review queue): four,
three on a phone, and the disclosure
**More questions** shows the rest in place. They cover what the namespace holds and who
appears in it (`namespace.inventory`), how it is used (the audit over the last 7 days,
`namespace.audit`), what a user, agent or session remembers
([`memory.inspect`](namespaces-and-sharing.md#inspecting-one-user-agent-or-session), with a
form for the id that suggests the users and agents an inventory card found), what its
documents are ([`knowledge.inspect`](knowledge.md#inspecting-a-namespaces-documents)), what
Loom would advise its most active writer (`mentor.brief`), how an entity and its neighbours
relate (a link to the Graph), what could be improved
([`namespace.tune`](namespaces-and-sharing.md#drafting-changes-to-how-memories-are-made))
and what waits for a decision
([`namespace.worklist`](namespaces-and-sharing.md#the-worklist), the last starter except on
the Review queue, where it leads). A
starter reads its **card** with the person's own token, gated on that read's own role and
token scope, and shows it in the conversation: Loom's own read, so exact and with no model
call (except the tune card's entity type drafts, below), marked "Loom's own read ·
<time>", with **Read again**, the audit's window and the mentor's agent and window as
selects that read again, and **Open in <page>** for the page that owns it. A mentor hint
links to the page that owns its plane, an admin page only for a
namespace admin. One line per card goes to the assistant's live region; the focus stays
where it is. With **Also ask the model** on (the default, kept per browser; its line under
it says that off answers from what Loom holds and on uses the namespace's model budget) the
starter also asks its question, naming the card's arguments, as the person's turn, which
spends a model answer; the answer's label is the one every answer gets. With it off the card
stands alone, and while the assistant cannot answer the box is not shown and the card says
why. Each user and agent on an inventory card is a button that runs the subject starter for
it: it reads what that one remembers and asks as the checkbox says, and it is off as the
subject starter is (while an answer is coming in, or when its read is refused and nothing
would be asked).

The card that answers what a namespace's documents are has a line that opens "Lexical
index:" and says how far the namespace's postings are: not read, a reset requested,
complete with when it was checked, filling with the share of the chunks that hold
postings, or not started. Where the last check filled postings or found orphans, the line
ends with how many. See
[inspecting a namespace's documents](knowledge.md#inspecting-a-namespaces-documents).

The **Audit** card ends with **Over time**: the finding counts the curator's scheduled
pass stored by day ([stored findings](namespaces-and-sharing.md#stored-findings)), over a
window of its own. A second select, **Over time**, beside the card's **Window**, offers
**30 days** and **90 days**, 30 as the card opens, where the section shows a read of the
counts. The counts are read with the audit, and again when either select changes or
**Read again** is pressed. The audit's window does not change them:
a stored count is at its report's default inputs. The table has a row for each code
that was above zero on a stored day, by report (audit, validation, worklist) and then
by newest count, with the count on the newest stored day, the count on the first stored
day of the window, the change between the two ("+3", "-2", "no change") and the day the
count last rose. A day with no stored count is a gap, never a zero: the line under the
table says "3 of 30 days stored", and no row or cell stands for a missing day. A code
whose rule did not run on a day reads "not counted" there. A code whose rule changed
after the first stored day says "Rule changed on <day>; earlier counts are not
comparable." and leaves its first count and its change blank; a change on the first
stored day itself comes before every count of the window, which all compare. Further lines name the days a report did
not finish and the worklist kinds the caller is not shown, which show as names
with no count, and say that the weekly reminder speaks for critical audit findings and
validation errors. A row of a finding the audit lists opens that finding in the card; a
worklist row runs the worklist starter, and is off while that starter is; a validation
row shows the check's sentence with a link to
[reading a namespace's health](namespaces-and-sharing.md#reading-a-namespaces-health).
Where no count is stored and none is being stored, the card says that daily counts are
stored when the curator worker runs and the namespace's curator mode is on, and links
to **Namespaces**, where the mode is set in the namespace's Settings; where counts
stopped, the stored days stay under "Counts are not being stored now."; where the
first pass has not run yet, it says when the first count is stored. The table needs a
token for the whole namespace: a token limited to one user or session is not asked
for it, and the card says so under the audit. A failed read of the counts is said
in the section and leaves the audit as it is; in front of a server that does not
serve the counts yet the card has no such section. A card restored from History shows
the table it stored.

The **Worklist** card lists what waits for a person's decision, read with
the operation's defaults (served reads over 30 days, 10 rows of each kind). It has no
window control, and **List all** is its one control over how many rows are read. Each
kind that holds a waiting row is a section (Conflicts, Disputed definitions, Contradicted
by the user, Evidence changed, Upstream changes, Possibly stale sections, Reports, Stale
verifications, Reviews, Proposals, Drafted answers, Skill drafts, Draft suite cases,
Corrections) with why its rows wait and its count; a count the server could only bound
reads "at least M". A section shows five rows, and **Show the other N listed** shows the
rest of a kind the card read whole. A kind the dashboard does not know yet shows under its
own name, and its rows open nothing. A memory row names its key, its writer (the agent, and the
user or session it is filed under) and a high sensitivity. Under the key a steward line
has one of four forms: "Steward <name>", followed by what keeps the steward from acting
and by "falls to <name>" or "nobody can act"; "No steward; the namespace's fallback is
<name>" when a fallback steward can act; "No steward"; or "Steward: not available" when
the stewards could not be read. A review, a report or another entry about a memory or a
document carries the same line. Two lines of numbers follow. The first holds the window's
numbers, which are the key's: "Served N× by A agents, of the namespace's M reads in the
last D days", then the runs the key was served to, "R runs: P passed, F failed, U ungraded
of K readable here", with "(newest E examined)" when the key has more runs than were
examined and "K of E examined runs are stored in this namespace" when some are stored
elsewhere. "runs: not recorded" means the deployment records no read receipts, and "runs:
not available" that the read failed; neither is a count of 0, which reads "no run". The
second line holds the row's own all-time used and harm totals, when it was last written
and, under Stale verifications, who verified it and when. Under Evidence changed it
starts with what happened to the document the fact cites, "Source changed" or "Source
gone"; the card names no document. A row whose key was served to a
run has a **Runs** link, which opens the memory drawer on its Served revisions section. A
legend under the sections says what served, runs, used and harm count, with the server's
sentences on what the served count and a grade cover; what each number proves is on
[the worklist](namespaces-and-sharing.md#what-each-number-on-an-item-proves). The card
shows each number as the server answered it and computes none. It shows no
value and no version, and the live copies of one key are separate rows told apart by their
writer. A conflict, a fact under Evidence changed or a stale verification opens in the
memory drawer under its writer's identity; a proposal opens in the Review queue's
Proposals tab. A waiting thing that is
not a memory row names what it points at, its state and since when it waits: a row under
Reviews is a memory or a document under stewardship whose review needs a person, and it
opens the Review queue's Stewardship tab at that item. A row under Disputed definitions
is a name whose definitions disagree: it shows the dispute's names and its state ("Needs
review"), and opens the Review queue's Definitions tab filtered to the name. A row under
Reports is an open problem report: it shows the report's kind ("Missing", "Incorrect" or
"Outdated"), the key of what it is about when the answer names one, and its state in the
Reports tab's words ("Open", "Taken", "Needs evidence"), and opens the Review queue's
Reports tab at that report. It shows no word of the report. A row under Drafted answers
is an answer the curator drafted that waits for review: it shows the key the answer
would be written under and "Waiting for review", and opens the Review queue's Learnings
tab at that candidate, where an admin reads and decides it. The tab lists the newest 50
pending learnings, so a draft older than those is not on it until newer ones are decided.
The row shows no word of the draft. A row under
Skill drafts shows the skill's name, its revision and "Waiting for review", and opens the
skill's page on Changes at that revision, where an admin publishes it or sends it back.
A row under Corrections is a correction that stopped or whose change plan waits: it
shows the correction's id, its state in the Corrections tab's words ("Interrupted",
"Awaiting review" or "Partly published"), "N of M plan items applied" for a plan applied
in part, and since when it waits, and opens the correction's record on the Review
queue's Corrections tab. A row under Possibly stale sections is a document section whose
code changed since it was written; it opens the document in the Library with focus on the
section's callout ([living documents](living-documents.md#library)). Where the answer
lists the Corrections kind for the caller, the
card also reads the newest correction and shows one line under the sections, whether or
not anything waits: "Last correction:" with where it stands ("Interrupted", a closed
correction's result followed by its plan's state, or its state), "N of M published" when
a change of its plan is published, its cost when it has one and when it last changed.
The line opens that correction's record. It reads "No correction has run." when there is
none and "Last correction: could not be read." when that read failed, which leaves the
list in place. A caller who is not an admin of the namespace reads their own corrections
only, as "Your last correction:" and "You have opened no correction.". The card keeps
the line with what it read, so a card opened again from History shows it under its date
and reads nothing. Where the kind is not shown to the caller's role, or the server does
not answer it, there is no such line.
A kind the caller's role may not
list is a line with no count that names the kind and the role it needs ("not shown to
your role (needs admin)."), and a kind whose read failed is a line such as "Reviews:
could not be read."; the other kinds are
listed, and with nothing in them the card says "Nothing waits in the kinds you can list."
instead of "Nothing waits for a decision in this namespace.". Where the namespace
recorded no served read in the window the card says so once, above the sections, and its
rows carry no recall count. The card settles nothing: a namespace admin gets **Open in
Review queue**, any other role reads that a namespace admin resolves conflicts and decides
proposals there, and a closing line says that learnings other than drafted answers and
duplicates are decided in the Review queue and are not listed. A token limited to one
user or session is
told that the worklist needs a token for the whole namespace, and nothing is read. In
front of a server that does not serve the operation yet the card says that the worklist is
not available on this deployment, with no **Read again**; a **Read again** that held the
focus when that answer came hands it to the card's heading.

A kind that holds more than the card read shows its first five rows over a line such as
"Showing 5 of 37" with **List all**, which reads that kind again, up to the 100 rows the
operation serves. A kind that holds more than those reads "Showing the first 100 of 240.
Settle these to list the rest." and has no button. When the read fails, the rows on hand
stay over "Showing 10 of 37. The rest could not be read." with **Retry**. An
administrator's row under Draft suite cases is a regression suite whose draft cases
wait: it names the suite, says how many of its draft cases wait and "Waiting for
review", and opens [that suite's page](#regression-suites). For an answer that is
missing a part, the card shows the "Part of this answer is missing:" notice of the
Memories search above its sections, and "Nothing waits in what was read." when such an
answer lists nothing.

**A draft's action is the person's own click**, under their role. A guide or category draft
has a tick box, and **Apply selected** opens a dialog that shows each ticked draft once: its
target, its title, the guide as a diff of its current and proposed text or the category's
name and description, and under it "Undo: available" for a guide draft or "No undo:
corrected by registering it again" for a category. **Apply** sends the ticked drafts in one
`namespace.tune_apply`, by id and never by value, so what is written is what the server
would itself propose now; a call that fails keeps the dialog open with the reason, and
**Apply** again is the same request, which writes nothing twice. Each draft then shows its
outcome in place of its tick box, with the answer's detail: **Applied**, **Already in
place**, **Refused: it changed since the drafts were read**, **No longer proposed**, or
**Failed**, which keeps its tick box so it can be sent again. A refused or no longer
proposed draft offers **Refresh drafts**, which reads the card again and moves the focus to
the card's heading. With nothing ticked, **Apply selected** says that no draft is ticked,
and it takes the focus back when the dialog closes. An applied guide draft
offers **Undo**: after a confirmation it saves the guide's previous text on top of the
revision the draft wrote and keeps the guide's summary; when the guide changed since, it
restores nothing and says to open the guide to merge. A guide draft also opens in the guide
editor on top of the guide read now, on its conflict view when the guide changed since the
draft was read, for a person who wants to change it before saving. A relation verb or
entity type draft has **Accept** and **Reject**, which send its own
`namespace.register_ontology` write, the name as accepted or as tombstoned, and then show
**Accepted** or **Rejected** in their place; both are unavailable, with the reason, to a
role below admin. The card reads without entity type drafts, which take a model call:
**Draft entity types**, a toggle drawn pressed while on, reads the card again with them
(`draft_entity_types`); turning it on is unavailable, with the reason, to a role below
admin, and turning it off is anyone's. **Read again** keeps it on until it is pressed off,
and so does a card restored from History, whose **Read again** then also takes the model
call. **Apply selected** sends the same inputs either way: entity types are only accepted
or rejected. Any other draft is copied, its "How to apply" saying who applies it and
where. The tick boxes and **Apply selected** are unavailable, with the reason, to a role
below writer on the namespace the drafts were read in. A card restored from History shows
"Read <time>", keeps no outcome, and applies nothing until it is read again. The assistant
itself writes nothing.

The Memories page's **Insights** button opens the panel on the starters, with nothing asked
(also where the chat is not set up: the starters read Loom without it): over a finished
conversation it starts a new one; while an answer is coming in it opens on that conversation
and says to choose New chat once it ends. On a phone the button is left out, and the top
bar's Ask AI opens the panel, which shows the starters on an empty conversation (New chat
starts one). An old link to `/memories?section=insights` opens the panel on the audit's
card, nothing asked.

**Each question says which page it is asked from**, and shows it: a chip above the field,
"Includes: Memories", sends one leading line with the question (`Context: Memories page`),
which the transcript shows as the chip, not as text. Its remove button, **Don't include this
page**, sends nothing about the page for that question; the next question, or another page,
carries the chip again. The chip's tooltip says the question names the page and that ×
leaves it out. **Ask about this** adds the item to the chip for one question ("Includes:
Memories · key user/pref/lang"; the line names the memory's key, writer agent and the user
and session it is filed under, the document's source URI and title, or the result's rank,
key and the query its rows came from, each quoted). It is in the memory drawer's footer
after Edit, in the document preview's actions before Download, and on each Recall lab result
row as **Ask**. It closes the drawer or the preview without handing the focus back to what
opened it, opens the panel in the mode the window gives with the focus in its field, keeps
the question being typed and sends nothing. The item leaves with the chip, after the
question is answered (one the route refuses comes back to the field with its chip), and when
the page, the namespace, the org or the signed-in person changes. On a conversation about
another namespace it starts a new one in the header's namespace, the question being typed
and the chip moving to it, and says "New chat in <namespace>; the one about <old> is in
History." While an answer is still coming in there, it starts none: the panel asks how to go
on with that conversation, as after any switch of namespace, and the chip keeps the item.
The button is there for anyone the assistant's route admits on the namespace. It is
unavailable, with the reason, while the assistant cannot answer, on a header namespace that
holds no memories, on a document of a collection linked in the Library (the answer reads
only the header's namespace), in the drawer of a memory read in another namespace than the
header's (a search hit's), whose tags and entities then name that namespace and lead to no
page of the header's, and in the drawer while an edit or a rename is open ("Save or
cancel the edit first."). Where the deployment's chat is not set up it is absent: it only
ever asks a model.

One panel serves every window width:

- **Beside the page** from 1280 px, the page keeping at least 640 px: 360 to 720 px wide
  (420 by default, and narrower before it covers the page), resized by its splitter's drag
  or arrow keys (a wider grab strip under a finger), and not modal, so Tab moves between the
  page and the panel. A navigation leaves it open.
- **Over the page** below 1280 px: full height at the right, the page dimmed and inert, the
  focus kept inside until it closes. A navigation, Back and Forward close it.
- **Full screen** under 640 px, with a history entry of its own: Back closes it.
- **Expanded** from 1024 px: **Expand** makes the open panel a window over the page,
  anchored at the right and full height, leaving a 24 px strip of the dimmed page at the
  left; its content keeps a reading width. The address, the history and the page under it do
  not change. **Collapse**, Esc or a click on the strip returns it to the mode the width
  gives; **Close** closes it, and the next open is docked. A navigation from it (a link in a
  card, Back, Forward) leaves the window first: beside the page the panel stays open, over
  it the panel closes. A window narrower than 1024 px collapses it.

Esc closes it from inside (after any menu or popover open in it), returning the focus to Ask
AI (expanded, Esc collapses the window). A change of width moves the panel to another mode
without losing the focus or the question being typed. It reopens on reload only where it
sits beside the page, never expanded. A bookmarked `/assistant` address lands on the
account's landing page and opens the assistant over it (expanded from 1024 px).

**Chat not set up** means the native assistant is disabled. The panel says
"Chat isn't set up" and links to the
[assistant configuration guide](../operations/assistant.md). Loom's own reads remain
available as starters. Their cards are not saved, and **New chat** empties them. History
can open saved conversations read-only.

An invalid configuration says "Chat configuration needs attention", with **Try again**.
A platform or namespace admin also gets a link to Admin › Health. Other callers are told
that an admin fixes the configuration. Before a question is refused, these states show
starters without a question field. If an invalid provider or budget configuration refuses a question, the panel keeps its
draft editable while **Ask** and **Edit** remain blocked; correcting the
configuration lets the caller continue with that draft.

With auth off, a server that has not read its token revocation list or signing keys from
ClickHouse recently (`revocation_list_unready` or `signing_keyring_unready`) says "Chat
can't answer yet", and the state clears once the server reads them. The panel, the
launcher's tooltip ("token state out of date") and the Assistant row in Health say so in
place of the configuration wording; otherwise the state behaves as an invalid
configuration does.

**Why it cannot answer** is said for the person reading it, with a link only for someone who
can open the page it names: the assistant disabled, unconfigured or failing its configuration
(`/v1/health/ready`'s `assistant` check, read when the panel opens and every 10 s while its
configuration fails or its token state is out of date; a read that takes over 10 s counts as
failed, and the chat route's refusal then decides), and the chat route's refusals by their
`detail.reason`: an org-wide or narrowed token (also read from the token's own claims), a token
that expires before an answer could finish, and model calls switched off for the org (see [the
assistant identity checks](../architecture/assistant.md#each-callers-own-identity)). **Try again**
reads readiness again and asks a refused question again once nothing refuses it, with what
the chip shows then; when the chip's line would make it longer than the route accepts it
sends nothing, leaving the question in the field, which says why, or, with other text there,
saying why in the panel. **Health** shows the same check as its Assistant row, once
readiness can be read: to platform admins always, and to anyone else who opens Health while
the assistant sets up or fails.

**The header search answers a question in place.** Its results end with an **Ask AI about
"<the text>"** option, with a visible **Ask**, under an **Ask AI** label; for text that
reads as a question (three words or more, ending with "?" or opening with a question word
such as what, how or is, or with explain, summarize, show me, tell me, list or compare),
unless it holds a search filter (`tag:`, `namespace:`, `type:`), that option comes first
instead. After keywords it follows the results once the memory search answers, so an Enter
before then asks nothing. No option shows a key, and Tab leaves the field as it does
anywhere. Typing never asks: choosing the option (a click, or Enter while it is highlighted)
asks the question through the assistant as the panel's **Ask** does, in the conversation
shown when it is about the header's namespace and otherwise in a new one, with the page's
line (none once the panel's page chip is removed) but without an item **Ask about this** set
for the panel's field; what is typed in the panel's field stays. A card headed **Ask AI**
then sits on top of the results, which stay listed under it: the answer's first lines as
they stream, each citation in them drawn as its number that, once checked, links to its row
under the card, its working line, and once checked the label and sources the panel shows (on
a phone, 44 px rows with their text centred); its end is said once in the assistant's live
region. Its one action, **Continue in chat**, the first option under it, opens the panel on
that conversation, the question and answer its last turn. A question the card could not ask
(another answer coming in, or another tab holding the conversation) waits in the panel's
empty field. Closing the search while it answers leaves it answering: Ask AI shows the
answer coming in, then ready. Where the chat is not set up, a reason keeps the assistant
from answering (the token's own claims included, and a refusal the route gave earlier; the
setup starting or failing keeps the option, and the card says a refusal it causes), the
header's namespace is not a memory namespace (a code, tracker or collection one), or the
question with its page line is longer than one request carries, the search offers no Ask AI
option. Where it can be offered the empty field reads "Search or ask a question", and while
it is offered, a search that matches nothing says no "No matches" and gives no filter tips.

**Conversations are kept in this browser**, never on the server: 30 days from their last
use, the newest 25 turns of each, up to 256 KB a conversation and 2 MB in all, and listed
under **History** only for the person and token scope that asked them and the namespaces
their token reads. History is the panel's own view: its header reads **History** after a
**Back to the chat** button, the chat shown is marked, and choosing a row opens it. Each
row's menu holds **Delete**; at the end the privacy line and **Delete all chats**, confirmed
inside the panel. With auth off they are kept for the single user, so whoever uses this
browser sees them. With no one to save chats for (a session whose whoami names no subject),
History shows "Chats aren't saved in this session." Signing out, or another person signing
in, deletes them (a sign-in after auth off deletes the single user's); a session that
expired only hides them until the same person signs in again, and no other tab can write a
deleted one back.

One answer runs in a conversation at a time, across the browser's tabs. Ask in a
conversation another tab is answering in sends nothing, says so, and leaves the question in
the field; the other tab's answer appears here once it ends. Where the browser has no Web
Locks (a page served over plain HTTP, not from localhost), each tab answers on its own,
every save keeps the turns another tab finished, and an answer still unfinished an hour
after it started shows as stopped.

### A page's address and its namespace

A page's URL names the namespace it shows, first in its query
(`/memories?namespace=team-notes&memory=api%2Frate-limit`), so a reload or a shared link
shows the same namespace.

- **A link's namespace** opens in that tab when the account can read it: a namespace its
  token claims, or one it holds an active grant on. It is never saved as the picked
  namespace.
- **A namespace the account cannot read**, a pending request included, opens a page that
  says so, with the namespace picker in the header and a way to continue in the default
  namespace. Without the platform admin role, nothing of the link's namespace is read.
- **A platform admin's link** to a namespace no claim or active grant opens, a pending
  request included, first reads `namespace.get` for it. Found live, the namespace opens,
  and its pages, the picker and the header search's Jump to follow its kind. Not found (a
  repository before its first index pass has no namespace row yet), deleted, or refused (a
  restricted namespace other than a repository), the page above opens. Where a request is
  waiting, it says so. Otherwise it says Loom finds no namespace by that name that the role
  reaches, and that such a restricted namespace also needs a grant and a token that names
  it. When `namespace.get` cannot answer, the link opens and the server answers each read.
  A URL without `?namespace=`, or a link that stays denied, reads `namespace.get` the same
  way for a saved pick that no `namespace.list_mine` row names, a claim the list leaves out
  included, and opens it when found live.
- **A link whose `?namespace=` is a collection** opens that collection in the Library
  (`?collection=`), on the default namespace: the header never holds a collection.
- **A URL without `?namespace=`** opens the default namespace: the saved pick while the
  account can still reach it, else a namespace it administers (its personal namespace
  first, then its oldest admin grant), else its first claimed memory namespace; a
  benchmark namespace only when nothing else is reachable, and a collection never. A token that reaches only repositories and tracker
  records opens the first of those on the pages that need no memory namespace; a memory
  page then opens on none and says so. An account that reaches no namespace but reads a
  shared collection (as `collection.list` says, or by a grant of its own when that cannot
  be read) lands on the Library; a person's own collection alone does not count. A claim
  `namespace.list_mine` leaves out (a soft-deleted namespace a sign-in names for its
  take-back, one a revoked grant caps) is neither landed on nor offered in the picker; the
  token's claims stand in for the list only when it could not be read.
- **With no namespace selected**, the memory pages and Skills, Graph, the Review queue,
  Policies, Legal holds and Regression suites, which read only the namespace in use, say so instead of
  reading, and a `?memory=` link opens no memory. The Library opens the person's own files.
  The header's search lists no documents, profile or memories, only the namespaces under
  **Jump to**, and New and an agent's **Forget its memories** are unavailable, with the
  reason. Guardrails, Health, the Audit log, Settings and Usage keep what they show of the
  org and say why their namespace's parts are empty. For an org admin, Health's projection
  failures and Usage's breakdown by namespace then cover the org's namespaces they can
  read, with each row's namespace named, and Retry says it reaches across the org.
- **When the membership read fails**, a link to the saved pick still opens, since the server
  answers its reads, and any other link opens a page that says its access could not be
  checked, with Retry and a way to continue in the default namespace. A URL without
  `?namespace=` then opens the saved pick only when the token claims it, else its first
  claimed namespace.
- **A key that names one namespace's object** leaves the address when the namespace is
  switched: an open memory, document, run or report, the item the Review queue's
  Stewardship tab marks, and the name its Definitions tab is filtered to (`term`). The
  Review queue also drops `term` when another of its tabs opens, and the states its Schema
  checks tab is filtered to (`check_state`) when another tab opens or the namespace is
  switched.
- **Back and Forward** never switch namespace: an entry made in another namespace opens
  nothing it names, and the address names the page's namespace. The one exception is Back
  from a tracker's Patterns board, which returns to the namespace its Open left. A
  conversation opened from a memory read in another namespace (a search hit's source
  conversation) is read there while the page keeps its own: its entry names the
  conversation and its namespace, Back and Forward reopen it there, and closing it makes
  the entry the page's.
- **On the bare root**, a default memory namespace opens on Memories (the landing rules
  above give the rest), and `?view=` names another page by view id or path
  (`/?view=memories`, `/?view=admin/health`) and `?memory=<key>` opens that memory on
  Memories.
- **A single sign-on** started on a page returns to it, within ten minutes.
- **The namespace picker** lists namespaces only, each with its description, and folds
  repositories, tracker records and every three or more memory namespaces whose names
  share a prefix into groups of their own. A uuid in a name counts as one part, so names
  built as `<kind>-<owner uuid>-<id>` fold per owner. A namespace you reach and have
  not taken up is badged **Not in your sessions** until you pick it there
  (`namespace.mark_seen`): picking it takes it up, which is when
  [its guide and pinned memories reach your sessions](namespaces-and-sharing.md#what-a-session-is-given-from-other-namespaces).
  A namespace a client token reads through its creator keeps the badge until the creator
  takes it up.
  A collection is never listed there, nor in header search, Namespaces in your org or
  the copy dialog's targets: it is known by its reserved `col-` name, and the picker's
  footer links to the
  Library, where collections are. **Find public namespaces to join** follows your
  namespaces until you have joined one; afterwards, and while you search, it is in the
  footer. **Invite people to this namespace** in the footer opens the members of the
  namespace in use on the add field; below admin (maintainer on a repository) it is
  unavailable, with the reason. The footer also says in one line what a namespace holds:
  memories, code or tracker data.

### The admin drawer

Admins of the current namespace get a drawer with the Review and Observe groups; org and
platform admins also get Access, and platform admins Deployment. A viewer never sees an
entry that would answer 403.

| Group      | Page                    | URL                  | What it is for                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| ---------- | ----------------------- | -------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Review     | **Guardrails**          | `/admin/guardrails`  | Blacklist patterns: content Loom should never store, each added as text to find or as a regular expression, with a sweep that deletes the stored memories it already matches; for an org admin, the org's and the namespace's extraction rules and the org's model-call switch, and with no namespace selected only the org's rules and the switch.                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| Review     | **Policies**            | `/admin/policies`    | History policy rules, a dry run of a hypothetical call, and the decision ledger.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| Review     | **Legal holds**         | `/admin/legal-holds` | The namespace's [legal holds](memory/retention-and-erasure.md#legal-holds), and for an org admin every namespace's, each with its matter and how many documents it covers; a hold's panel lists its targets and documents, edits its matter, removes a target and releases it, after a preview of what the change lets run. A held document or source shows a namespace admin a **Legal hold** badge that opens its hold, as its row menu's **Open legal hold** does. On a release that places holds, **New legal hold…**, the panel's **Add targets…** and a document's or a source's **Place legal hold…** place one; this release hides them.                                                                                                                                                                           |
| Review     | **Regression suites**   | `/admin/suites`      | On a memory namespace: its [regression suites](regression-suites.md), each with what it covers, its cases by kind and its revision. New suite creates one; a suite's page edits its keys, prefixes, documents and cases and publishes the changes as one revision; Retire leaves a suite covering nothing. See [Regression suites](#regression-suites).                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| Observe    | **Health**              | `/admin/health`      | A platform admin's worker status, with what the retirement of source copies counted in its newest pass and over 28 days; how agents in the namespace spend their calls; the namespace's memory report over 7, 30, 90 or 365 days (it counts memories older than the window that were not recalled in it), search gates and recent extractions; the [user corrections](memory/user-corrections.md#the-weekly-rate) by ISO week and your own, which you dismiss; an admin's repairs (apply expiry, re-embed, remove an extractor's facts, roll back, snapshot and restore); an org admin's projection failures, retried or dismissed.                                                                                                                                                                                        |
| Observe    | **Audit log**           | `/admin/activity`    | The audit feed, one readable line per event; the Erasures tab lists erasures with each one's details and, by role, erases or exports one namespace or one user; the Exposure tab shows which readers read the namespace's memories and one user's owner report.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| Observe    | **Flow**                | `/flow`              | Where memories flow — writes and recalls, cross-namespace reach, producer and consumer agents, memberships. Each memory namespace says whether it is in your sessions, with **Take it up** when it is not, the page's one action, and how many memories it served to agents in seven days, context packs included (**served: not recorded** when that read failed); collections and repositories are listed apart from the namespaces. The Tool activity table's **Pack size** column is the median size, in tokens, of the context packs an agent received in a namespace in seven days, and **Taken up** the largest size of the two pack sections served from taken-up namespaces (`other_namespaces` and `taken_up_memories`); either reads **not recorded** when no pack of that agent and namespace recorded a size. |
| Observe    | **Usage**               | `/admin/usage`       | LLM and embedding cost by day, operation, agent or user, the namespace's daily cap, and on **Coding agents** the coding agents' own model spend.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| Observe    | **Agents**              | `/admin/agents`      | Which clients connected in a window (`agents.connected`); confirms a new MCP connection works. A namespace admin can forget every memory one agent holds there.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| Access     | **Users**               | `/admin/users`       | Org and platform admins only: every subject, their grants (namespaces, collections and repositories) and roles, last activity, and releasing a namespace whose owner lost their password.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| Deployment | **Orgs**                | `/admin/orgs`        | Platform admins on a deployment that requires sign-in: every org, with its state, origin, cell (with a router) and owner claim, filtered by state and origin; create an org, edit its display name, issue a new owner claim (shown once), suspend or reactivate it, and delete a suspended one after typing its name. A Postgres deployment with no router, and a router cell other than the first, have no org directory, and the page says so ([the org directory](../architecture/cells.md#the-org-directory)).                                                                                                                                                                                                                                                                                                         |
| Deployment | **Deployment settings** | `/admin/settings`    | Platform admins only: every setting the deployment runs with, where each value comes from, and the live ones to override or reset, with their history.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| Deployment | **Instance transfers**  | `/admin/transfers`   | Platform admins only: exports of whole orgs, each stored bundle's download, an upload of a bundle exported elsewhere, and its import, planned first and applied as reviewed ([consolidation](../operations/consolidation.md#from-the-dashboard-the-api-or-the-sdk)).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |

Usage warns when the namespace is over its 24-hour cap, Agents counts clients new in the last 24 hours. The header
carries a task bell (the questions for the person across the namespaces they read, and the selected namespace's triage
and blocked-on-person items; [answering on the Tasks page](tasks-and-decisions.md#answering-on-the-tasks-page)) and a
pending-approvals bell (grant requests the person can decide; for an org admin, also those on a namespace with no
admin, marked "no admin", or "no maintainer" on a repository). The phone's More sheet lists the same admin entries
with the same badges; a badge whose read fails is hidden.

On **Health**, each row of the **Workers** tab says what the worker does and its state:
**Healthy**, **Degraded**, a count of consecutive failures, **Stalled — overdue for a
tick**, or **State unknown** from a server that answers none. A last pass that did not
end ok shows its verdict in place of **Healthy** or **Degraded**: **Idle — ran, nothing
to do**, **Partial — a leg failed**, **Timed out at its deadline**, **Last pass failed**
or **Cancelled — process stopped mid-pass**. A worker that is off says
why on its badge, **Not run in this mode** for one the answering process's mode does not
run, and disabled workers are folded behind a button such as **Show 3 disabled
workers**. **Details** opens a row's last pass:
**Items**, **Rows written**, **Model calls**, **Spend** and **Partial failures**
([seeing what the workers did](../reference/workers.md#seeing-what-the-workers-did)).
**Consolidations**, shown once the namespace has a run, lists each run as **Written**,
**Failed** or **Skipped**, with **Details** for why, the memories it merged or did not,
what it wrote and the model. The tab lists the newest 50 runs and says so when it holds
that many. On **Namespace**, each row under **Recent extractions** says its status, and a
failed or pending one that was tried also says the attempt, as in "failed · attempt 2".

**Audit log** sends four filters to the server: the window (7, 30 or 90 days, a group of
buttons named **Time window**),
**Only my actions**, and the two a row's **Details** offer, **Only this actor** and
**Only this event type**, each shown as a chip that removes it. The text field filters
only the events already loaded, as its placeholder says, and the count then reads "3 of
50 loaded events match". The window and the two chips are in the address (`period`,
`actor`, `event`). An org admin, who reads the whole org, sees a **Namespace** column. A
row's details show the request id with **Copy** and, for a row of the picked namespace,
**What this request served**, which opens the request's panel on the Runs page. When the
server reports audit rows it could not write, a notice above the list says "This log may
be incomplete."
([limits and failure modes](observability/audit.md#limits-and-failure-modes)).

### The Review queue

The Review queue's tabs, in tab-bar order:

- **Conflicts**: pairs of memories that disagree, each with a suggested decision on
  request, except a sensitive one.
- **Learnings**: learnings proposed for promotion. The tab shows when the page's check
  finds one waiting for review.
- **Auto-resolved**: memories Loom retired on its own, each with an Undo. The tab shows
  when the page's check finds a retirement from the last 30 days or, with a notice
  saying why, when the caller's role, once the dashboard's read of it has answered or
  failed, is not known to reach viewer.
- **Exceptions**: the pairs of memories, and of definitions, that an admin allowed to
  coexist, each with whether it applies only to the text it was allowed for or to any
  text. The tab shows when the page's check finds an exception.
- **Proposals**: facts on trial, each accepted or rejected.
- **Skills**: for an admin, the skill drafts that wait for review.
- **Document drafts**: for a writer, the agents' document drafts that wait for review,
  each opening its [draft review](#draft-review).
- **Duplicates**: duplicate memories and documents, with the namespace-wide repairs and,
  for one agent, its near-duplicates. **Preview merges** asks the model for the merged
  text of each cluster and writes nothing. **Merge selected** then merges the ticked
  clusters as previewed, with no model call, and a cluster whose memories changed since
  the preview is skipped until it is previewed again. The preview of one agent's
  near-duplicates takes a **User**; left empty, it reads the agent's memories that belong
  to no user.
- **Definitions**: the namespace's definitions. For every role, it lists the names whose
  definitions differ, those that need review before those marked as alternatives or
  allowed. Each name shows its definitions side by side, each with the team, product or
  period it applies to and the reason given, which a writer declares in a dialog, and
  **Scope not valid** on a definition whose stored scope the read does not accept.
  `/admin/review_queue?tab=definitions&term=<name>` filters the names whose definitions
  differ to that name, with **Clear the name filter** above that list. For an admin,
  **Allow both** on a name whose two definitions disagree records with a reason that
  both apply; this holds until either is edited, after which the name reads **Changed
  since it was allowed**. An admin also sees the shared definitions: whether each is
  governed, why a lapsed one lapsed and what brings it back, and the names another
  definition serves.
- **Stewardship**: who answers for each shared memory and document. For every role, it
  shows each item's steward, the state of its review, its last and next review and what
  keeps the steward from acting, with the namespace's counts and filters for the
  caller's own items, for items with a problem and by state.
  `/admin/review_queue?tab=stewardship&target_kind=<memory or document>&target_key=<key>&target_agent=<agent>`
  lists that item first and marks it **Selected**, or says that the item is not under
  stewardship any more. A writer who is signed in as a person records a review from the
  row, in a dialog that shows the whole content and records only the hash of the text
  shown; for a document, the dialog says what the review covers and what the extraction
  did not read, and for a correction request it asks what is wrong and files it as a
  report on the content read before it records the review. An admin names the first
  steward and the review interval from a memory's More menu or a document's row menu in
  the Library, changes or removes a steward and ends stewardship from the row, and names
  the fallback steward. Under the fallback steward, the **Weekly reminder** line shows
  the task inbox the namespace's [weekly
  reminder](../architecture/stewardship.md#reminders) is posted to, and whoever may
  change the namespace's settings picks one of the namespace's inboxes or turns the
  reminder off.
- **Schema checks**: the [schema
  checks](../architecture/schema-checks.md#the-schema-checks-tab) attached in the
  namespace. For every role, it shows each check's item, source, state and newest
  result, with the namespace's count for each state. A state's chip filters the list,
  and `/admin/review_queue?tab=schema_checks&check_state=<states joined by commas>`
  opens it filtered. A row opens its document or its memory with the Schema check
  section open, and an admin detaches a check whose item is gone from its row.
- **Reports**: the problem reports filed about the namespace's knowledge.
- **Curator**: what the namespace needs from a person.
- **Corrections**: the recorded investigations of doubtful shared knowledge.
- **Upstream changes**: the memories that rest on a memory that changed, grouped by
  upstream, with the actions that settle them ([upstream changes](#upstream-changes)).

The Learnings, Auto-resolved and Exceptions checks read only what the caller may read.
A token narrowed to one session, or to its own user without a pin, is refused the
Auto-resolved check, which hides the tab; any other token pinned to one user
(`read_user_id`) sees only that user's retirements among the namespace's 50 newest
retirement records, so an older one leaves the tab hidden. Only the open Review queue
checks for retirements. It reuses an answer under 25 seconds old. An empty conflict
list needs no restatement flags. The queue waits for the first flag read before offering
decisions and keeps the flags while loading another page. The three checks run when
the page loads a namespace. The Exceptions check runs again after an allow decision (**Allow both**, or **Both still
hold** on a restatement); the tabs are not tracked live, so a tab whose last item goes
stays until the next check. The later paragraphs of this section describe the Skills,
Reports, Corrections, Proposals, Learnings and Curator tabs.

The rail lists **Review queue** in Context, after Memories, on a namespace that holds
memories, for every role: a viewer reads conflicts and proposals there, a writer records
stewardship reviews and an admin decides. The phone's More sheet lists it in the same
group. The entry opens `/admin/review_queue` with no tab in the address, and the page
picks the tab as described below. A code or tracker namespace has no entry.

The entry shows a count to a role the dashboard knows on the namespace. It reads open
conflicts and pending proposals in one `conflicts.list` call with `count_only`. One
`namespace.worklist` call with `count_only` reads the totals for the draft kinds the caller
can decide on. A token narrowed to a user or session skips the draft counts. With
namespace-wide access, a viewer counts conflicts and proposals. A writer also counts
document drafts (`document_draft`). An admin counts those and skill drafts (`skill_draft`).
If the memory projection is behind or its authority is unavailable, `skill.list`
supplies the skill draft total for an admin. An unavailable total stays unknown and contributes nothing to the badge. A review that is due on the Stewardship tab is not counted, and
neither is a schema check, whatever its state. On the collapsed rail the count is part of the link's name. While the role is being read the
rail shows no entry. When the role cannot be read, because the membership read failed or
the caller holds no grant on the namespace, the entry is listed with no count and no
count is read. A
decision in the Proposals tab reads the count again at once, counted fresh rather than from a
replica's minute-long cache, which only the replica that took the decision drops. The fresh
count reads with sequential consistency, and a count of the decided namespace read before the
decision that returns after it is not cached. The minute's polls read the cache. Publishing
a skill's draft or sending it back, on the skill's page, reads the draft count again at
once. When the queue's own count finds
proposals waiting and no open conflict, the queue opens on Proposals; when neither waits and
a skill draft does, it opens on Skills. The address carries the
open tab (`?tab=proposals`, `?tab=skills`), so a link, a reload and Back reopen it, and a tab
the address names, or one picked while the count is read, stays over what the count says.

Every client reads the same two counts: `conflicts.list` with `count_only` (`total`, the
open conflicts, and `proposals`, the pending proposals) and `memory.proposals` with
`count_only` (`total`, the pending proposals). Each counts inside the caller's
[read scope](../concepts/identities-and-namespaces.md), so a token limited to one user or
one session counts that user's or session's rows only. A `conflicts.list` count comes from
the answering replica's cache and is at most `LOOM_MEMORY_CONFLICTS_COUNT_TTL_S` old (60
seconds by default) unless the call passes `fresh: true`. HTTP, the SDKs and `loom call`
can pass it; the MCP listing does not offer it, so a count read over MCP can be that old.
`memory.proposals` with `count_only` is not cached.
`tests/integration/test_review_counts_across_clients.py` reads one scope over HTTP, MCP,
the Python SDK and the command line and fails when they differ.

The Skills tab lists the skill drafts that wait in the namespace picked in the header.
It reads pages from `skill.list` with `namespace_scope: "this"`, `state: "all"` and
`open_draft_only`. The badge counts the same drafts through the worklist. Each row
names the skill, says what the draft is (**New skill**, **Update to revision N**, or
**Draft of an archived skill**), who saved it and when; a draft a service account saved says
so, and says **from recorded work** when its save declared the text `derived`. A row opens the
[skill's page](#skills) on **Changes** at that revision, where the draft is published or sent
back: the tab holds no decision of its own. Past one page, **Load more** reads the next and
the count above the rows is the server's. Below `admin` the tab names the role it takes and
reads nothing. On a server that does not serve the skill operations it says skills are not
available there.

The Reports tab lists the [problem reports](knowledge.md#knowledge-reports) filed about
the namespace's memories and documents, the latest change first: every report for an
admin, and for anyone else the reports they filed (under the heading **Reports you
filed** where the dashboard knows the caller is below admin). It opens on the reports that are open, taken or waiting for evidence, and
filters by state and by kind; an admin also filters to the reports assigned to them and,
with **Filed by me**, to the reports they filed.
**By revision** shows, under the same filters, each reported revision with its counts of
reports, reporters and runs and the time of its last report, and a row there opens the
list of that revision's reports. A row of the list opens the report in a dialog: the item
and the revision it is about,
whether that item changed or went away since, the reporter's words, the
[search that found nothing usable](../architecture/knowledge-reports.md#the-search-a-report-names)
as its caller reported it when the report names one, the evidence, the
related reports and what a maintainer decided. `/admin/review_queue?tab=reports&report=<id>`
opens one report, and `/admin/review_queue?tab=reports&key=<target key>`, the key
percent-encoded, lists the reports about one memory or document. A report that does not
exist, or that is not the caller's to read, shows one notice and no dialog.

A person files a report with **Report a problem…**, which sits in a memory's **More**
menu beside **This misled** and **Mark as wrong…**, under a document's preview in the
Library, on each hit of the Library's **Find a
passage**, on each memory and document row of a run's **What this run read**, and on each
definition of a name that differs on the Review queue's Definitions tab. Its
dialog says that it asks the namespace's administrators to correct the item and that
nothing changes now. It takes the kind (**Incorrect** or **Out of date**), what is wrong
and, optionally, what the item should say, and files one report about the revision on
screen in the namespace that holds the item. Opened from a run's read list, it reads the
item first and reports it as it reads now, with the run's id when the run's namespace
holds the item, and for a document says when it changed since the run read it. After
**File report** it says "Problem report filed", or "You already reported this" for a
report in the same words that an administrator took or asked evidence for, each with
**Open the report**, which opens that namespace's Reports tab at the report; a report in
the same words that is closed files nothing and the dialog asks for other words. An item
that changed since it was read files nothing and says so, and a failure keeps what was
typed. The control stays in view for a person who is not a writer of the namespace that
holds the item, unavailable with the role it needs. A **Schema check** section in drift
has **Report this result…**, which opens the same dialog.

A search on the Recall page that abstained or found nothing offers **Report missing
knowledge…** under its result, and an answered search of the Library's **Find a passage**
has it in its status row. Its dialog asks what is missing and, optionally, what it
should say, and files one report with no item in the namespace the search read. The
report names the search by the request id of its response, with the verdict the answer
carried and up to 20 of the memories it served, and holds no word of the query. A search
at another time, a ranked search that failed and an answer with no request id offer none,
and the control is unavailable, with the role it needs, to a person who is not a writer
of the namespace.

A report's dialog on the Reports tab holds the acts the report's state allows. An admin
presses **Take** or **Release**, and gives a reason to **Ask for evidence**, **Dismiss**
or **Reopen**; **Link a related report** takes the other report's id and adds it to the
links the report holds. **Resolve** opens a dialog that closes the report as fixed. For a
report about a memory or a document it reads the item, shows the reported revision beside
the one readers are served now, and records the served one as the revision that corrected
the item, so nobody types a revision; it sends nothing, and says why, for an item that has
not changed since the report or that cannot be read. For a report with no target it asks
what now holds the knowledge: a memory, by its key and its agent (no agent for a fact
shared with every agent), or a document, by its address. It takes a **Note (optional)**,
shown to the reporter with the resolution. A refused resolve is one alert
in that dialog, in words for the rule it broke, and the dialog keeps what was typed.
While a correction the report lists is open, **Resolve** and **Dismiss** each say "A
correction is open on this report." and that the act does not close it.
For a caller below admin the admin's controls stay in view, unavailable, with the
role they need. The person who filed a report presses **Add evidence** while the report
is open, taken or waiting for evidence, and gives a run
id, with or without its `run:` prefix; a filer who may update reports, an admin, chooses
the reference's kind: **Run**, **Knowledge gap** or **Reflection**. After each act the
dialog and the list read again. A report someone else changed
meanwhile is read again and shown, with "This report changed elsewhere. Check it and try
again.", and nothing is written over it. Any other refusal is one alert under the form
that names the act and gives the server's words, and the form keeps what was typed while
the report still offers the act: evidence that was refused reads the report again, so a
report that is no longer open shows as it is. The one refusal that closes the dialog
is a report that is no longer there, which shows the notice above. Each act can also be
done [without the dashboard](../guides/without-the-dashboard.md#work-the-report-queue).

**Add a suite case…** is the last of the admin's controls and is offered in every state.
Its dialog, **Add a suite case**, takes the **Suite**, and **Open suite** opens
[that suite's page](#regression-suites) with a new case that names the report. Nothing
is saved until the suite's changes are published, and nothing is written to the report. A
namespace with no suite says so and links to Regression suites. The report's dialog also
lists the report's corrections under **Corrections**, each a link to the correction on
the Corrections tab, with "Showing the newest 20" and **List all** when the report has
more than those, links the run of its evidence to the Runs page, and holds **Runs of
this revision** ([Served revisions](#served-revisions)).

The Corrections tab lists the namespace's [corrections](../architecture/corrections.md),
each the record of one investigation of doubtful shared knowledge, the latest change
first: every correction for an admin, and for anyone else the corrections they opened.
The server decides which, and the tab names no opener. A row shows the correction's id,
when it last changed, its state (**Open**, **Closed** or **Cancelled**, with
**Interrupted** on an open one that has had no write for longer than its idle limit), its
result, the state of its change plan, who opened it and what it cost in US dollars. A plan
that published changes says how many ("Rejected, 1 of 3 published"). Three presets
narrow the list: **Awaiting review** to the corrections whose plan awaits review or is
published in part, **Interrupted** to the open ones that stopped, and **Closed** to the
ones that are no longer open. The tab reads 50 rows, and
**Load more** reads the next 50; when a later page fails, the rows on hand stay, with the
failure and **Retry** under them. The tab does not poll: it reads when it opens, when the
filter changes, after a cancel and after a decision on a plan. Below `writer` the tab
names the role it takes and reads nothing. The tab reads `knowledge.corrections.list` and,
for an opened correction, `knowledge.corrections.get`; **Cancel correction…** and
**Reject plan…** call `knowledge.corrections.cancel`, and **Accept and publish** calls
`knowledge.corrections.apply`.

A row opens the correction in place of the list, and **Back to corrections** returns to
it. `/admin/review_queue?tab=corrections&correction=<id>` opens one correction, and so does
an address that carries `correction` and no `tab`. `for_report=<report id>` lists the
corrections of one report, under a chip that reads "Report" and the first 12 characters
of the id and removes the filter. The page shows:

- the id, the state, the result, the opener, the attempt, when it was opened and last
  changed, **Reason**, **Cancelled by** and **Run** where the correction has them, and on
  a stopped one "Interrupted: no write for longer than its idle limit" with that limit;
- the inputs, each with the revision read when the correction was opened and **Changed
  since** as under a stage, and the limits it was opened with;
- each stage in the order recorded: its name, outcome and reason, and its cost in US
  dollars with its tokens and model, marked **reported** when the host measured it and
  **metered** when the server did;
- under a stage, the references it inspected, each with its revision, **Changed since**
  when the record was written again and "Changed since: not known" when the server
  cannot tell; a reference the host did not read shows a gap in place of a revision,
  **Not read: no access** or **Not read: missing**;
- under a stage, the sources the host read under its own credentials, each with its
  label, its address as text and its state followed by "not verified", and the references
  the host named as the stage's outputs;
- under the stages, the change plan of a correction that has one, described below.

Everything the server sends is drawn as plain text, with one exception: a reference that
names a run or a report, and the correction's own run, is a link to that run or report
on its page. No reason, label, address, value or passage is drawn as markup, and none of
them is a link. A correction
that does not exist, one that is not the caller's to read and an
address whose `correction` is not a correction's id all read "This correction is not
available: it does not exist, or you cannot read it."

**Cancel correction…** on an open correction asks for a reason of at most 500
characters and ends the correction, for its opener or an admin of the namespace. The
button works only where the server offers the call. On a correction that is already
final it stays in view, unavailable, with "This correction is already final." A closed
correction whose plan awaits review or is published in part shows no such button: there
the same call rejects the plan, which **Reject plan…** does. The dialog reads the
correction again before it sends the cancel, and for one that is no longer open it sends
nothing and closes on the correction as it is. A refused cancel is one alert in the dialog, in the server's words,
and the dialog keeps the reason that was typed. After a cancel the correction and the
list are read again.

A correction with a change plan shows the plan under its stages. Accepting a plan
publishes its text to every reader of the rows it changes, so the page shows what the
accept covers. The plan's head holds its state with how many of its
changes are published, who decided it, on a rejected plan the rejecter's reason, and the
first 12 characters of the plan's hash, which is what an accept approves. Each item
shows, in the plan's order:

- its name, what it does (**Revise**, **Add** or **Revise procedure**) and who reads the
  result: "Everyone who reads this namespace" or "One user";
- the current and the proposed content with the lines that differ marked; a value that is
  not text is printed as indented JSON on both sides. An added memory shows the proposed
  content alone, as **New**, and a row the reader cannot read shows "You cannot read the
  current content." above the proposal;
- **Changed since the plan** on an item this plan has not published, when the memory or
  procedure it changes is not the one the plan was written on, or the key it adds now
  holds a memory;
- each citation with its document's address and revision. A quote that is in the cited
  revision shows the passage around it with the quoted words marked; any other shows why
  in words, such as "the document changed since" or "the quote cuts a word". A citation
  whose document the server does not name to the reader (one the reader cannot read, one
  that is gone, or one the check did not reach) is counted ("1 citation with no document
  shown to you") and nothing of it is shown;
- how many citations read found, not in the cited revision and not checked, with the
  reasons, and "Found means the words are in the cited text, not that they support the
  claim.": the check compares words and does not judge the claim;
- the references the item conflicts with and is supported by, the reports it resolves,
  and the memories, shared definitions and procedures it changes.

The verdicts, the passages and the document names are the ones the server computes for
the reader on each read. The page prints no memory version from a number: a published
row is named by the first 12 characters of its content hash, and a resolved report's line
carries its revision as the server writes it in text.

**Accept and publish** is shown while the plan awaits review or is published in part. It
sends the hash of the plan on the page, so a plan that changed since the page read it is
refused and nothing is published; the page then reads the plan again and says "The plan
changed since you opened it. Read it again before accepting." The server decides who may
accept. Where it does not offer the call the button stays in view, unavailable, with the
reason: sign-in is off on the server, the caller is a service account, is not an admin of
the namespace, prepared the plan, or filed the report the plan rests on. A second press
while an accept runs sends nothing.

A stale plan is one whose target or source moved under it. When the row an unpublished
item changes moved, or a document it cites changed, is gone or is too large to check, a
warning above the button says that accepting marks the plan stale and publishes nothing.
The button still works: the server stores the plan stale, the page reads it again and
shows why for each item, and neither button is offered. The next open of the same inputs
starts a new attempt.

After an accept the page shows one line for each item ("Published and promoted to every
reader" for a definition the shared layer serves, "Published as revision 4, under test"
for a procedure revision that waits for its evaluation, "Published as revision 4" for
one that serves, **Published** with the first 12 characters of the published content
hash for an item that names neither, or **Refused** with the error code of the write)
and one line for each report the plan resolves: resolved on a revision, dismissed, or
still open with the reason. A refused item or an open report leaves the plan open to a
repeat of the accept, which tries them again: the plan reads published in part once an
item is published, and awaiting review while none is. When the reviewer cannot read a
document an item cites, the page names the item and says that an admin who can read the
document must accept; any other refusal is shown in the server's words.

**Reject plan…** is shown to the correction's opener or an admin of the namespace while
the plan awaits review or is published in part. It asks for a reason of at most 500
characters. What the plan published stays, and the plan reads **Rejected** with its
published count and the reason under who decided it.

When an accept or a rejection sent from the page leaves the plan with neither button, the
keyboard focus moves to the **Plan** heading.

A proposal opens from its key in the list, and
`/admin/review_queue?tab=proposals&key=<key>`, the key percent-encoded, opens the pending proposal under that
key. Under a proposal's text the tab shows the [advice](memory/writing.md#proposals) on it,
**Ready to accept** or **Suggest rejecting**, and the reasons for it in the server's words;
the review shows the same as **Advice**, below the graded runs. The advice decides nothing:
both decisions stay in the review. A server that sends no advice shows none. In a
namespace whose curator mode uses a model, an admin also sees the
[model's opinion](memory/writing.md#a-models-opinion-on-a-proposal) on a proposal that
has one: a line **Model opinion** under the advice, apart from it, and the same with its
reason in the review, which says that an opinion is not evidence. A proposal whose
opinion was given on other text, or under an earlier revision of the guide, shows
**Needs a new opinion** with which of the two changed, and no verdict. Below admin the
tab shows no opinion.

A proposal that [cites documents](memory/writing.md#citing-a-document-on-a-proposal)
has a line **Citations** under its advice: how many of its citations the server found in
the cited text for this reader, how many are not in the cited revision and how many it
did not check, each with the reason in words ("2 found, 1 unchecked (the document changed
since)"). A verdict with no citation is left out. Under the counts the tab says that
found means the words are in the cited text, not that they support the claim. One check
covers a page of the list, so a proposal past the citations that check takes reads
**not checked on this page**. The review reads its proposal alone, by its key, and shows
that proposal's own counts as **Citations**, below the advice, with each cited document
the reader can read: its key, its namespace when that is another than the one shown, the
revision cited, how its checked quotes read now and how many of its quotes were not found
when the proposal was written ("found, 1 not in the cited revision"). A document the
reader cannot read is counted and not named, and the review says so. While that read is
out the line says so, and it shows no count when the read fails or when the pending
proposals under its key together hold more citations than one check takes. The counts
change no advice, no order and no
decision: **Accept reviewed fact** and **Reject** stay as they are while the counts are
read and when they cannot be. A proposal that cites nothing has no such line and its
review makes no added read.

After an accept, the confirmation says when the server's check did not find all of the
accepted fact's citations: "Its citation was not found." or "1 of its 3 citations was
not found.". A batch lists the keys of those facts in a list named **Citations not
found**.

The review of a proposal that the run of a
[copy rule](namespaces-and-sharing.md#run-a-rule) wrote has a line **Copied from** under
the key: the namespace the copy came from, the rule and its revision ("field-notes by copy
rule shared, revision 3"). Every other proposal has no such line, and neither has a
proposal rewritten at the key of a run's proposal, whose text is its writer's. The list
row shows none.

The review has a **Source** row after it: where the proposal's writer said the text came
from, in words ("A conversation", "A run", "Two sessions compared", "An imported
document"), with the ids of the source when the reader can read it. A source that no
longer exists and one the reader may not read show the same line, "Cannot be read: it no
longer exists, or you may not read it.", and no id. A kind with nothing to look up reads
"Nothing is kept to read.", and a proposal whose writer named no source reads "Not
recorded. The writer named no source." Under it the row says "As its writer stated it"
with the class the server stamped on the row: Loom does not verify that the text came
from the source. A proposal whose source cannot be read carries the reason **Source
cannot be read** among its chips, in the list and in the review; it changes no advice.

A proposal whose text another key's pending proposal also holds carries the reason **Same
text also proposed** among its chips, in the list and in the review, and its review has a
**Same text** row after the source: "Also proposed under" and up to five of the other
keys, then "and N more" when more keys hold the text. Each key is a link that opens that
proposal's review. The text is the same when the stored hash is: two wordings of one fact
do not name each other. The reason changes no advice, and both proposals can still be
accepted.

When a listed proposal's key is covered by a regression suite, the tab has a **Suite
checks** column beside **Graded runs**: the state of the suite's checks for each proposal's
content, such as **4 of 4 passed**, **1 failed**, **No results yet** or **Results
outdated**, and an empty cell for a key no suite covers. The cell of a suite that
[requires](regression-suites.md#require-passing-results) its checks ends with **·
required**. It says **Checks unavailable** on
every row when the server could not read the checks. See
[The state on each pending proposal](regression-suites.md#the-state-on-each-pending-proposal).

The review of a proposal with checks also holds **Suite checks**, between the text and the
reason field. For an administrator of the namespace it shows how the regression suite that
covers the key went for the text shown: the state, who recorded the results, when, and
the settings they were recorded with (**Model**, **Grader**, **Trials**, **Candidate
read**, and any other under the runner's name for it), and one row a case with its
baseline outcome, its outcome with the proposed
text and the change between the two; a case's id opens its prompt and its expected
behaviour. A role below `admin` reads the state the list shows, with the suite's name and
revision, and no case. For a suite that is not required the panel decides nothing. For a
required suite whose results the review read as not satisfied, **Accept** is unavailable
with the reason **A required suite's checks are not satisfied:** and the panel's own
first line; the comparison and the rejection stay. A failed read of the panel leaves both
decisions as they are, and the server answers an acceptance it refuses with its reason.
See [Suite checks in a proposal's review](regression-suites.md#suite-checks-in-a-proposals-review).

In a namespace that is the reader's own ([own](../architecture/security.md#session-reach)),
whatever the reader's role, and for a writer of any other namespace, the toolbar holds the
switch **Waiting for my review**, on when the tab opens. It lists only the session memories
waiting for the reader's review: every one in the namespace for the single user and for an
administrator of their own namespace, else the ones the reader wrote. Turned off, the tab
lists every proposal. Under it the decisions read **Keep** and **Drop**, the plans **Keep…**
and **Drop…**, and an empty list reads "No memories from your sessions are waiting for
review" under the switch. An administrator of a namespace that is not their own has no
switch. The tab reads whether the namespace is the reader's own once, when it opens, and
counts a failed read as not own. A server a release behind lists every proposal: the switch
goes off and says that it is not available yet.

In a namespace that is their own, a writer keeps and drops the session memories they wrote
([who decides](memory/writing.md#proposals)); any other proposal is left undecided with
"Only its writer decides this here; an administrator decides the rest." When a session
memory of theirs holds the key under another text, the server compares the hash with their
own row, and the answer reads "Changed since you read it. Read it again." A session memory
whose keep replaces memories its writer saved under the same key says so in its row, its
review and the accept plan: `Keeping this replaces: "<text>"` for each, up to five, then
"+N more". A pinned, locked or definition memory is not replaced: it reads
`Keeping this leaves "<text>" beside it, flagged as a conflict: it is pinned, locked or a definition.`
The accept plan marks a proposal that lands in Conflicts by the memories its accept flags,
which leaves out the ones it replaces. A Keep that records the reader as the memory's
reviewer has the tooltip "Keeping it here records you as its reviewer, so views of verified
memories include it. A keep through your coding agent does not.": an administrator's keep
of a session memory another writer captured, as the person who claimed an agent sign-up
keeps the agent's, and any keep with sign-in off.

A proposal nobody decided ([stage and speaker](memory/extraction.md#stage-and-speaker))
carries an **Undecided** badge under its key, with **said=assistant** beside it when the
assistant alone said it, and its review shows the same as **Stage**. One line under the list
says what the labels mean, in the server's words, and joins the parts a page Load more adds.
A server a release behind sends no stage, and the tab shows no label. In a namespace that is
the reader's own, a keep of a session memory that the assistant alone said, or that nobody
decided, records it as the keeper's decision: its review and the accept plan say "Keeping
this records it as your decision."

The Proposals tab's toolbar lists the queue **Newest first** or **Oldest first**, the
proposals that waited longest. It counts the list, and says which end it shows when the list
is cut ("the oldest 100 of 140 proposals"). A server a release behind lists the newest first
only: the toggle goes back to **Newest first** and says the other order is not available.
The list holds the first 100 proposals of that end. While more wait, **Load more** under
the table reads the next 100 and appends them; past the count the first read took, the
toolbar says "the newest 300 proposals, more below". A change of order and a decision read
the first page again. A server a release behind serves the first page only: the tab
appends nothing and says "More proposals wait. This deployment lists only the first page
for now." For an administrator of the namespace, and for a writer in a namespace that is
their own, each row has a checkbox, except a sensitive row, which says why and is decided
from its own review. Each of several pending proposals under one key is decided from its own
row, in its review or in a batch: a review and an acceptance send the hash of the full read,
a batch rejection the hash the list served. While another proposal holds the key, a review
whose hash would name another proposal, or none ([deciding proposals from a
script](memory/writing.md#deciding-proposals-from-a-script)), offers no decision and says
why, and an **Accept…** plan leaves such a text out. A text whose full-read hash is not its
listed one may have changed since the list was read: after a fresh list, if it still
differs, it can be rejected only from its checkbox, or decided once it is the key's only
proposal. The check compares the hashes the list served for the key, also for a writer,
whose decision the server makes among their own session memories alone, and does not see a
proposal whose hash the tab does not hold. A batch holds one row of a key: each row of a key
that several rows with a checkbox hold says so under its key, and while one of them is
selected, the checkboxes of the others are unavailable. The select-all checkbox takes one
row of each key. A link that names a key several pending proposals hold opens none of them
and says how many hold it. While rows are selected the toolbar holds **Reject…** and
**Accept…**, and each opens a plan before anything is sent:

- **Reject…** lists every selected row's key, proposer and preview, takes one optional
  reason kept on each rejected fact, and rejects the rows as listed. Each row shows the hash
  its rejection sends, the one the list served, cut to 12 digits: the whole hash is its
  tooltip on hover and on keyboard focus, and **Copy** beside it copies the whole hash. A
  row the list served no hash for, or whose hash another listed proposal of its key lists,
  shows none and is left out, with the reason. The plan, like the review's reason field,
  says that the tab cannot undo a rejection and that an API call puts a rejected fact back
  in the queue (`memory.proposal_decide` with `decision` `reopen`, see
  [proposals](memory/writing.md#proposals)).
- **Accept…** takes at most 20 rows. Its plan reads each text whole and shows it with format
  and bidirectional control characters drawn as code points (`U+202E`), marks a proposal
  that lands in Conflicts when accepted, and leaves out, by name, a text it could not read
  or whose hash would name another proposal of its key, or none. Each row shows the hash of
  its read, cut and copied the same way, and a row left out shows none. It accepts each text
  under the hash its row shows.

The button of a plan counts the rows it sends, and sends each key with the hash its row
shows. It is unavailable while a text is being read and when every row is left out.

The plan then shows how many proposals were decided ("Rejected 37 of 40") and one line for
each one left pending, with the reason: its text changed, someone decided it first, the
reviewer proposed it, or an earlier deletion refuses its text. Decided rows leave the
selection and the rows left pending stay selected.

Beside them the toolbar holds **Get opinions…**, which asks the deployment's model whether
each selected proposal fits the namespace's guide
([filing a request](../architecture/curator.md#filing-a-request)). It takes at most 20
rows. Its dialog reads the plan first and sends nothing to a model: the proposals that
would be asked about, by key; the rows passed over at no cost, each with why (not pending,
sensitive, filed under a user or a session, holding no text, or already holding an opinion
on this text and guide); the estimated cost, or "unknown" for a model with no listed price; what is sent
(the namespace's guide and each proposal's text, cut to 2,000 characters, to the
deployment's model provider); and that the request starts at the curator's next check,
within 5 minutes, and cannot be withdrawn once sent. **Cancel** holds the focus when the
dialog opens. **Ask the model** files the request for the proposals the plan would ask
about, never for a row it passed over, and closes the dialog; it is unavailable when every
selected row was passed over. A request that files nothing, because no proposal of the
plan is still to be asked about, reads the plan of every selected row again. The cost is
estimated for the guide and the texts as the plan read them: a guide saved before the
curator's check is the one sent. A prerequisite of the curator that is not met is
shown with its title and who can change it, a namespace outside `assist` mode reads that
opinions are asked for in that mode, a request that is already queued or running is said,
and a busy curator offers **Retry**. The rows stay selected when the dialog closes.

A proposal's review offers **Get an opinion** beside its decisions. It opens the same
dialog on that one proposal, over the review, which stays open. It is unavailable, with the
reason, for a role that cannot file a request and for a sensitive proposal, which is not
sent to a model.

Under the toolbar the tab says how the namespace's newest
[request for opinions](memory/writing.md#a-models-opinion-on-a-proposal) stands, whoever
filed it: when it was asked and that the curator starts at its next check, within 5
minutes; how many proposals the model is reading; how many of them got an opinion, with
why when fewer did and, for a request that made model calls, what they cost ("3 of 4
proposals got an opinion, $0.0123 for 4 model calls.", or ", cost unknown"); that the
request was not started within 20 minutes and was dropped,
or stopped before it finished, with what to do; or that the namespace left `assist` mode
before it finished, with the calls the request made and their cost. The line comes with
the tab's read of the opinions on the first 100
rows listed. While the request is queued or running and the page is visible, the tab
makes that one read again every 15 seconds, and once more when a request has been queued
for 20 minutes; it reads no more once the request ended. The opinions appear on the rows
with the read that says the request is done, and on the rows listed after the first 100
with the reads that follow it. A read of the opinions that fails, whichever rows it
named, leaves every row the opinion it showed, and the line says that the opinions could
not be loaded, with the reason, and offers **Retry**. Retry, and the next 15-second read
under a request that is queued or running, read the opinions of every row listed again,
and the failure leaves the line once all of those reads answered and no other read of
the opinions failed meanwhile, the read after **Load more** included. While the list
itself could not be read, the opinions' failure and its **Retry** are left off the line;
the list's own are shown. A request that ended is shown for an hour after it was filed. A
namespace with no request shows no line unless a read failed, and then the line is that
failure and **Retry**; an empty list and a role below admin show none.

The **Learnings** tab (`?tab=learnings`) shows a namespace admin each
[answer the curator drafted](memory/writing.md#a-drafted-answer-to-a-repeated-question)
with the badge **Curator draft** and, under its key, the question it answers. The key
opens the review in the row, and `/admin/review_queue?tab=learnings&candidate=<id>`
opens one draft's review. The review shows the question, the drafted answer, the passage
of the cited document with each quote marked under **Quote found in the document**, and
the document, its revision, who wrote it and when. The writer and the time are shown
only when the check compared the cited revision, not a later one that holds the same
text. All of it is plain text: nothing in a question, an answer or a passage is drawn as
markup or as a link. A question the namespace no longer keeps reads "The question is no
longer kept". A draft that answers a missing-knowledge report reads "Answers a
missing-knowledge report" under its key, and its review shows the report in place of
the question, under **Answers a report**: its text, who filed it, its state and **Open
the report**, which opens it in the **Reports** tab. A report that no longer exists
reads "The report is gone", and one that could not be read says so with **Retry**. The
[evidence is checked](../architecture/curator.md#drafts) when the review is read:

- A quote that is no longer in the cited document, or a document that is gone, reads
  **The evidence is gone** and says to reject the draft.
- A document whose text changed since the draft reads **The document changed since the
  draft**.
- Any other check that could not run reads **The evidence could not be checked**, with
  the server's reason.

**Accept** approves the text shown, by its hash. It is unavailable, with the reason, for
a caller who is not signed in as a person, when the draft changed after its evidence
was read (close the review and open it again), and for a report's draft while the
report's text is not shown. **Reject** needs a reason. A rejection
cannot be undone, which the review says under the reason, and no second dialog asks. The
check compares words; whether they support the answer is the reviewer's call. The same
review can be done
[without the dashboard](../guides/without-the-dashboard.md#what-a-namespace-needs-from-a-person).

**Rewrite** opens the field **Your text**, filled with the drafted answer. **Save
rewrite** stores that text as the reviewer's own fact, citing the draft's document, and
closes the draft, whose wording is not served. It is unavailable, with the reason,
wherever **Accept** is, and while the text is blank, is the draft's own or is longer
than 2,000 characters. A refusal is shown in the server's words and keeps the text. The
filter **Rejected or rewritten** lists a rewritten draft as "Rewritten", with its time
and who decided it, and **Open the fact**; a fact that can no longer be opened reads
"The fact is no longer stored."

While the report a draft answers is open or taken, the review shows the tick **Resolve
the report with this fact**, on at first. With it on, **Accept** or **Save rewrite**
writes the fact and then resolves the report with it, and says "The draft is accepted
and the report is resolved." or "The draft is rewritten and the report is resolved."
When the resolve does not go through, the draft stays accepted or rewritten and a notice
at the top of the tab says why the report is still open, with **Open the report** and
**Try again**, which reads the report again first
([the review in the dashboard](../architecture/curator.md#the-review-in-the-dashboard)).

The **Curator** tab (`?tab=curator`) shows a namespace admin the
[curator's report](../architecture/curator.md#the-dashboard-tab), one card per section:
**Proposals** (how many wait, how long the oldest has waited, how many were filed and
decided in the last 7 days, a line with how many were accepted and rejected in the last
7 and the last 30 days and how many times people decided against the model's opinion,
and a link to the Proposals tab), **Drafted answers** (how
many of the curator's drafts wait for review against the 20 that may, a link for each
that opens its review in the Learnings tab, a line with how many drafts were accepted,
rejected and rewritten in the last 30 days, and, in a namespace with a mirrored document
source, which searches the curator counts there), **Stewardship** (how many
items are in each review state and how many have nobody to act, the inbox of the
[weekly reminder](../architecture/stewardship.md#reminders) or that reminders are off or
not posted, the newest reminder with a link to its task, and a link to the Stewardship
tab), **Needs a second look**
(facts with an open report that they are incorrect or outdated, facts reported harmful,
and facts relied on by runs graded fail; a reported fact's count links to its report in
the Reports tab, or to its reports there when it has several; under a reported fact's
reason one line says where the newest correction on its report stands, such as
"Correction prepared", with **Open the correction**, which opens it in the Corrections
tab, and a fact no shared document covers says to add one and carries no link
([where a correction shows](../architecture/curator.md#where-a-correction-shows)); when
the corrections could not be read the card says so under the list; under the facts, the
reported documents the namespace holds, each opening on the Knowledge page with a link
to its reports, and one line with the open reports of each kind, when the oldest was
filed, a link to the Reports tab and how many reported items are not listed; reports
that could not be read are said so, with no count), **Out of date** (facts whose
linked code or source document changed, and facts whose cited document holds another
title or text or was deleted; under the list the card says what lists such a fact and
that saving the fact's text takes it off, and when those facts could not all be read it
says that they are not shown), **Startup budget** (the guide and the pinned
facts, each as a meter against its budget), **Worth pinning** and **Pins to remove**. A
finding shows why the fact is listed, in the server's words, with the fact's key and the
count behind the reason. A row of **Worth pinning** also says the days of the last 7 the
fact was served on, and the readers and sessions it was served to, as counts: "Served on
5 of 7 days to 4 readers in 9 sessions". It says the days alone for a fact whose readers
were not counted, and when the readers of the namespace could not be counted the card
says above its list that facts read by many readers are not listed. The key opens that fact in the drawer, where it is edited, pinned
or unpinned. The tab changes no memory; a skill draft started from it is saved by the skill
editor. **Start a skill draft** on **Startup budget** starts one from the namespace's pinned
facts, and on **Pins to remove** from the facts that card lists
([start a draft from memories](skills.md#start-a-draft-from-memories)). Where more than one agent, user or session
holds a fact under the key, the drawer opens the one the finding lists. Under each key of
**Needs a second look**, **Served revisions** opens the same fact with its
[Served revisions](#served-revisions) section unfolded. The tab asks for 50 findings a
section, and a card draws the first 10 of a list. The tab reads once each time it
opens. A section the server could not compute says why, and a section with no finding
says **Nothing to do**. Above the cards, **Scheduled pass** says
[whether the curator's scheduled pass runs](../architecture/curator.md#whether-the-pass-runs)
in the namespace: off, not turned on for the deployment, waiting for its first pass,
overdue, failed, or on with the time the next pass is due. Under that it lists
[what the curator still needs](../architecture/curator.md#what-the-curator-needs) in the
namespace, each with what it is needed for (a pass, model opinions or a draftable
question) and who can change it: an operator of the deployment, an org admin or a
namespace admin. It shows when the newest pass ran and how it ended and, for a pass that
asked a model, how that ended, the calls it made, what they cost and what the curator
spent "over the current hour and the 24 before it" against its share of the namespace's
daily cost cap. For a pass that
took up reported facts, a **Corrections:** line counts how each ended, such as "A
correction was prepared (2)". **Pass history**
opens the [Runs page](runs.md#curator-passes) on the curator's passes. Every role sees the tab: below admin it shows when the newest
pass ran and how it ended, and names the role the report needs.
On a deployment whose server does not serve the report, the tab says in one line that the
curator's findings are not available there.

A card whose list holds more than 10 findings has **Show the other N** under them and
says "Showing 10 of 24.", or "Showing 10 of at least 50." when the list is as long as the
tab asked for. A list drawn whole at that length reads "Showing the first 50. Settle
these to list the rest.", and the reported documents say "The first 50 documents are
listed.". The **Proposals** card says "More proposals are pending than the Proposals tab
lists at once." and how many need a new opinion, where the report says so. **Scheduled
pass** says how long the newest pass took, after "Took", and lists under **Questions**
the questions the pass counted, each a line of its title and its count.

### Regression suites

**Regression suites** (`/admin/suites`) lists the
[regression suites](regression-suites.md) of the picked namespace, or of a shared
collection when the address names one, one row a
suite: its name, the memory keys, key prefixes, document addresses and address prefixes
it covers, its cases counted by kind, its revision, and who published that revision and
when. A row names the first three of each selection and counts the rest. A suite that
covers no key and no document is retired and says **Covers nothing**, and a suite that
requires its checks says **Required** beside its name. The drawer lists the page on a memory namespace only.

**Regression suites** in a shared collection's menu in the Library opens the page on
that collection's suites (`/admin/suites?namespace=<namespace>&suites_of=<collection>`,
with `suite` and `revision` as on a namespace), under the line "Regression suites of"
and the collection's name. Below admin of the collection the item is unavailable with
the role it needs, and it needs a namespace picked. An address whose `suites_of` names
no shared collection shows the picked namespace's suites.

**New suite** opens a dialog for the suite's name, which cannot be changed afterwards, at
least one memory key, key prefix, document address or address prefix, and the first
case. A suite of documents only is created with no key. It publishes the suite's first
revision and opens the suite's page. When the namespace already holds a suite of that
name the dialog stays open and says so. When a server a release behind created the suite
and ignored its document lists, the notice says that the suite was created without its
documents, which are added on its page once the server is upgraded.

A row opens the suite's own page. Its address (`?suite=<name>`) reopens the page after a
reload, from a copied link and with Back; a namespace switch returns to the list. The
page shows the suite's current revision: every key, prefix, document address and address
prefix it covers, and a table of its cases with each case's id, its kind as **Expected answer**, **Should decline** or
**Must not state**, and its prompt. A name the namespace holds no suite under shows one
not-found state.

**Revision** picks an earlier revision, from the newest 100 with **Show older** for the
rest, and the address carries it (`?suite=<name>&revision=<n>`). A past revision reads
"Revision 3 of 7. Read-only.", shows what it covered and its cases, each opened in
place, serves no draft and edits nothing. **Back to the current revision** returns. A
number the suite does not hold reads "This suite has no revision 9.".

The suite's page is where the suite is edited. A key or prefix is added in its field and
removed with its own button, and so is a document address or an address prefix, in the
**Documents** and **Document prefixes** fields under the key fields. The page sends
the document lists only when one of them changed, and says after the publish when a
server a release behind did not take them. **Add case** and a case's id open the case form: the id,
the kind, the prompt, the expected behaviour or rubric, and for **Must not state** the
withdrawn statement. A case added in the page also has a group **Came from (optional)**:
up to 8 rows, each a **Run** or a **Report** with its id, the next added with **Add
another**. It is recorded when the case is first published and cannot be added later
([origin runs and reports](regression-suites.md#origin-runs-and-reports)). **Add a suite
case…** on an opened report in the Review queue opens the form with that report as its
first row. The id of a case that a published revision holds is fixed, and the
origin the server served the reader is shown under **Origin runs** and, for a
case written from a problem report the reader can open, **Origin reports**: an origin
run opens the run on the Runs page and an origin report the report on the Review queue's
Reports tab, each with its namespace when that is another than the page's. **Remove** in a case's menu
removes it, and **Restore** puts a published case back before the next publish. Removing
a case that was added or edited in the page asks first, because that text is not
published and **Restore** cannot bring it back. Each edit is an unpublished change,
marked **Added**, **Edited** or **Removed** on its row, and nothing is sent until
**Publish**. **Publish** counts the changes, lists them for confirmation, says that
[results](regression-suites.md#read-the-results-of-a-proposal) recorded for the revision
it replaces stop counting, and sends the whole suite as one revision, made from the
revision the page read. The switch **Require passing results for new text under these
keys and documents** is one of those changes: under it the page says **Every write of
new text under these keys and documents is refused until passing results are recorded
for that text: a direct write, an update, a restore, a copy, an accepted proposal and a
promotion to shared memory, and a document upload, edit, restore, move or sync.**, the
confirmation of a publish of a required suite adds that every write of new text under
these keys and documents is refused until results are recorded for the revision being
published, and after the publish the page says when a server a release
behind did not turn the requirement on, or off. After **Publish**:

- When the suite was published after the page read it, nothing is written. The page reads
  the newer revision, applies the unpublished changes to it, names the cases changed on
  both sides and waits for a second **Publish**. When the suite no longer exists, the
  page says that the changes were not published.
- A refusal shows the server's message, which names the case and the field or the key and
  the other suite, and keeps the changes.
- The page itself refuses, in the field concerned, a malformed or repeated case id, a
  case without the field its kind needs, a prompt or an expected behaviour over 4,000
  characters, a withdrawn statement over 2,000, a memory key over 1,024 and a key prefix
  over 256, and a document address or an address prefix over the same two bounds.
  **Publish** is unavailable, with the reason, for a suite that covers a key or a document
  but holds no case, or that holds more than
  200 memory keys, 50 key prefixes, 200 document addresses, 50 address prefixes or 200
  cases. It is also unavailable for a document change made on a suite that a server a
  release behind served: that server serves no document list, so the page cannot tell
  which addresses the change would replace.

Below the cases, **Draft cases** lists the suite's pending
[drafts](regression-suites.md#file-a-draft-case-from-an-agent), the cases agents filed
for it: each draft's prompt, its kind, who drafted it and when, and the origin runs and
reports the server served the reader. A suite with none says **Agents file cases here for a
maintainer to take.**, and the list of suites counts each suite's drafts under its cases.
**Add to suite** on a draft makes it an unpublished **Added** case under the draft's id,
which is fixed; the case opens in the case form like any other and is sent with
**Publish**. Removing it before the publish returns it to **Draft cases** as it was
drafted. **Dismiss…** in a draft's menu asks first, saying that a dismissed draft cannot
be restored, then dismisses the draft at once: a dismissal is not an unpublished change.
**Details** opens a draft to its whole prompt, its expected behaviour or rubric and, for
**Must not state**, its withdrawn statement.
Ticking drafts offers **Dismiss selected…** for all of them, at most 200, which asks
first ("Dismiss 3 drafts?", "A dismissed draft cannot be brought back.") and then says
how many were dismissed, or how many had already been added or dismissed.

Unpublished changes are kept in the open page only. The page's Back link, a navigation
to another page, the browser's Back and a namespace switch ask before they discard them,
and the browser asks before a reload or a closed tab. Text typed into the case form or
the **New suite** dialog is kept the same way: Escape, a click beside the dialog and its
Close button ask before they drop it, as does leaving the page while the dialog is open.

**Retire…** in a row's menu asks first, then publishes the suite's cases with no key, no
prefix and, for a suite that selects documents, no document address and no address
prefix, on the revision the row showed. The suite then covers nothing, and its cases
stay stored until the namespace is erased. The results recorded for the revision the row
showed stop counting, and the confirmation says so. When the suite was published after
the list was read, nothing is retired: the page says the suite changed and reads the list
again. When a server a release behind took the publish and ignored the empty document
lists, the page says that the suite still covers its documents and is to be retired
again once the server is upgraded. A retired suite covers again once a key, a prefix or
a document address is added on its page and published.

The page needs `admin` on the namespace. Below admin it reads nothing, names the role it
needs and shows no control that sends. A namespace with no suite offers **New suite** and
links to the guide for publishing one
[from a file](regression-suites.md#maintain-a-suite-from-a-file). A server that does not
serve the suite operations, as a replica of the
earlier build during a [rolling upgrade](../architecture/rolling-upgrades.md), shows one
line saying regression suites are not available, with no action.

## Operations the dashboard uses

The dashboard calls public operations (`memory.*`, `conflicts.*`, `task.*`, `namespace.*`, …) with the person's own
role; an integration with the same grants can do everything it does. `ui.vitals`, the caller API (`/v1/me/*`) and the `/v1/admin/*`
routes serve the dashboard; they are not an integration surface.

- `ui.vitals` (hidden from MCP): one row per page view with
  the route, largest contentful paint, long tasks, DOM size, `/v1` call count and build,
  posted when the person leaves the view. The operation ledger row is the record;
  `loom deploy-delta` reads it per route before and after a deploy. The dashboard
  declares session protection on every request, so a browser profile that has shown an
  answer flagged `mirrored: true` posts no row, in any tab and for anyone who signs in,
  until its site data is cleared: on a deployment with mirrored sources the figures come
  only from browsers that never showed such an answer.
- `run.active`: the Runs page's Active tab reads it on open, at each filter change and
  every 15 seconds while the tab is visible, and its **Compare runs of this task** reads
  a task's runs; the sidebar's Runs badge reads the caller's runs that wait on them or
  are stuck after the page paints and every minute while the tab is visible. Each read
  names the namespaces the person reads, and the server leaves out one the caller cannot
  read.
- `run.revision_runs`: the [Served revisions](#served-revisions) section reads it when it
  is opened, with the viewer role on the item's namespace and on each other namespace
  whose runs it names.
- `run.compare_revisions`: the section's **Compare** button reads it, with the same role
  on the same namespaces.
- `insights.sql_access`: the **SQL read access** line of a namespace's settings and of
  its row menu reads it, with the viewer role on the namespace.
- `code.agent_use` (hidden from MCP): a repository's **Agent use** tab reads it when it
  opens and at each filter change or **Refresh**, with the viewer role on each repository
  it reports.
- `code.agent_sessions` (hidden from MCP): the tab's **Sessions** list reads it with the
  tab's filters, at the tab's **Refresh** and at **Load more**, and **Compare with…** on a
  session's timeline reads it for the sessions to pick from; it lists everyone's sessions
  on a repository the caller maintains and the caller's own elsewhere.
- `code.session_timeline` (hidden from MCP): a session's timeline at
  `/repositories?session=<id>` reads it when it opens, at each compare or window change, at
  **Load more**, and at **Retry** or **Try again** after a failed read, with the steps the
  caller may see in every repository it reads, under the same rule as `code.agent_sessions`:
  everyone's steps on a repository the caller maintains, the caller's own elsewhere.
- `code.repo_group.set` and `code.repo_group.delete` (hidden from MCP): the Repositories
  page's **Repository groups** section creates, edits and deletes a group with them, with
  the maintainer role on every member, stored and sent.
- `collection.document_rules_set` (hidden from MCP): a collection's **Document rules…**
  dialog saves with it, and its **Apply to child collections** calls it once per child
  the person administers that lacks a rule ([document rules](#document-rules-and-protection)).
- `knowledge.source.worker_capabilities`: the **What this server supports** panel reads
  it each time it opens, for the person's own worker account, and keeps no answer.
- `knowledge.source.worker_resources`: **Pick from a list**, in the dialogs that take a
  worker source's selection, reads it when it is opened, searched or paged, for the
  person's own worker account, and keeps no answer.
- `question.answer`: the **Answer a question** dialog of a question's panel on the Tasks
  page sends it, with the writer role on the question's namespace.
- `decision.precedents`: a question's panel reads the precedents like it when it opens,
  with the viewer role on the question's namespace and on the asking run's namespace when
  the person reads that one.
- `decision.chain`: an answered question's panel reads the decision its answer recorded,
  one hop upstream, for the answer's own words, its reasoning and who answered, with the
  viewer role on the decision's namespace.
- The caller API's `/v1/me/*` routes (the namespace default, sharing summary, service accounts) and
  `/v1/admin/*` routes (worker status) are HTTP endpoints outside the operation registry.

## Limits

- Dashboard pages answer 503 until `frontend/dist/index.html` exists.
- In auth-off mode the picker lists the namespaces `namespace.list_mine` grants the single
  user: the default's, and each one `namespace.register` or `code.repo_add` made. A
  namespace that holds data but has no registry row (an SDK write to a name never
  registered) is not listed. A pick stays in this browser: a call that names no namespace
  still lands in `LOOM_DEFAULT_NAMESPACE`. The picker offers no joining and no invites, and
  connected accounts need sign-in on.
- With sign-in on, choosing a namespace in the picker also saves it server-side as the person's default,
  so a sign-in and a `*` token that names no namespace before `*` pick up the same
  namespace on their next call; a list token saves where its mint recorded
  ([tokens and grants](../guides/tokens-and-grants.md)). A link's namespace is never
  saved. The saved default steers those calls only where the token's claims and the
  person's grants and shares reach it: a pick whose grant was revoked since is passed
  over, and the call lands where it would with no pick saved. Platform reach decides no
  step of a platform admin's default, in a namespace or a collection: their calls land
  where a claim of the token or a grant or share of theirs lets them write, else where
  one lets them read. On a token with no creator (one an operator mints, say), a `*`
  claim names no namespace, so no grant caps it: its calls may land in a pick whose
  grant was revoked, or where the person holds only a viewer grant, a platform admin's
  as anyone's.
- A platform admin's pick of a namespace no live claim or active grant names is saved in
  this browser only. The server-side default, which steers the person's agent calls that
  name no namespace, keeps the last pick saved there. A fresh `namespace.list_mine`, read
  as the pick is made, decides whether a live claim or active grant names it; a claim whose
  grant went does not count. When that read fails, the pick stays in this browser only.
- Staying on a link's namespace after the question about unsent work puts back the pick
  made before the switch, if any.
- A pick that question or a tracker's Back puts back is saved as any pick is, server-side
  only where the rules above allow. When nothing is saved server-side (no earlier pick, or
  a platform admin's pick no live claim or active grant names), the default stays where
  the switch left it.
- Boot trusts the token's claims, as for every account: a platform admin's link to a
  namespace a claim still names after its grant went opens without `namespace.get`, and
  its pages treat it as a memory namespace.
- A namespace platform reach opened stays in the picker and Jump to, with its kind, until
  a reload or the role goes, even if it is deleted or made restricted meanwhile.
- A token whose namespaces claim is `*` reads namespaces the picker does not list; without
  the platform admin role, a link to one of those opens the page that says the account has
  no access. A platform admin's link reads `namespace.get` first (above).
- The rail's links carry no namespace: one opened in a new tab shows the saved pick.
- Admin badges poll only for a confirmed admin of a memory namespace; a code or tracker
  namespace has no conflicts or budget to count.

## Related

- [Quickstart](../getting-started/quickstart.md) — boot the stack and open the dashboard.
- [Tokens and grants](../guides/tokens-and-grants.md) — minting the token a sign-in uses.
- [Namespaces and sharing](namespaces-and-sharing.md) — roles, joining, the mentor.
- [Security architecture](../architecture/security.md) — identity modes and the proxy
  deployment.
