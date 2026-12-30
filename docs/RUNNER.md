# RUNNER

Work is driven by GitHub Issues across all repos in the `fleetr-project` org whose name starts with `fleetr` (the integration repo `fleetr` and the crate repos `fleetr-raft`, `fleetr-store`, `fleetr-api`, `fleetr-ctrl`, `fleetr-sched`, `fleetr-agent`, `fleetr-runtime`, `fleetr-ctl`, `fleetr-pki`, `fleetr-sim`, `fleetr-schema`, `fleetr-volume`, `fleetr-logs`, `fleetr-migrate`, `fleetr-metrics`). Issues in a crate repo are about that crate; cross-cutting work lives in `fleetr`. **An Issue body is the executable prompt.**

A scheduled Claude Code session (the "runner") starts with no memory, reviews open pull requests, implements one Issue as a new pull request, and stops. Code reaches `main` only through a reviewed pull request. Several runners may run at the same time; the claim rule below keeps them apart. The GitHub Project board is a view only; Issues, pull requests and labels are the source of truth.

## Labels (state machine)
`status:todo` -> `status:in-progress` -> `status:review` (PR open) -> closed (PR merged). Review findings send the Issue back to `status:todo` with its PR still open. Failures go to `status:blocked`.
Other labels: `phase:0`..`phase:3`, `halt` (see Stop switch), `source:review` / `source:planner` (who created the Issue).

## Pull request conventions
- Branch: `runner/<repo>-<n>` for Issue `<repo>#<n>`, in the Issue's own repo. One PR per Issue. If an Issue needs changes in two repos, open one PR in each and link them both ways; merge them together.
- Title: the Issue title. Body: `Closes #<n>`, a summary of the change, the acceptance commands with their results, and any hypothesis left open.
- Commits are authored `Tsuji Riya <github@riya.work>` with no Co-Authored-By or Claude-Session lines. Messages in English. A PR body has no generated-by footer.
- Merge with the REST API using `merge_method=rebase` (keeps the commit author; squash would rewrite it to the GitHub account). Never push to `main` directly, except a trivial fix to a broken `main` (see Sanity stop).

## Priority (used by the implementer)
1. Issues in `status:todo` that already have an open PR (review findings to address): finish started work first.
2. **Critical path**: open Issues reachable through `Depends on` from the open end-to-end Issue of the lowest open phase (for Phase 1: `fleetr-project/fleetr#5`), deepest dependency first.
3. Lower phase first. Within a phase, `source:planner` before `source:review`, then oldest created first.

An Issue is eligible only if every `Depends on` Issue is closed and no other open runner PR or `status:in-progress` Issue exists in the same repo (one change in flight per repo avoids rebase conflicts).

## Stop switch
If any open Issue labeled `halt` exists in any repo above, do nothing except the heartbeat, and report it. A human sets or removes it.

## Run order
Every run does these steps in order and then stops. A run never reviews a PR it opened itself in the same run; that keeps reviewer and implementer contexts separate.
1. Stop switch and circuit breaker (see Heartbeat).
2. **Review**: review every open PR whose Issue is labeled `status:review`, oldest first, at most 2 per run.
3. **Implement**: claim and implement one eligible Issue.
4. **Plan**: only if no Issue is `status:todo`, `status:in-progress` or `status:review`.
5. Heartbeat.

### Modes
The prompt that starts a run may name a mode; without one, a run does every step above.
- `mode=reviewer`: steps 1, 2 and 5 only. Review at most 3 PRs instead of 2. Never implement or plan.
- `mode=implementer`: steps 1, 3, 4 and 5 only. Never review or merge a PR.

Split modes let reviews run on a stronger model than implementation. The heartbeat leaves the skipped fields as `-` and adds `mode=<reviewer|implementer>` after the time.

Scan with `gh api "repos/fleetr-project/<repo>/issues?state=open&labels=<label>"` and `gh api "repos/fleetr-project/<repo>/pulls?state=open"` over every repo above (REST only; GraphQL is blocked). Page with `per_page=100&page=N`.

## Issue format
Every task Issue has these sections (see `.github/ISSUE_TEMPLATE/task.yml`):
- **Goal**: one sentence, the outcome.
- **Prompt**: instructions for the runner, self-contained.
- **Depends on**: Issues that must be closed first, written `fleetr-project/<repo>#<n>` (or `none`).
- **Acceptance criteria**: shell commands whose success proves completion. These are the goal condition; no criteria, no execution.
- **Out of scope**: what not to touch.

## Implementer
1. Read `GOAL.md`, `RULES.md` and the repo's `CLAUDE.md`. Obey them.
2. Pick the first eligible Issue in priority order. **Claim** it: relabel `status:in-progress` and comment `claim <UTC time> <session id>`. Re-read the Issue comments; if an earlier unanswered `claim` comment from another run exists, release yours (relabel back, comment `released`) and pick the next one. An `in-progress` Issue whose last claim is older than 2 hours is abandoned: comment, then claim it.
3. Start from a fresh `origin/main` of the Issue's repo, or from the existing PR branch when addressing review findings (merge `origin/main` into it if it is behind). Execute the **Prompt**; when addressing findings, resolve every point of the latest review and reply to each.
4. Run `scripts/check.sh` and every command under **Acceptance criteria**.
   - All pass: push the branch, open the PR (or update it), comment the PR link and an evidence summary on the Issue, relabel `status:review`.
   - Any fail: retry the fix at most 3 times. Still failing: push nothing broken; relabel `status:blocked`, comment the failing command, its output, and a hypothesis of the cause.
5. One Issue per run.

## Reviewer
Review a PR independently of how it was implemented. GitHub does not let an account approve its own PR, so a review is a `COMMENT` review (`gh api -X POST repos/<owner>/<repo>/pulls/<n>/reviews -f event=COMMENT ...`), with inline comments where useful.
1. Claim the PR: comment `review-claim <UTC time> <session id>` on it, re-read its comments, and skip it if another run posted a `review-claim` less than 1 hour earlier that has no review after it.
2. Read the Issue, the PR description and the full diff. Read the changed code in context, not only the summary.
3. Check out the PR head, merge the current `origin/main` into it locally, and re-run `scripts/check.sh` and the acceptance criteria. Do not trust the implementer's evidence.
4. Check against `RULES.md`: tests for new logic, sans-IO purity, `unsafe` only at the syscall boundary with reasons, English only, no unverified claim stated as fact.
5. Look for what the acceptance criteria miss: edge cases, error handling, a test that cannot fail, scope creep. Where cheap, run an extra probe (a randomized or fault-injection run, a mutant, a new failing test).
6. Verdict:
   - **Merge**: post the review (what was checked, what was run), merge with `gh api -X PUT repos/<owner>/<repo>/pulls/<n>/merge -f merge_method=rebase`, then confirm the Issue closed (close it with a comment if `Closes` did not apply). If the merge is refused because `main` moved and conflicts, treat it as fix needed.
   - **Fix needed** (a problem inside the Issue's scope, including a missing or toothless test): post the review listing each required change, relabel the Issue `status:todo`. The next implementer run fixes it on the same PR. Do not open a new Issue for it.
   - **Follow-up**: a real problem outside the PR's scope gets a new Issue (`status:todo`, `source:review`, full sections, `Depends on: none`), at most 2 per review, and does not block the merge. A nit that does not change behavior or test strength is a review comment only, never an Issue.
   - Trivial fixes (formatting, typos) may be pushed by the reviewer to the PR branch before merging.

## Planner
Runs only when no `todo`, `in-progress` or `review` Issue is open.
1. Read `GOAL.md`, `docs/PLAN.md`, `docs/ROADMAP.md`, closed Issues, and the current repos (`README`, code, tests) to see what exists.
2. Find the next smallest steps toward the Phase 1 acceptance test in `GOAL.md`. Do not start Phase 2 until the Phase 1 end-to-end Issue is closed; then Phase 2 items may be planned, one feature area at a time. Phase 3 items need a `phase:3` approval comment from a human on a tracking Issue.
3. Create at most 5 new Issues, taking items from `docs/ROADMAP.md` whose phase is open, each with all sections, an executable acceptance criterion, `status:todo`, a phase label, and `source:planner`. Prefer Issues that can run in parallel in different repos. Put a hypothesis and how to verify it in the Issue when uncertain.
4. Also create an Issue when a PoC result changes the plan (for example the KCL or runtime decision).
5. If nothing useful remains, comment "queue empty and goal reached or blocked" on the `Runner status` Issue (fleetr-project/fleetr#231) and stop.
6. Do not implement in a planning run. Do not open a PR to record the new Issue numbers in `docs/ROADMAP.md` (owner decision 2026-12-31): docs-only ROADMAP PRs are not processed by the reviewer, so they accumulate and conflict at the same insertion point. The heartbeat comment listing the created Issues is the record.

## Heartbeat and circuit breaker (unattended operation)
A single tracking Issue titled `Runner status` in `fleetr-project/fleetr` (fleetr-project/fleetr#231, label `phase:0`, never closed) is the human's dashboard. It succeeds the previous `Runner status` Issue, which reached GitHub's 2500-comment limit and no longer accepts comments; the previous Issue is kept as the historical dashboard.
- **Heartbeat**: at the end of EVERY run, including runs that stop early, comment one line on it: `<UTC time> | reviewed=<repo#pr:merged|fix|-, ...> | implemented=<repo#n:pr-opened|pr-updated|blocked|-> | planned=<count|-> | result=<progress|blocked|queue-empty|halted|error> | <short note>`. A run that cannot reach GitHub at all cannot comment; that silence is itself the signal.
- **Circuit breaker**: before any work, read the last 3 heartbeats. If all 3 have result `blocked` or `error`, add the `halt` label to the `Runner status` Issue (fleetr-project/fleetr#231), comment why, and stop.
- **Sanity stop**: before touching a repo, run `scripts/check.sh` on its fresh `main` (only the repos this run touches, not all of them). If it fails, do not build on it: fix it directly on `main` if the fix is trivial (formatting, a toolchain lint), otherwise open one `status:todo` Issue "Fix broken main in <repo>" (`phase:0`, `source:review`) unless one exists, and skip that repo for this run.
- **Quality floor for review**: the reviewer asks for changes when new logic has no test that would fail on a wrong implementation, or when acceptance criteria only run the check script for a non-trivial feature.

## Bounds
- Per run: at most 2 reviews (3 in `mode=reviewer`), 1 implementation, and 1 planning batch; the schedule provides the loop.
- Never create more than 5 Issues per run.
- A repo that does not exist yet is created by a human. Do not plan work into it; list the needed repo on the `Runner status` Issue (fleetr-project/fleetr#231). Do not start work that needs a new GitHub repo, secrets, or paid services; mark `status:blocked` and say what the human must do.
- Destructive or outward-facing actions (force-push, deleting repos or branches, publishing releases, changing org or repo settings) are never done by the runner. Merged `runner/*` branches are left for a human to clean up.
- Unverified claims are written as "hypothesis" with a verification method (RULES.md #7).
- If the same Issue is blocked twice, stop retrying it and let the human decide.
