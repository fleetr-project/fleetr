# RUNNER

Work is driven by GitHub Issues across all repos in the `fleetr-project` org whose name starts with `fleetr` (the integration repo `fleetr` and the crate repos `fleetr-raft`, `fleetr-store`, `fleetr-api`, `fleetr-ctrl`, `fleetr-sched`, `fleetr-agent`, `fleetr-runtime`, `fleetr-ctl`, `fleetr-pki`, `fleetr-sim`, `fleetr-schema`, `fleetr-volume`, `fleetr-logs`, `fleetr-migrate`, `fleetr-metrics`). Issues in a crate repo are about that crate; cross-cutting work lives in `fleetr`. **An Issue body is the executable prompt.**

A scheduled Claude Code session (the "runner") starts with no memory, picks exactly one role for this run, does it, and stops. Because every run is a fresh session, the reviewer never shares context with the implementer. The GitHub Project board is a view only; Issues and labels are the source of truth.

## Labels (state machine)
`status:todo` -> `status:in-progress` -> `status:review` -> closed (done). Failures go to `status:blocked`.
Other labels: `phase:0`..`phase:3`, `halt` (see Stop switch), `source:review` / `source:planner` (who created the Issue).
Priority: `phase:0` before `phase:1` before later phases; within a phase, oldest created first, `fleetr` before crate repos.

## Stop switch
If any open Issue labeled `halt` exists in any repo above, do nothing and report it. A human sets or removes it.

## Role selection (first match wins)
1. **Reviewer**: any Issue labeled `status:review` exists.
2. **Implementer**: an eligible `status:todo` Issue exists.
3. **Planner**: no `status:todo`, `status:in-progress`, `status:review` Issue exists.
4. Otherwise (an `in-progress` Issue younger than 2 hours): another run is active. Stop.

Scan with `gh api "repos/fleetr-project/<repo>/issues?state=open&labels=<label>"` over every repo above (REST only; GraphQL is blocked).

## Issue format
Every task Issue has these sections (see `.github/ISSUE_TEMPLATE/task.yml`):
- **Goal**: one sentence, the outcome.
- **Prompt**: instructions for the runner, self-contained.
- **Depends on**: Issues that must be closed first, written `fleetr-project/<repo>#<n>` (or `none`).
- **Acceptance criteria**: shell commands whose success proves completion. These are the goal condition; no criteria, no execution.
- **Out of scope**: what not to touch.

## Implementer
1. Read `GOAL.md`, `RULES.md` and the repo's `CLAUDE.md`. Obey them.
2. Pick the first `status:todo` Issue (priority order) whose `Depends on` Issues are all closed. Relabel it `status:in-progress` and comment the start time. An `in-progress` Issue older than 2 hours is abandoned: comment, then take it over.
3. Execute the **Prompt** in the repo the Issue belongs to (attach it with add_repo if needed). Commit as `Tsuji Riya <github@riya.work>` with no Co-Authored-By or Claude-Session lines. Messages in English.
4. Run every command under **Acceptance criteria**.
   - All pass: push to `main`, comment with the commit hash and an evidence summary, relabel `status:review`. Do not close it.
   - Any fail: retry the fix at most 3 times. Still failing: do not push broken work; relabel `status:blocked`, comment the failing command, its output, and a hypothesis of the cause.
5. Stop after one Issue.

## Reviewer
Review an Issue labeled `status:review` (oldest first), independently of how it was implemented.
1. Read the Issue and the commits it references. Read the changed code, not just the summary.
2. Re-run the acceptance criteria and `scripts/check.sh` from a clean checkout of `main`. Do not trust the implementer's evidence.
3. Check against `RULES.md`: tests for new logic, sans-IO purity, `unsafe` only at the syscall boundary with reasons, English only, no unverified claim stated as fact.
4. Look for what the acceptance criteria miss: edge cases, error handling, a test that cannot fail, scope creep. Where cheap, run an extra probe (a randomized or fault-injection run, a new failing test).
5. Verdict:
   - **Pass**: comment a short review (what was checked, what was run), close the Issue.
   - **Fix needed**: do not edit the implementation yourself beyond trivial fixes (formatting, typos). Open one follow-up Issue per problem (`status:todo`, `source:review`, full sections, `Depends on: none`), comment the list on the reviewed Issue, and close it only if the problems are non-blocking; otherwise relabel it `status:todo` with the problems appended to its Prompt.
6. Stop after one Issue.

## Planner
Runs only when no `todo`, `in-progress` or `review` Issue is open.
1. Read `GOAL.md`, `docs/PLAN.md`, `docs/ROADMAP.md`, closed Issues, and the current repos (`README`, code, tests) to see what exists.
2. Find the next smallest steps toward the Phase 1 acceptance test in `GOAL.md`. Do not start Phase 2 until the Phase 1 end-to-end Issue is closed; then Phase 2 items may be planned, one feature area at a time. Phase 3 items need a `phase:3` approval comment from a human on a tracking Issue.
3. Create at most 5 new Issues, taking items from `docs/ROADMAP.md` whose phase is open (update the table in the same commit), each with all sections, an executable acceptance criterion, `status:todo`, a phase label, and `source:planner`. Prefer Issues that can run in parallel in different repos. Put a hypothesis and how to verify it in the Issue when uncertain.
4. Also create an Issue when a PoC result changes the plan (for example the KCL or runtime decision).
5. If nothing useful remains, comment "queue empty and goal reached or blocked" on a tracking Issue titled `Runner status` (create it once) and stop.
6. Stop after planning; do not implement.

## Heartbeat and circuit breaker (unattended operation)
A single tracking Issue titled `Runner status` in `fleetr-project/fleetr` (create it once, label `phase:0`, never close it) is the human's dashboard.
- **Heartbeat**: at the end of EVERY run, including runs that stop early, comment one line on it: `<UTC time> | role=<reviewer|implementer|planner|none> | issue=<repo#n or -> | result=<passed|pushed|blocked|queue-empty|halted|error> | <short note>`. A run that cannot reach GitHub at all cannot comment; that silence is itself the signal.
- **Circuit breaker**: before choosing a role, read the last 3 heartbeats. If all 3 have result `blocked` or `error`, add the `halt` label to the `Runner status` Issue, comment why, and stop. A human removes `halt` after looking.
- **Sanity stop**: if `main` of any repo fails `scripts/check.sh` at the start of your run (someone or something broke it), do not start new work; open one `status:todo` Issue "Fix broken main in <repo>" (`phase:0`, `source:review`) unless one already exists, record `error` in the heartbeat, and stop.
- **Stuck Issue**: an Issue `status:in-progress` for more than 2 hours is abandoned; follow the take-over rule above.
- **Quality floor for review**: the reviewer rejects (opens fix Issues) when new logic has no test that would fail on a wrong implementation, or when acceptance criteria only run the check script for a non-trivial feature; in that case add a sharper criterion in the follow-up Issue.

## Bounds
- One role and one Issue (or one planning batch) per run; the schedule provides the loop.
- Never create more than 5 Issues per run. The planner only runs when the queue is empty, so the queue cannot grow without bound.
- A repo that does not exist yet is created by a human. Do not plan work into it; list the needed repo on the `Runner status` Issue. Do not start work that needs a new GitHub repo, secrets, or paid services; mark `status:blocked` and say what the human must do.
- Destructive or outward-facing actions (force-push, deleting repos or branches, publishing releases, changing org settings) are never done by the runner.
- Unverified claims are written as "hypothesis" with a verification method (RULES.md #7).
- If the same Issue is blocked twice, stop retrying it and let the human decide.
