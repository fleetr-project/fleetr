# RUNNER

Work is driven by GitHub Issues across all repos in the `fleetr-project` org whose name starts with `fleetr` (the integration repo `fleetr` and the crate repos `fleetr-raft`, `fleetr-store`, `fleetr-api`, `fleetr-ctrl`, `fleetr-sched`, `fleetr-agent`, `fleetr-runtime`, `fleetr-ctl`). Issues in a crate repo are about that crate; cross-cutting work lives in `fleetr`. **An Issue body is the executable prompt.** A scheduled Claude Code session (the "runner") picks one Issue per run, executes it, and records the result. The GitHub Project board is a view only; Issues and labels are the source of truth.

## Labels (state machine)
`status:todo` -> `status:in-progress` -> closed (done) or `status:blocked`.
Priority: `phase:0` before `phase:1` before later phases; within a phase, oldest created first, `fleetr` before crate repos. Phase labels: `phase:0`, `phase:1`, `phase:2`, `phase:3`.

## Issue format
Every task Issue has these sections (see `.github/ISSUE_TEMPLATE/task.yml`):
- **Goal**: one sentence, the outcome.
- **Prompt**: instructions for the runner, self-contained.
- **Depends on**: Issues that must be closed first, written `fleetr-project/<repo>#<n>` (or `none`).
- **Acceptance criteria**: shell commands whose success proves completion. These are the goal condition; no criteria, no execution.
- **Out of scope**: what not to touch.

## Runner procedure (one Issue per run)
1. Read `GOAL.md` and `RULES.md`. Obey `RULES.md`.
2. List open Issues labeled `status:todo` in every repo above (REST: `gh api repos/fleetr-project/<repo>/issues?state=open&labels=status:todo`), ordered by the priority rule. Pick the first whose `Depends on` Issues are all closed. If none, stop and report "queue empty".
3. If any Issue is already `status:in-progress` and was updated less than 2 hours ago, stop (another run is active). If older, treat it as abandoned: comment, then take it over.
4. Relabel the chosen Issue `status:in-progress` and comment the start time.
5. Execute the **Prompt**. Work in the repo the Issue belongs to (attach it with add_repo if needed). Commit as `Tsuji Riya <github@riya.work>` with no Co-Authored-By or Claude-Session lines. Messages in English.
6. Run every command under **Acceptance criteria**. 
   - All pass: push to `main`, comment with the commit hash and evidence (command output summary), close the Issue.
   - Any fail: retry the fix at most 3 times. Still failing: do not push broken work; relabel `status:blocked`, comment the failing command, its output, and a hypothesis of the cause.
7. If the task reveals required follow-up work, open new Issues (`status:todo`, with all sections) instead of expanding scope.
8. Stop after one Issue. Never loop inside a run.

## Loop bounds
- One Issue per run; the schedule provides the loop.
- Do not start a run that needs a new GitHub repo, secrets, or paid services; mark `status:blocked` and say what the human must do.
- Destructive or outward-facing actions (force-push, deleting repos or branches, publishing) are never done by the runner.
- Unverified claims are written as "hypothesis" with a verification method (RULES.md #7).
