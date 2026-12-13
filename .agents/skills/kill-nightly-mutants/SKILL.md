---
name: kill-nightly-mutants
description: >-
  Kill every nightly cargo-mutants MISSED line since the last kill, and
  report cursor health before editing. Use when the user says kill nightly
  mutants, kill the overnight misses, kill the latest missed mutants, or
  runs /kill-nightly-mutants.
---

# Kill missed mutants since the last kill

The kill order and the hand-edit proof:
[`TESTING.md`](../../../TESTING.md) (What a mutant kill looks like).
The cargo-mutants row there owns the night schedule, the backlog
reset, and the cursor fields. Red / Green, and cargo log redirect:
[`docs/how-we-plan.md`](../../../docs/how-we-plan.md#agent-contract).
Worktree, push, and poll:
[ship-pr](../ship-pr/SKILL.md).
`rearden-grok[bot]` on the operator VM also follows
`~/.config/rbitcoin-grok/HOST.md` (not in this repo).

One gap. Several pulls from current `origin/master`, until the
invocation budget in [Ship](#ship). Do not stack them. Do not merge
unless asked.

## Which lines

`missed.txt` on `mutants-state` is an append-only log. A block starts
with `# <run_id> <phase> <sha>`. Fetch that branch. Do not check it out
over the session worktree.

```bash
git fetch https://github.com/rbitcoin-org/rbitcoin.git mutants-state
git show FETCH_HEAD:missed.txt
git show FETCH_HEAD:cursor.json
git log -n 14 --format='%H%x09%cI' FETCH_HEAD -- cursor.json
```

```bash
gh pr list --repo rbitcoin-org/rbitcoin --state merged --search 'head:mutants/through-' --limit 1000 \
  --json number,headRefName,mergedAt
gh pr list --repo rbitcoin-org/rbitcoin --state merged --search 'head:mutants/run-' --limit 1000 \
  --json number,headRefName,mergedAt
gh pr list --repo rbitcoin-org/rbitcoin --state merged --search 'head:mutants/overnight-' --limit 1000 \
  --json number,headRefName,mergedAt
```

Those three queries are the floor names only. A merged piece is not in
them, so a page of piece pulls cannot hide a through-pull. `--limit 1000`
pages until that many rows, or until the query is exhausted.

The floor is the greatest Actions run id on a merged head named
`mutants/through-<id>`, plus the historical names `mutants/run-<id>`
and `mutants/overnight-<id>`. Open `mutants/through-<id>` only after
the other pieces for that run have merged. That branch records the run
and does not repeat their diffs. Until it merges, the next kill still
owns the same batch. Do not name a piece `mutants/through-<id>`. The
batch is every `missed.txt` block with a greater run id, both phases
of every such run, plus every still-open line the merged through pull
for that floor lists, rechecked on current master. A still-open line
stays in. A closed line stays out only while that disposition still
holds. A runner shutdown (exit 143) does not publish; do not invent
those lines from a partial job log. `mutants-a` and `mutants-b` share one run id, and `mutants-b`
starts only after `mutants-a` has published. A run is ready when that
workflow run has finished and both jobs succeeded. A successful phase
with no `missed.txt` block recorded no misses, and that satisfies the
phase. Do not take a run that is still in progress. A floor recorded
on phase 1 alone drops phase 2. If `mutants-b` was cancelled or failed,
the run is not ready, whether or not it published a phase-2 block.
Publish runs with `if: always()`, so a partial phase-2 block can land.
Do not let a later through pull move the floor past that run id until
a rerun publishes a finished phase 2 or the user names a floor. Its
phase-1 block stays in the batch. Do not open its through pull on that
partial log. If the user names a floor, use that. If no merged kill
names a run id, stop and say so.

Read the lines against current `origin/master`.

## Cursor health

Print this before editing. Put the same report on the first
neighborhood-test pull of the invocation. When the batch has no
neighborhood-test pull, put the report on the through pull. The
command owns the catch rate, the net, the backlog pace, and the days
left. Field names live in `TESTING.md`.

```bash
git fetch https://github.com/rbitcoin-org/rbitcoin.git mutants-state
git log -n 14 --format='%H%x09%cI' FETCH_HEAD -- cursor.json > /tmp/mutants-cursors.list
: > /tmp/mutants-health.jsonl
while IFS=$'\t' read -r sha at; do
  git show "$sha:cursor.json" | python3 -c 'import json,sys; c=json.load(sys.stdin); print(json.dumps({"date":sys.argv[1][:10],"at":sys.argv[1],"cursor":c}))' "$at"
done < /tmp/mutants-cursors.list >> /tmp/mutants-health.jsonl
python3 scripts/mutants_queue.py health --jsonl /tmp/mutants-health.jsonl
base=$(git show FETCH_HEAD:cursor.json | python3 -c 'import json,sys; print(json.load(sys.stdin).get("new_base",""))')
git fetch https://github.com/rbitcoin-org/rbitcoin.git master
git rev-list --count "${base}..FETCH_HEAD"
```

The `rev-list` count is how many commits `origin/master` is ahead of
`new_base`. Do not check `mutants-state` out over the session worktree.

## Disposition

Walk each `MISSED` line in the batch on the current tree. The kill order and the hand-edit proof are in `TESTING.md`. Two batch rules sit on top of that:

- **Already gone.** The operator text is not in the file. Record it. No edit.
- A compile error is not a kill. Do not add `#[mutants::skip]`. A line the suite cannot tell from the original stays `MISSED`. An operator that stays in place is pinned when the restored tree passes and the hand-edited mutant fails.

Group operators one test kills into one slice. Prove each operator.

## Ship

An invocation keeps opening pulls until it has killed about 60
operators, changed about 600 lines (production and tests together),
or spent about two hours since the cursor report, whichever comes
first. Waiting on a review or a check watch does not count toward
the two hours, and it does not delay the next piece. Finish the piece
already started, then stop. An operator the suite cannot tell from
the original stays open and does not count toward the 60. When no
killable line remains, stop below the budget.

Each piece is its own branch, its own `changelog.d/` fragment, and its
own pull. Base is `master`. Do not edit `CHANGELOG.md`. Do not label
`core-functional`. Commit the piece on its branch. Then start its
review-fix loop in the background and, when the budget is not met,
start the next piece in the session worktree. Do not wait for that
review. Do not wait for checks.

The review-fix loop is Tokens for Friends DeepSeek 4.1 Flash, model
`deepseek-v4.1-flash-1017`. The reviewer is read-only. It reads
`git show <sha>` of the commit, not the session checkout, so the
next piece can change branches underneath it. It names bugs,
suggestions, and nits on the diff against `origin/master`. Fix each
bug. Fix a suggestion or a nit, or reject it in one sentence. Commit
that and start the next review of the new sha in the background,
then go back to the piece you were building. Several reviews run at
once. Do not push a sha while its review is still running, while a
bug on it is open, or while a suggestion or nit is neither fixed nor
rejected. A gateway failure is not a reason to push. Do not post
that review as an approval.

When the loop accepts the sha, push that sha to its branch without
checking it out over the piece in progress, open the pull, and start
its check watch. Keep building the piece already in progress. Several
check watches run at once. The session worktree builds one piece at
a time. Commit it before switching away to apply a review fix, clear
`target/dev/debug/incremental` on that switch, and return to the
piece you left. A later pull that edits a file an open pull already
edits still starts from master; rebase it when the earlier pull
merges.

A piece is one pull of that file. Fill it toward about 20
missed operators. Stop around 200 changed lines, production and tests
together, when that limit comes first. Keep every operator one test
kills in that same pull even past 20, until the line limit. Keep every
operator in a function in that same pull. Take the next functions in
the file until the piece reaches that size. When the file runs out
first, the piece ships at that size. The next piece takes the file
that then has the most lines still open.

1. **Deletions.** Expressions whose removal does not change a session
   result. No new tests. Group functions from the file until the piece
   is full.
2. **Neighborhood tests.** The asserts and units from the kill order.
   Production stays as it is on master. No skip attributes. Operators
   a journey already reaches in one function, or in the helpers that
   function calls, stay together. A piece holds the next such
   functions from the file until it is full. Do not open a pull for a
   single operator while its function still has open lines those tests
   can pin.
3. **One type or shape change** from step 4 of that order, applied at
   every site of that same shape in the file. Those sites count
   toward the 20. A private helper that only moves the same operator
   is not this piece. Do not open those extracts.

Do not mix deletions, new tests, and a type change in one pull.

Do not add `#[mutants::skip]`. A miss that no merged pull has recorded
as deleted, already gone, or pinned stays in the next kill, including
after its run id falls below the floor.
[`TESTING.md`](../../../TESTING.md) (What a mutant kill looks like).

After those pieces have merged, open `mutants/through-<id>` from
current master. It records the run and does not repeat their diffs.
That merge is what advances the floor. A piece that merges under
another name does not. The through pull lists every line of the batch
as already gone, deleted, pinned, or still open. Already gone means
the operator text is not in the file. A test that leaves the text in
place is pinned, by test name, not already gone. A still-open line
names the path, the operator, and the run id, and the next kill
includes it. Until that pull merges, remaining work is any batch
line that is not still closed on current master. A deletion or an
already-gone line stays closed while the operator text stays absent.
A pinned line stays closed while its test is still on master. A revert
that puts the text back, or drops the test, opens the line again. The
next kill rechecks every line that the through pull recorded, not
only its still-open list.

The test pull names the lines it pins. The deletion pull names the
lines it deletes. Each type pull names the operator it makes
unwritable. Each of those pulls also states how many batch lines
remain open. Still-open lines are not a diff. Two pieces that edit
the same test file stay independent; the second merge rebases.

Follow ship-pr for the worktree, the push, and
`./scripts/pr-checks-watch.sh`.
