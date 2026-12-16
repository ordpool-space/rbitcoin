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

One invocation. Classify the batch, then open every killable piece
from current `origin/master`. Do not stack them. Do not merge unless
asked.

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

## Classify

Do this before any edit. Print the counts by class and by file. Ship
from that list. The kill order and the hand-edit proof are in
`TESTING.md`.

A line the merged through pull already closed stays in that class
while its disposition still holds. Operator text still absent, or the
named test still on master and the operator text unchanged. Do not
hand-edit those again.

Every other line is one class:

- **Already gone.** The operator text is not in the file. No edit.
- **Delete.** Removing the expression changes no session result.
- **Pin.** A catalog journey, or a neighborhood unit of a function
  that journey already enters, fails while the operator is hand-edited
  and passes once it is restored. When that test is already on master,
  record its name and do not add another.
- **Shape.** Step 4 of the kill order. The missed operator is still
  the same word.
- **Still open.** The suite cannot tell the mutant from the original.
  A counter, a log sentence, a private field, or a compile error is
  this class.

Group operators one test kills into the same class. Prove a new pin
or a shape with the hand-edit before it is recorded.

## Ship

The invocation opens pulls until every delete, new pin, and shape in
that classification is on a pull. Already gone and still open are
recorded on the through pull. They are not a reason to stop early, and
they are not a diff. Do not stop at an operator count or a clock.

Each piece is its own branch, its own `changelog.d/` fragment, and its
own pull. Base is `master`. Do not edit `CHANGELOG.md`. Do not label
`core-functional`. Commit the piece on its branch. Start its review,
then start the next piece in the session worktree. Do not wait for
that review. Do not wait for checks.

Ship deletions, then pins, then shapes. Within a class, the next piece
is the file with the most lines of that class not yet on a pull. A
later pull that edits a file an open pull already edits still starts
from master. Rebase it when the earlier pull merges.

A piece is one class and one file. Net added lines are insertions
minus deletions in `git diff --numstat origin/master...HEAD`, excluding
`changelog.d/`. The piece stays at or under 500. Keep every operator
one test kills in that pull. Keep a function in that pull until the
next function would pass 500. A function that alone would pass 500
splits at the next neighborhood, and both pulls name the function.
When the file runs out first, the piece ships at that size.

1. **Deletions.** No new tests. One file.
2. **Neighborhood tests.** Production stays as it is on master. No
   skip attributes. Operators a journey already reaches in one
   function, or in the helpers that function calls, stay together. Do
   not open a pull for a single operator while that function still has
   lines this piece can hold under 500.
3. **One type or shape change** from step 4 of the kill order, applied
   at every site of that same shape in the file. A private helper that
   only moves the same operator is not this piece. Do not open those
   extracts.

Do not mix deletions, new tests, and a type change in one pull.

## Review

The reviewer is OpenCode Go DeepSeek Flash, read-only. List models
and take the `opencode-go/` row whose name contains `deepseek` and
`flash` and does not contain `-fast`. A higher `deepseek-v4` flash id
without `-fast` replaces `opencode-go/deepseek-v4.1-flash`. Do not use
an `opencode/` row or a `tff/` row. Do not append a variant suffix.

```bash
~/.opencode/bin/opencode models
```

It reads `git show <sha>` of the commit, not the session checkout, so
the next piece can change branches underneath it. Write the prompt to
a file and include this contract, the piece class, and each operator
the commit claims to close, with its test name when it has one:

```text
Do not edit files. Do not post. Do not compile.
Read `git show <sha>` only.
Judge the kill contract. Report a bug, or report no bugs.
One bug is `file:line`, the contract item, the wrong result, and the input.
No style, naming, formatting, or changelog notes.

1. Pin. The named test fails while this operator is applied and passes
   once it is restored. A counter, a log sentence, or a private field
   is not a pin.
2. Delete. Removing the expression changes no session result. Name the
   caller-visible result when it does.
3. Shape. The missed operator is no longer the same word. `|` and `^`
   on bits that do not overlap, adding or subtracting the top bit, and
   `&&` and `||` that agree on every reachable outcome are still the
   same word.
4. The claimed proof does not build, or it does not fail on the mutant
   and pass on the restored tree.
```

```bash
log=$(mktemp /tmp/rbtc-opencode-XXXXXX.log)
~/.opencode/bin/opencode run \
  --standalone \
  --auto \
  --model "$model" \
  --title "mutant kill <sha>" \
  --format default \
  --file /tmp/opencode-mutant-review.md \
  "Review commit <sha> using /tmp/opencode-mutant-review.md. Read git show <sha>. Do not edit files." \
  >"$log" 2>&1
```

Strip ANSI and read the last plain paragraph. Do not read the whole
log. `No findings.` accepts the sha. Fix each bug, commit, and start
the next review of the new sha in the background, then return to the
piece you were building. A note outside the contract does not block.
Several reviews run at once. Check `git status` after it returns.
`--auto` can write. Discard those writes. Do not push a sha while its
review is still running or while a bug on it is open. A gateway
failure is not a reason to push. Do not post that review as an
approval.

When the loop accepts the sha, push that sha to its branch without
checking it out over the piece in progress, open the pull, and start
its check watch. Keep building the piece already in progress. Several
check watches run at once. The session worktree builds one piece at
a time. Commit it before switching away to apply a review fix, clear
`target/dev/debug/incremental` on that switch, and return to the
piece you left.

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
remain open. Still-open lines are not a diff.

Follow ship-pr for the worktree, the push, and
`./scripts/pr-checks-watch.sh`.
