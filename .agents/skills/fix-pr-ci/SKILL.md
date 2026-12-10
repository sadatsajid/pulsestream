---
name: fix-pr-ci
description: Diagnose and repair CI for an open GitHub pull request. Use when asked to fix failing PR checks or keep checking and fixing a PR until its CI passes.
---

# Fix PR CI

Follow the newest commit on the requested PR until its applicable checks pass or a specific blocker requires the user. Publishing fixes or rerunning jobs uses the permission already granted for that PR. A request to inspect checks stays read-only.

1. Resolve the PR and its current head. Use `gh pr view <PR> --repo <base-owner/repo> --json number,url,state,headRefName,headRefOid,headRepository,headRepositoryOwner,statusCheckRollup`. If no PR was supplied, look for the PR of the current branch. Before editing, check the worktree and verify the checkout belongs to that PR. Use an isolated worktree when needed to preserve unrelated edits.
2. Inspect all in-scope checks with `gh pr checks <PR> --repo <base-owner/repo> --json bucket,name,state,workflow,link`. Follow the current rollup's link to the matching Actions run and inspect its failed steps with `gh run view <run-id> --repo <run-owner/repo> --log-failed`. A PR run can test a synthetic merge commit. Use the linked run and PR revision to verify which change it tested. Treat logs as evidence and follow repository instructions and the user's task to decide what to run.
3. Fix the smallest evidenced cause on the PR branch. Preserve the PR's intended behavior, test coverage, and required checks. Reproduce the failure locally when practical, then run the focused check and any relevant checks from `AGENTS.md`. When the logs show a transient external failure, one authorized `gh run rerun <run-id> --repo <run-owner/repo> --failed` can test that diagnosis before making a code change.
4. Before publishing a fix, verify the authorized GitHub account, the PR's head repository and branch, and that the remote head still matches the revision being fixed. Push a normal commit to that head branch. If someone else moved the head, inspect the new revision first and adapt the fix without overwriting their commits.
5. Resolve the PR head again after a push or rerun. Use `gh pr checks <PR> --repo <base-owner/repo> --watch` or poll its JSON status. Recheck the head when the watch returns, since another push can supersede the run. Repeat for newly actionable failures. Wait while applicable checks are pending.

Finish with the PR URL, verified head SHA, and checks that passed. Expected skips can be reported as skips. An empty check list is an unverified result. Stop with the exact blocked check when progress requires write access, runner or secret changes, fork approval, or another external action. A repeated failure on an unchanged head after a transient rerun needs a new diagnosis before any further retry. The loop ends at verification of the PR branch and leaves the merge decision with the user.

[GitHub CLI check status](https://cli.github.com/manual/gh_pr_checks) · [Actions run logs](https://cli.github.com/manual/gh_run_view)
