---
name: decision-evidence-check
description: "Check a saved plan file, branch or PR for tests backing each behavior change and for explained decisions. Use when asked, and for behavior changes once on a finished plan and once before opening a PR. Show its report to the developer as is. Not a bug review: not for generic review requests or while implementing."
argument-hint: "[saved plan file, branch or PR]"
context: fork
background: false
---

This check answers two questions about the checked changes:
1. Is every behavior change backed by evidence that it works?
2. Was every non-trivial decision made explicitly and explained well enough?

It is a read-only check, separate from a bug review: don't edit files, don't run tests or the dev env.

The rules that the changes are checked against are in the Testing and Decisions sections of `AGENTS.md`.
This skill only describes how to check against them.

It runs on a saved plan file, a local branch or a PR, which match the stages of work listed in the Decisions section.
For a plan, check the plan instead of code and point at plan sections instead of `file:line`.

## Evidence

Map each behavior change to its evidence, as the Testing section defines it.
Judge tests by reading them: whether they were run and pass is the job of CI and bug-focused reviews.

## Decisions

Find the non-trivial decisions, as defined in the Decisions section, made in the changes, including the ones nobody wrote down.
Leave out what is not a decision by that definition: how the code is structured or named,
and process notes such as backports or follow-ups.
Question a decision when:
- it is not explained anywhere
- you see a reason against it that the explanation doesn't address
- the explanation doesn't match what the code does

A question is minor when its answer could change only docs or comments,
or when you can't name any drawback of made decision.
Don't ask what else could have been tried without proposing alternative better in some aspects.

The required statements are the answers to the "Answer each point" block of `.github/pull_request_template.md`.
For a PR, check that each answer is present in the cover and consistent with the diff.
Without a PR, report the answers that the plan or the diff suggests, as a draft for the cover.
The "Please make sure that" checklist doesn't need answers in the cover.

## Output

Keep it short. Print only the sections below.
Always print the verdict. Skip any other section that is empty.
Within a section, list the most consequential points first.
Report questioned decisions to the developer, don't resolve them yourself.

**Verdict** - one line: no open points, or their number (questioned and not confirmed decisions, and for a PR also required statements).
Minor questions don't count.

**Explained decisions** - per decision: the decision with `file:line`, a one sentence summary of its explanation and where it is stated, for the developer to confirm.
It includes missing tests that are acknowledged and explained.

**Questioned and not confirmed decisions** - one question per questioned decision with `file:line`, minor ones left out.
For a decision marked as not confirmed, its one sentence summary and where it is stated instead of a question.
It includes missing tests that are not acknowledged or not explained well enough, and tests that would not fail without the change.

**Required statements** - for a PR, one line per statement that is missing from the PR cover or inconsistent with the diff, with the answer the diff suggests.
Without a PR, one line per statement with the suggested answer.

**Minor questions** - at most three, one line each with `file:line`.
They don't block and don't need an answer in the PR cover.
