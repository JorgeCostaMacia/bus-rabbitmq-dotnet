---
name: "<!-- change-id -->"
description: "<!-- one sentence -->"
created_at: "<!-- YYYY-MM-DDTHH:MM:SSZ -->"
story: "<!-- link to the issue or backlog story, or none -->"

created_by:
  tool: "<!-- e.g. Claude Code -->"
  model:
    name: "<!-- e.g. Claude Opus -->"
    version: "<!-- e.g. 5.5 -->"
    reasoning_effort: "<!-- low | medium | high -->"
---

# <!-- Plan title -->

## Goal

<!-- One to three sentences: why the change is necessary, and what it changes for the people or systems that use the repository. -->

## Decisions

- <!-- a choice or an assumption, with the discarded alternative when it is not obvious -->
- Out of scope: <!-- what this change does not do -->

## Phases

### Phase 1: <!-- vertical slice -->

<!-- What this phase delivers. -->

**Contracts**

```text
<!-- type of contract, as a comment -->
<!-- public signature -->
```

**Tests**

- `<!-- test suite -->`: <!-- behaviors it covers -->

- [ ] <!-- task -->
- [ ] Run the build, the format check and the tests, and fix what fails.

## Next step

Run `/implement-plan-phase` to implement phase 1.
