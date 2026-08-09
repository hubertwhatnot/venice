# Venice Ops Skill Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Add the Whatnot Venice operations runbook as a repo-local OpenCode skill.

**Architecture:** Seed OpenCode's project skill discovery path from the existing, validated Obsidian skill, then maintain tested repository-local extensions there. Keep Obsidian intact until repository usage is validated.

**Tech Stack:** Markdown, OpenCode project skills.

## Global Constraints

- Canonical repository path: `.opencode/skills/venice-ops/SKILL.md`.
- Do not add an OpenCode config file; project skills are auto-discovered.
- Do not add a second Claude-specific copy or symlink yet.
- Preserve the source runbook's operational content while allowing tested repository-local extensions.

---

### Task 1: Add the repo-local skill

**Files:**
- Create: `.opencode/skills/venice-ops/SKILL.md`

**Interfaces:**
- Consumes: `/Users/sergey.makagonov/obsidian/main/Venice/skills/venice-ops/SKILL.md`
- Produces: OpenCode-discoverable project skill `venice-ops`.

- [ ] **Step 1: Verify the destination does not already exist**

Run: `test ! -e .opencode/skills/venice-ops/SKILL.md`
Expected: exit 0.

- [ ] **Step 2: Copy the validated skill into the project skill path**

Create `.opencode/skills/venice-ops/SKILL.md` from the source file, preserving its runbook content and adding tested repository-local workflows.

- [ ] **Step 3: Verify frontmatter and repository extensions**

Run: `grep -q '^name: venice-ops$' .opencode/skills/venice-ops/SKILL.md && grep -q '^description: Use when' .opencode/skills/venice-ops/SKILL.md`
Expected: exit 0.

- [ ] **Step 4: Commit**

```bash
git add .opencode/skills/venice-ops/SKILL.md docs/superpowers/specs/2026-08-09-venice-ops-skill-design.md docs/superpowers/plans/2026-08-09-venice-ops-skill.md
git commit -m "[ops] Add repo-local Venice operations skill"
```
