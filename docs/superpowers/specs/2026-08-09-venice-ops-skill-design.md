# Venice Ops Skill Design

## Goal

Make the Whatnot-specific Venice Kubernetes operations runbook automatically discoverable to agents and operators working in this repository.

## Design

Copy the current canonical runbook from `/Users/sergey.makagonov/obsidian/main/Venice/skills/venice-ops/SKILL.md` to `.opencode/skills/venice-ops/SKILL.md`, then extend the repository copy with tested workflows. The skill stays Whatnot-specific and repo-local; it is not upstream-generic documentation.

Keep the Obsidian copy temporarily. After repo usage is validated, replace it with a pointer to the repository copy rather than maintaining two full copies.

## Verification

- Confirm the repository copy contains the original runbook and valid tested extensions.
- Confirm valid skill frontmatter: `name: venice-ops` and a non-empty `description`.
- Confirm OpenCode's project skill glob finds `.opencode/skills/venice-ops/SKILL.md` after restart.
