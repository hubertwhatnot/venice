# Audit Venice Entities in Production Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Add a deterministic production entity audit to the `venice-ops` skill.

**Architecture:** A Python entrypoint runs locally, explicitly targets the data-prod kubectl context, collects store configuration in the client pod, and temporarily compiles a Java thin-client reader for the PushJobDetails system store. Analysis and Markdown rendering are pure Python and fixture-tested.

**Tech Stack:** Python stdlib, Java thin client, Kubernetes, Venice controller and system store.

## Global Constraints

- Read-only until a separate explicit approval.
- Slow means strictly over 10 minutes.
- Under-partitioned means strictly below 10 configured partitions.
- Ineffective compression means enabled compression with strictly below 20% savings.
- Audit latest/current completed push only.

---

### Task 1: Analysis and report

**Files:** `.opencode/skills/venice-ops/scripts/audit-prod.py`, `.opencode/skills/venice-ops/tests/*`

- [x] Write a failing fixture test for thresholds, system-store exclusion, missing counters, strategy mismatch, required tables, suggestions, commands, and approval state.
- [x] Implement pure analysis and Markdown output.
- [x] Run `python3 .opencode/skills/venice-ops/tests/test_audit_prod.py`; expect `OK`.

### Task 2: Live collection

**Files:** `.opencode/skills/venice-ops/scripts/collect-stores.py`, `.opencode/skills/venice-ops/scripts/FetchPushJobDetails.java`

- [x] Collect structured store configuration from data-prod controller APIs.
- [x] Read current-version PushJobDetails using the existing client jar.
- [x] Use a unique temporary directory and remove it after collection.

### Task 3: Skill workflow

**Files:** `.opencode/skills/venice-ops/SKILL.md`

- [x] Document rules, data semantics, report contract, suggestions, and approval gate.
- [x] Run a read-only data-prod smoke audit and inspect the report.
