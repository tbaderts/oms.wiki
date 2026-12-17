# Spec-Driven Development Workflow

Non-trivial changes go through a **spec ticket**. The process is defined in `specs/README.md` and run
by one dependency-free Node script, `specs/tools/spec.mjs`:

```mermaid
flowchart LR
  t["ticket.md goal"] --> p["proposal.md why + ACs"]
  p --"gate + human approval" --> d["design.md how + every policy ruled"]
  d --"gate" --> pl["tasks.md test-first tasks"]
  pl --"gate" --> i["implement tasks ticked, policy check"]
  i --"gate" --> v["verification.md evidence + reviewer"]
  v --"GOAL MET" --> done["done"] --> a["specs/archive/"]
```

Only the proposal needs a person by default; every later gate is checked by the CLI from evidence in
the ticket folder.

Each arrow is a **gate** the CLI checks. By default a human approves only the **proposal**, which is
where *what* gets built is decided. Everything after that is checked by evidence.

## Layout

| Path | Contents |
|---|---|
| `specs/changes/SPEC-NNNN-slug/` | Active tickets: `ticket.md`, `proposal.md`, `design.md`, `tasks.md`, `verification.md`, `evidence/` |
| `specs/archive/` | Finished or withdrawn tickets: the decision record |
| `specs/templates/` | Document templates |
| `specs/policies/architecture-policies.md` | Policies **P-01…P-19** |
| `specs/policies/rules.json` | Machine-checkable rules behind the policies |
| `specs/config.json` | Project name and id prefix, approvals, autopilot limits, git behaviour, per-module verify commands and contract impacts, and the hook deny rules (`hooks.deny`) |
| `specs/project.md` | This repository's guide for the skills and the reviewer: what to read first and OMS-specific rules, kept out of the generic skills (SPEC-0086) |
| `specs/tools/spec.test.mjs` | The CLI's own tests (`node --test`, module `spec-tooling`) |
| `.claude/skills/spec-*/SKILL.md` | The agent's playbook for each stage |
| `.claude/agents/spec-reviewer.md` | Read-only independent reviewer used at verify |

Ticket ids in code comments (`SPEC-0047`, …) refer to these folders. That is how to find out *why*
something is the way it is. Archived tickets are in `specs/archive`, and older active ones remain in
`specs/changes`.

## Gates

| Document | Gate requires |
|---|---|
| `ticket.md` | A stated goal. Frontmatter holds status, modules and approvals. The body ends with an audit log |
| `proposal.md` | All sections filled, at least one `**AC-n**`, no `[open]` questions, modules set |
| `design.md` | Every AC in the Test Strategy. **Every policy ruled** `comply`, `n/a` or `exception` with a justification |
| `tasks.md` | Every task has a `verify:` line. Every AC is covered by a task |
| implementation | All tasks ticked. The policy check on the diff passes |
| `verification.md` | Every AC PASS with evidence, every policy reviewed, a fresh passing `evidence/last-run.json`, and `Verdict: GOAL MET` |

Any remaining `<!-- FILL … -->` marker fails every gate. A design that declares a policy
`exception` **always** needs human approval.

### What "done" means

Four independent pieces of evidence are required:

1. **Machine evidence.** `spec verify` runs the policy rules plus the build and tests of every
   affected module. That includes consumers of a changed contract, from `impacts` in `config.json`;
   see [Testing Strategy](https://github.com/tbaderts/oms/wiki/testing-testing-strategy). The result is stored with a **content
   fingerprint** of those modules, and any later change makes it stale.
2. **Traceability.** Each AC is traced from proposal, to design test strategy, to task, to a cited
   passing test.
3. **Independent review** by the `spec-reviewer` agent, which has fresh context, read-only tools, and
   a brief to find reasons the ticket is *not* done.
4. **Goal assessment** against the requester's original words in `ticket.md`.

## CLI

```bash
node specs/tools/spec.mjs help
node specs/tools/spec.mjs list [--all] [--json]
node specs/tools/spec.mjs status SPEC-0080 [--json]
node specs/tools/spec.mjs gate SPEC-0080 [stage] [--json] [--draft <file> < text]
node specs/tools/spec.mjs check [--all]          # policy rules on the change (or whole repo)
node specs/tools/spec.mjs verify SPEC-0080       # machine evidence
node specs/tools/spec.mjs ci --base origin/main  # what CI runs
```

Other commands are `new`, `advance`, `reopen`, `block`/`unblock`, `wait`, `autopilot`, `set`,
`note`, `archive`, and the human-only `approve` and `withdraw`. **Agents never run `approve` or
`withdraw`.** A withdrawn ticket keeps its stage and reason and moves to the archive at once.

## Policies

`architecture-policies.md` groups the rules:

| Group | Policies |
|---|---|
| Contracts | P-01 contracts only in oms-contracts, P-02 spec before code with generated models, P-03 never edit generated code, P-04 compatible evolution |
| Event sourcing and data | P-05 every change in the event log, P-06 Kafka only through the outbox, P-07 schema changes as new Liquibase changesets, P-08 explicit concurrency and idempotency |
| Structure | P-09 commands and queries separate, P-10 transitions through state machine and task pipeline, P-11 layering and conventions, P-12 Jackson 3 only, P-13 errors and validation per the framework |
| Quality | P-14 test first with every AC proven, P-15 observability, P-16 security, P-17 simplicity and dependencies, P-18 modules build standalone, P-19 documentation follows behaviour |

`rules.json` automates some of them with rule types `forbid-path`, `forbid-pattern` (added lines
only), `immutable` (for example, applied changelogs), `warn-on-change` and `require-change`. For
example, R01 forbids `*/src/main/{openapi,avro}` outside oms-contracts, and R02 forbids hand-written
classes in the generated model packages.

`spec check` only examines the diff from the base branch, so existing debt does not block a ticket.
`spec check --all` audits everything. It reports the Jackson 2 `ObjectMapper` in `JsonHelper` and
`ddl-auto: create-drop` in `application-dev.yml`.

The wiki pages for each subsystem describe how these policies show up in code. Examples are the
outbox for P-06, the event log for P-05 and P-08, and the pipelines for P-10.

## Claude Code integration

- **Skills:** `/spec-new`, `/spec-propose`, `/spec-design`, `/spec-plan`, `/spec-implement`,
  `/spec-verify`, `/spec-archive`, and `/spec-run` for autopilot to done, stopping at approval gates.
- **Hooks.** Two hooks run `node specs/tools/spec.mjs hook pre-tool|stop`:
  - The PreToolUse hook always blocks the paths in `config.json` → `hooks.deny` (in oms: anything
    under `build/generated*`, P-03, and `src/main/{openapi,avro}` outside oms-contracts, P-01), edits
    to `ticket.md` and `evidence/`, and agent `approve` and `withdraw`. On autopilot it also blocks the
    rules marked `early` (code in `oms-*` modules) until the plan gate passes, and edits to policies,
    templates, tools and config.
  - The Stop hook keeps an autopilot agent working until the ticket is done, awaiting approval or
    blocked.

  They are registered in the committed **`.claude/settings.json`** (SPEC-0081), so every clone and
  session gets them. `specs/tools/settings-hooks.json` is the reference copy, and
  `tools/spec-hooks/check-hooks.test.mjs` fails if the two differ. The hooks are guardrails against
  drift, not a security boundary.
- `config.json` sets `git.branchPerTicket: false` and `git.commitPerTask: false`. Work happens on
  `main`, and commits happen only after the maintainer reviews the diff.

## Tickets in several repositories (SPEC-0086)

Each repository owns its tickets: `SPEC-nnnn` here (the oms modules and the spec tooling),
`DC-nnnn` in developer-cockpit and `KS-nnnn` in knowledge-server. The engine (`spec.mjs`, templates,
skills, reviewer agent and hook block) is developed here and installed into sibling checkouts:

```bash
node specs/tools/spec.mjs install ../developer-cockpit --prefix DC --project "Developer Cockpit"
node specs/tools/spec.mjs install ../developer-cockpit --check   # exit 1 lists drifted files
```

`install` overwrites the engine files and writes a repository's `config.json`, policies,
`project.md` and README only when missing. Gates, `spec check` and the evidence fingerprint all use
the git diff of the repository the ticket lives in. Older cockpit tickets (SPEC-0002 … SPEC-0085)
stay in this archive as history.

## CI

`.github/workflows/spec-gates.yml` runs `node specs/tools/spec.mjs ci --base origin/<base>`, which
applies the policy rules to the diff and re-checks the gates active tickets have passed. It triggers
**on pull requests only**. The repository currently works directly on `main` without PRs, so this
job does not run on normal pushes.

`.github/workflows/openwiki-update.yml` is a separate scheduled job that refreshes this wiki. It is
not part of the spec workflow.

## The knowledge base

`oms-knowledge-base/` is the project's long-lived documentation. It is an **Open Knowledge Format
v0.2** bundle; start at `oms-knowledge-base/index.md`. Its sections are:

- capabilities and requirements;
- domain model and concepts;
- core framework;
- architecture: context, concepts, ADRs, patterns, technical debt;
- infrastructure, UI, tools, and delivery (including the team manifesto).

Policy P-19 and the `/spec-archive` skill require the knowledge base to be updated when behaviour
changes. Conformance is checked with:

```bash
node tools/okf-check/okf-check.mjs oms-knowledge-base
```

A moved document keeps its old path in `aliases`. Superseded documents live in `archive/`.

AI assistants read the knowledge base through the **knowledge server** (`kb-server`, MCP
`http://localhost:8091/mcp`, registered as `knowledge` in `.mcp.json`), which lives in its own
repository, `knowledge-server`. Its retrieval quality for this knowledge base is measured with
`tools/retrieval-evals/oms-golden-queries.yaml`. See
[Mission Control and Developer Tools](https://github.com/tbaderts/oms/wiki/tools-mission-control-and-dev-tools).

This OpenWiki is generated from source and complements the knowledge base. The knowledge base holds
intent, requirements and decisions. The wiki describes how the code currently behaves.
