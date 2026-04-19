# kogito-nodejs-bridge

> A Claude skill for integrating Apache Kogito (Quarkus BPMN/DMN) with Node.js / TypeScript backends — covering setup, debugging, and every silent failure mode in the stack.

[![Claude Skill](https://img.shields.io/badge/Claude-Skill-blueviolet?logo=anthropic&logoColor=white)](https://claude.ai/code)
[![Kogito](https://img.shields.io/badge/Kogito-1.32%20%7C%20SonataFlow-red?logo=redhat&logoColor=white)](https://kogito.kie.org)
[![License: MIT](https://img.shields.io/badge/License-MIT-22c55e.svg)](LICENSE)
[![Tested On](https://img.shields.io/badge/Tested-Kogito%201.32%20%2F%20Quarkus%202.16-f97316)](SKILL.md)
[![Version](https://img.shields.io/badge/version-1.1.0-3b82f6)](SKILL.md)

---

## The problem

The Kogito ↔ Node.js stack has a dangerous property: **failures are silent**.

- Tasks vanish from the inbox with no error message
- "No form to show" appears with nothing in the logs
- Data Index stops consuming Kafka events permanently and tells you nothing
- `application.properties` changes are silently overridden by environment variables

The official docs don't cover any of this. This skill captures what took dozens of production debugging hours to learn.

---

## What's inside

```
SKILL.md  —  762 lines, fully self-contained
```

### Top 5 gotchas (what this skill knows cold)

| # | Symptom | Root Cause | Fix |
|---|---------|-----------|-----|
| 1 | Tasks invisible in inbox | `kogito:assignee` doesn't populate `potentialUsers` in Kafka event | Replace with `<potentialOwner>` in BPMN |
| 2 | "No form to show" | No `<dataOutput>` → Kogito emits `{"properties":{}}` → Task Console gives up | Add `dataOutput` to `ioSpecification` |
| 3 | Schema call 404 via proxy | nginx drops `?user=` on variable-path rewrites | Add `$is_args$args` to `proxy_pass` |
| 4 | Task endpoint = Docker hostname | `KOGITO_SERVICE_URL` env var silently overrides `application.properties` | Set env var to public URL |
| 5 | Data Index silent stop | `fail-stop` on bad Kafka message — consumer never recovers | Delete + recreate poison topics |

---

## Install

**Claude Code plugin (recommended):**
```bash
claude skill install https://github.com/dilshan/kogito-nodejs-bridge
```

**Manual:**
```
.claude/skills/kogito-nodejs-bridge/SKILL.md
```

---

## Usage

Once installed, Claude recognises these prompts automatically:

```
"My Kogito tasks aren't showing in the Task Console inbox"
"How do I trigger a BPMN workflow from Node.js / TypeScript?"
"Task Console shows No form to show"
"Set up Kogito Data Index with Kafka and Docker Compose"
"Write a correct BPMN user task with potentialOwner"
"Keycloak logout returns 400 Invalid parameter: redirect_uri"
"Data Index stopped consuming events"
"Migrate from Kogito 1.32 to SonataFlow"
```

---

## Coverage

<details>
<summary><strong>🏗️ Setup — build from scratch in order</strong></summary>

1. **Kafka topic pre-creation** — `kafka-init` pattern; topics must exist before Kogito starts or Data Index crashes silently
2. **`application.properties`** — required settings + the env var override trap that poisons every Kafka CloudEvent
3. **Data Index docker-compose** — `kafka-events-support` profile (without it, consumers never activate — no error)
4. **BPMN human task authoring** — complete XML template with `ioSpecification`, `TaskName`, `potentialOwner`, `dataOutput`
5. **Node.js / TypeScript trigger code** — DMN-first two-step pattern with non-blocking error handling
6. **Keycloak setup** — realm name, nginx proxy headers, `legacy-logout-redirect-uri` SPI fix for Keycloak 18+

</details>

<details>
<summary><strong>🐛 Debugging — ordered checklist, fastest to slowest</strong></summary>

- Health check endpoints (`/q/health/ready`, Swagger UI at `/q/swagger-ui`)
- Kafka consumer group lag check (`kafka-consumer-groups --describe`)
- Data Index GraphQL query for task state
- Fail-stop crash recovery (delete + recreate topics — offset reset is unreliable)
- "No form to show" diagnosis — schema URL → BPMN `dataOutput` audit
- Quarkus hot-reload on Windows/Docker

</details>

<details>
<summary><strong>⚡ Node.js / TypeScript patterns</strong></summary>

- Two-step DMN resolve → process start (never start with empty assignment variables)
- Non-blocking Kogito calls (submission succeeds even when Kogito is down)
- Signal / Intermediate Catch Event endpoints (external callbacks, escalation)
- Task claim and completion from Node.js (automated testing, admin override)
- Process and task state queries via GraphQL (`UserTaskInstances`, `ProcessInstances`)
- Process abort (`DELETE /{processId}/{pid}`)
- TypeScript client generation from `/q/openapi`
- CloudEvents direct ingestion pattern

</details>

<details>
<summary><strong>🔁 SonataFlow / Kogito 2.x migration</strong></summary>

Comparison table covering: Data Index (now embedded), Kafka activation (now automatic), Task Console (now integrated in DevUI), DMN response shape changes, and what stays the same.

</details>

---

## Compatibility

| Component | Version |
|---|---|
| Kogito | **1.32** ✅ confirmed · 2.x 🟡 partial |
| Quarkus | 2.16.12 |
| SmallRye Reactive Messaging | 3.x |
| Keycloak | 21.1 |
| Data Index PostgreSQL | 1.32 |
| KIE Sandbox | 10.1.0 |
| SonataFlow | 1.26+ (migration notes) |
| Node.js | 18+ |
| TypeScript | 5.x |

---

## Architecture this skill understands

```
Node.js Service ──POST──▶ Kogito (Quarkus) ──CloudEvents──▶ Kafka Topics
      │                        │                                   │
  persist record           BPMN/DMN                         Data Index
  return 201               engine                        (PostgreSQL + GraphQL)
  (non-blocking)                                                    │
                                                         Task Console (React SPA)
                                                         queries potentialUsers,
                                                         calls task endpoint URLs
                                                         directly from browser
```

**The critical insight**: Data Index is the bridge. The Task Console (a browser SPA) calls task endpoint URLs directly — which means `kogito.service.url` must be a browser-reachable public URL, not an internal Docker hostname. This is the root cause of gotcha #4.

---

## BPMN pre-commit checklist

Before every BPMN commit, verify:

- [ ] Every `<userTask>` has `TaskName` data input with **underscore** value (space → `%20` → 404)
- [ ] Every `<userTask>` uses `<potentialOwner>`, **not** `kogito:assignee`
- [ ] Every `<userTask>` has at least one `<dataOutput>` in `ioSpecification`
- [ ] No `userTask` with multiple incoming flows (add converging `exclusiveGateway` first)
- [ ] All `itemSubjectRef` values use bare IDs, no `tns:` prefix
- [ ] Process ID is camelCase — KIE Sandbox normalises to `underscore_form` on every export

---

## Contributing

Found a new failure mode, or confirmed behaviour on Kogito 2.x / SonataFlow? PRs welcome.

**Most valuable contributions:**
- Confirmed behaviours on **SonataFlow 1.26+** (the 1.x behaviour is well-documented here; 2.x gaps remain)
- Task claim/release endpoint variations across versions
- Kubernetes / OpenShift / Knative deployment differences

Please include: version stack, exact symptom, root cause, fix.

---

## License

[MIT](LICENSE) — use freely, attribution appreciated.

---

*Every gotcha in this skill cost real debugging hours. Hopefully yours cost less.*
