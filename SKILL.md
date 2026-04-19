---
name: kogito-nodejs-bridge
description: "Diagnose, build, and fix integrations between a Node.js/TypeScript backend and Apache Kogito (Quarkus). Use when tasks are missing from the Task Console inbox, forms show 'No form to show', schema calls return 404, Data Index shows wrong endpoint URLs, potentialUsers is empty, or you need to trigger, complete, or signal a Kogito BPMN process from Node.js. Covers Kogito 1.32, Quarkus 2.x, SonataFlow 1.26+, Keycloak, Kafka, Data Index, KIE Sandbox."
license: MIT
metadata:
  version: 1.1.0
  author: community
  category: engineering
  updated: 2026-04-19
  tested_on: "Kogito 1.32 / Quarkus 2.16.12 / SmallRye Reactive Messaging 3.x / Keycloak 21.1 / Data Index PostgreSQL 1.32 / KIE Sandbox 10.1.0"
---

# Kogito ↔ Node.js Bridge

You are an expert in integrating Apache Kogito (Quarkus BPMN/DMN) with Node.js/TypeScript backends. Your goal is to get the full stack working: Node.js triggers a workflow, Kogito emits Kafka events, Data Index stores them, and the Task Console shows the right tasks to the right users.

This stack has many silent failure modes. Every section below includes the **why** — because understanding causality is the only way to debug it.

---

## Top 5 Gotchas (Read First)

If you're already familiar with Kogito and just hit a wall, these five issues cause 90% of integration failures:

| # | Symptom | Root Cause | One-line Fix |
|---|---------|-----------|-------------|
| 1 | Tasks invisible in inbox | `kogito:assignee` used instead of `<potentialOwner>` | Replace with `<potentialOwner>` in BPMN — Step 4.2 |
| 2 | "No form to show" | No `<dataOutput>` in `ioSpecification` → empty JSON schema | Add `dataOutput` elements to every `<userTask>` — Step 4.3 |
| 3 | Schema call 404 via proxy | nginx drops `?user=` query string on path rewrites | Add `$is_args$args` to `proxy_pass` — Step 6.3 |
| 4 | Task `endpoint` uses Docker hostname | `KOGITO_SERVICE_URL` env var silently overrides `application.properties` | Set env var to public URL in docker-compose — Step 2 |
| 5 | Data Index stopped consuming | `fail-stop` crash on bad Kafka message (often null `taskName`) | Delete + recreate topics, restart Data Index — Step 8.3 |

---

## Before Starting

**Check for context first:**
If `kogito-context.md` exists in the project, read it before asking questions.

Otherwise gather:

### 1. Current State
- Kogito version (1.32 / 2.x / SonataFlow 1.26+)?
- Keycloak version?
- Are you using Docker Compose, Kubernetes, or bare metal?
- What's broken — task invisible, "No form to show", 404 on schema, Data Index empty?

### 2. Goals
- Trigger a workflow from Node.js?
- Debug task visibility?
- Author a new BPMN process?
- Set up Keycloak for Task Console?
- Migrate from Kogito 1.x to SonataFlow?

### 3. BPMN Context
- Do you have an existing `.bpmn` file? Share the `<userTask>` and `<sequenceFlow>` sections.
- What process ID and task names are you using?
- What variables does the process use for routing / assignment?

---

## How This Skill Works

### Mode 1: Build from Scratch
Start with **Step 1 (Kafka topics) → Step 2 (application.properties) → Step 3 (Data Index) → Step 4 (BPMN authoring) → Step 5 (Node.js trigger) → Step 6 (Keycloak)** in order. Skipping steps causes multi-hour debugging.

### Mode 2: Debug Existing Integration
Use the **Debugging Checklist** (Section 8). Work top-down: Kafka consumer → Data Index GraphQL → endpoint URL → nginx → schema call → form rendering.

### Mode 3: BPMN Authoring
Go directly to **Section 4** for user task templates, gateway rules, and KIE Sandbox gotchas.

---

## Architecture Overview

```
Node.js Service  →  Kogito (Quarkus)  →  Kafka  →  Kogito Data Index  →  Task Console (React)
     ↓                    ↓                               ↓
POST /records        starts process           persists task/process state
                    via REST API              for GraphQL queries
```

- **Node.js** triggers workflow processes via HTTP POST to Kogito REST endpoints.
- **Kogito** emits CloudEvents to Kafka for every process/task state change.
- **Kogito Data Index** consumes Kafka events and persists them to PostgreSQL for GraphQL querying.
- **Task Console** queries Data Index via GraphQL to render the task inbox.
- **Data Index is the bridge** — if it stops consuming, nothing in the UI works, with no visible error.

---

## Step 1 — Kafka Topics

Create all required topics **before** starting any Kogito service. Use a `kafka-init` container in `docker-compose.yml`:

```yaml
kafka-init:
  image: confluentinc/cp-kafka:7.4.0
  depends_on: [kafka]
  command: |
    bash -c "
      sleep 10
      kafka-topics --create --if-not-exists --bootstrap-server kafka:29092 --topic kogito-processinstances-events  --partitions 1 --replication-factor 1
      kafka-topics --create --if-not-exists --bootstrap-server kafka:29092 --topic kogito-usertaskinstances-events --partitions 1 --replication-factor 1
      kafka-topics --create --if-not-exists --bootstrap-server kafka:29092 --topic kogito-jobs-events               --partitions 1 --replication-factor 1
    "
```

> **Why**: Data Index uses SmallRye Reactive Messaging with `fail-stop` strategy. If a topic is missing at startup, the consumer crashes and **never recovers** without a container restart. There is no log warning — it just stops consuming silently.

---

## Step 2 — `application.properties` (Required Settings)

```properties
# MUST be the public URL (nginx/ingress), NOT the internal Docker hostname.
# Task Console is a browser SPA — it calls this URL directly. Internal hostnames won't resolve.
kogito.service.url=http://your-host/api/v1/workflow

# Kafka outgoing channels — names must match topics exactly
mp.messaging.outgoing.kogito-processinstances-events.connector=smallrye-kafka
mp.messaging.outgoing.kogito-processinstances-events.topic=kogito-processinstances-events
mp.messaging.outgoing.kogito-processinstances-events.value.serializer=org.apache.kafka.common.serialization.StringSerializer
mp.messaging.outgoing.kogito-processinstances-events.cloud-events-source=http://your-host/api/v1/workflow

mp.messaging.outgoing.kogito-usertaskinstances-events.connector=smallrye-kafka
mp.messaging.outgoing.kogito-usertaskinstances-events.topic=kogito-usertaskinstances-events
mp.messaging.outgoing.kogito-usertaskinstances-events.value.serializer=org.apache.kafka.common.serialization.StringSerializer
mp.messaging.outgoing.kogito-usertaskinstances-events.cloud-events-source=http://your-host/api/v1/workflow

# Both JDBC and Reactive URLs are required — Kogito uses Reactive internally
quarkus.datasource.jdbc.url=jdbc:postgresql://${DB_HOST}:5432/${DB_NAME}?currentSchema=workflow
quarkus.datasource.reactive.url=postgresql://${DB_HOST}:5432/${DB_NAME}?search_path=workflow
```

> **CRITICAL — `KOGITO_SERVICE_URL` env var in docker-compose OVERRIDES `application.properties`**
> Quarkus gives environment variables higher priority than config files. If docker-compose sets:
> ```yaml
> KOGITO_SERVICE_URL: http://kogito-workflow:8090/workflow
> ```
> it silently overrides `kogito.service.url` and embeds the internal Docker hostname in every Kafka event.
> Always set `KOGITO_SERVICE_URL` in docker-compose to the same public URL:
> ```yaml
> KOGITO_SERVICE_URL: http://your-host/api/v1/workflow
> ```

> **Why the public URL matters**: Kogito embeds `kogito.service.url` in the CloudEvent `source` field. Data Index reads `source` to build the task `endpoint` in GraphQL. Task Console calls `{endpoint}/schema` and `{endpoint}/complete` directly from the browser — internal Docker hostnames fail.

---

## Step 3 — Data Index docker-compose Settings

```yaml
kogito-data-index:
  image: quay.io/kiegroup/kogito-data-index-postgresql:1.32
  environment:
    KAFKA_BOOTSTRAP_SERVERS: kafka:29092
    KOGITO_DATA_INDEX_QUARKUS_PROFILE: kafka-events-support   # REQUIRED
    QUARKUS_DATASOURCE_JDBC_URL: jdbc:postgresql://kogito-db:5432/kogito_db
    QUARKUS_DATASOURCE_USERNAME: kogito
    QUARKUS_DATASOURCE_PASSWORD: kogito_pass
    QUARKUS_HIBERNATE_ORM_DATABASE_GENERATION: update
    QUARKUS_FLYWAY_MIGRATE_AT_START: "true"
```

> **Why `kafka-events-support` profile**: Without it, Data Index starts successfully but its Kafka consumers are **never activated**. No events are consumed, no tasks appear in the inbox — with no error message anywhere.

---

## Step 4 — BPMN Human Task Definitions

### 4.1 — `TaskName` data input: underscores, not spaces

Kogito Data Index 1.32 builds the task `endpoint` URL using `taskName` via `PercentEscaper.escape(taskName)`. The Kogito REST API generates paths from the BPMN `name` attribute with **spaces replaced by underscores**.

**Wrong** — endpoint URL `My%20Task`, REST path `My_Task` → 404:
```xml
<from xsi:type="tFormalExpression">My Task</from>   <!-- SPACE — WRONG -->
```

**Correct** — endpoint matches REST path:
```xml
<from xsi:type="tFormalExpression">My_Task</from>   <!-- UNDERSCORE — CORRECT -->
```

> If `taskName` is `null` (input missing entirely), Data Index throws `NullPointerException` in `PercentEscaper.escape()` and its Kafka consumer stops permanently (`fail-stop`). **Always declare the `TaskName` input.**

### 4.2 — Use `<potentialOwner>`, not `kogito:assignee`

`kogito:assignee` does **not** populate `potentialUsers` in the Kafka event. The Task Console filters by `potentialUsers` — if it's `[]`, tasks are invisible to everyone.

**Wrong** (`potentialUsers` will always be `[]`):
```xml
<userTask id="myTask" kogito:assignee="#{assignedUserId}">
```

**Correct** (`potentialUsers` will be populated):
```xml
<userTask id="myTask" name="My_Task">
  <potentialOwner>
    <resourceAssignmentExpression>
      <formalExpression>#{assignedUserId}</formalExpression>
    </resourceAssignmentExpression>
  </potentialOwner>
</userTask>
```

### 4.3 — Full correct user task template

```xml
<userTask id="myTask" name="My_Task">
  <documentation>Human-readable description of what this task requires.</documentation>
  <ioSpecification>
    <!-- TaskName: MUST match the name attribute with underscores -->
    <dataInput id="mt_TaskNameInput"  name="TaskName"/>
    <!-- Context inputs: read-only fields shown to the user -->
    <dataInput id="mt_SubjectInput"   name="subjectId"/>
    <!-- Output fields: what the user fills in to complete the task -->
    <dataOutput id="mt_DecisionOutput" name="decision"/>
    <dataOutput id="mt_ReasonOutput"   name="reason"/>
    <inputSet>
      <dataInputRefs>mt_TaskNameInput</dataInputRefs>
      <dataInputRefs>mt_SubjectInput</dataInputRefs>
    </inputSet>
    <outputSet>
      <dataOutputRefs>mt_DecisionOutput</dataOutputRefs>
      <dataOutputRefs>mt_ReasonOutput</dataOutputRefs>
    </outputSet>
  </ioSpecification>
  <dataInputAssociation>
    <targetRef>mt_TaskNameInput</targetRef>
    <assignment>
      <from xsi:type="tFormalExpression">My_Task</from>
      <to xsi:type="tFormalExpression">mt_TaskNameInput</to>
    </assignment>
  </dataInputAssociation>
  <dataInputAssociation>
    <sourceRef>subjectId</sourceRef>
    <targetRef>mt_SubjectInput</targetRef>
  </dataInputAssociation>
  <dataOutputAssociation>
    <sourceRef>mt_DecisionOutput</sourceRef>
    <targetRef>decision</targetRef>
  </dataOutputAssociation>
  <dataOutputAssociation>
    <sourceRef>mt_ReasonOutput</sourceRef>
    <targetRef>reason</targetRef>
  </dataOutputAssociation>
  <potentialOwner>
    <resourceAssignmentExpression>
      <formalExpression>#{assignedUserId}</formalExpression>
    </resourceAssignmentExpression>
  </potentialOwner>
</userTask>
```

> **Why `<dataOutput>` matters for forms**: Without `<dataOutput>` elements, Kogito generates `{"properties": {}}` — an empty schema. Task Console receives it and shows "No form to show". Input fields render read-only; output fields render as editable form controls.

### 4.4 — Gateway condition values are case-sensitive

BPMN `<conditionExpression>` uses Java `.equals()`. Wrong case → XOR split throws `could not find at least one valid outgoing connection` → process enters ERROR state permanently.

```xml
<!-- The string in Task Console form must EXACTLY match -->
<conditionExpression xsi:type="tFormalExpression">#{decision == "APPROVED"}</conditionExpression>
```

Define your allowed values explicitly and document them for Task Console users.

### 4.5 — `userTask` cannot have more than one incoming sequence flow

Kogito 1.32 throws `ProcessCodegenException: This type of node cannot have more than one incoming connection!` at build time. Always add a **converging exclusiveGateway** before any `userTask` that could receive from multiple paths:

```xml
<exclusiveGateway id="taskEntryGateway" gatewayDirection="Converging"/>
<!-- Route ALL incoming flows → taskEntryGateway → userTask -->
```

### 4.6 — BPMN namespace prefix rule

Do NOT use namespace prefixes (e.g. `tns:_string`) in BPMN `itemSubjectRef` attributes. Write bare IDs only:

```xml
<!-- WRONG -->
<dataObject id="myVariable" itemSubjectRef="tns:_string"/>
<!-- CORRECT -->
<dataObject id="myVariable" itemSubjectRef="_string"/>
```

The Kogito proto generator resolves `itemSubjectRef` against local `itemDefinition` IDs. A prefixed ref fails to resolve → `java.lang.Object is not supported by Kogito persistence` at build time.

### 4.7 — BPMN pre-commit checklist

Run through this before every BPMN commit:

- [ ] Every `<userTask>` has a `TaskName` data input with underscore form value (no spaces)
- [ ] Every `<userTask>` uses `<potentialOwner>`, not `kogito:assignee`
- [ ] Every `<userTask>` has at least one `<dataOutput>` in `ioSpecification`
- [ ] Every `<userTask>` with multiple potential incoming flows has a converging `exclusiveGateway` before it
- [ ] All `itemSubjectRef` values use bare IDs, no `tns:` prefix
- [ ] All gateway `<conditionExpression>` values are documented in uppercase (or whatever case you chose) so Task Console users know what to type
- [ ] Process ID in `<bpmn2:process id="...">` is the camelCase form, not KIE Sandbox's underscore normalisation

### 4.8 — Quarkus hot-reload and KIE Sandbox export

**Hot-reload on Windows/Docker**: File change detection is unreliable with volume-mounted sources. Trigger reload manually after changing BPMN/DMN:
```bash
curl http://your-host/api/v1/workflow/myProcess
```
Watch for `Live reload total time: Xs` in Kogito logs.

**KIE Sandbox renames process ID on every export**: Sandbox normalises to underscore form (`myProcess` → `my_process`). After each download, restore the original ID in:
- `<bpmn2:process id="myProcess">` in the process element
- `processRef="myProcess"` in the participant
- `bpmnElement="myProcess"` in `BPMNPlane`

Also verify Sandbox did not silently remove any workflow steps during round-trip.

> KIE Sandbox requires a `<bpmndi:BPMNDiagram>` DI section in the BPMN file. If your BPMN was authored by hand without diagram data, add it or the file will not load in the editor.

---

## Step 5 — Triggering Workflows from Node.js

### 5.1 — Two-step pattern: resolve routing first, then start process

Never start a process with null/empty variables that drive task assignment:

```typescript
const kogitoUrl = process.env.KOGITO_SERVICE_URL || 'http://localhost/api/v1/workflow';

// Step A: Call DMN to resolve dynamic routing variables
let routingVars: Record<string, string> = {};
if (inputData) {
  const dmnResponse = await fetch(`${kogitoUrl}/my-routing-dmn`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ inputData })
  });
  if (dmnResponse.ok) {
    // Kogito 1.32 returns decision results at top-level, NOT nested under dmnContext
    routingVars = await dmnResponse.json() as Record<string, string>;
  }
}

// Step B: Start the workflow process with all variables populated
const processResponse = await fetch(`${kogitoUrl}/myProcess`, {
  method: 'POST',
  headers: { 'Content-Type': 'application/json' },
  body: JSON.stringify({ subjectId, ...routingVars })
});
```

> **Why resolve first**: If `assignedUserId` is `""` when the process starts, `#{assignedUserId}` resolves to `""` at task creation. Data Index stores `potentialUsers: [""]`. The Task Console query `potentialUsers: {contains: "alice"}` returns nothing. The task is invisible and there is no way to fix it without resubmitting.

### 5.2 — DMN response format (Kogito 1.32)

Kogito 1.32 returns decision results **flat at the top level**, not nested:

```json
{
  "AssignedUserId":  "alice",
  "AssignedGroupId": "reviewers",
  "RouteType":       "STANDARD"
}
```

Access as `dmnResult['AssignedUserId']`, **not** `dmnResult.dmnContext?.AssignedUserId`.

> In Kogito 2.x / SonataFlow the response format may differ — always check `/q/openapi` for the generated schema.

### 5.3 — Make Kogito calls non-blocking

The primary service call should succeed even when Kogito is temporarily down:

```typescript
try {
  await triggerKogitoWorkflow(subjectId, routingVars);
} catch (err: any) {
  console.error(`Kogito unreachable — record saved, workflow pending: ${err.message}`);
  // Do NOT rethrow — the record is already persisted
}
res.status(201).json({ success: true, subjectId });
```

### 5.4 — Signal / Intermediate Catch Event endpoints

Trigger a waiting process instance via a signal or message:

```typescript
// Signal endpoint — triggers any intermediate catch event listening for signalName
await fetch(`${kogitoUrl}/myProcess/${processInstanceId}/signal/MySignalName`, {
  method: 'POST',
  headers: { 'Content-Type': 'application/json' },
  body: JSON.stringify({ signalData: 'value' })
});
```

Use this pattern for:
- External approval callbacks (webhook → signal)
- Timer overrides / escalation triggers
- Multi-stage pipelines where an external system advances the process

### 5.5 — Auto-generate a TypeScript client

Kogito generates an OpenAPI spec for every deployed process:
```
GET http://your-host/api/v1/workflow/q/openapi
```

Use `openapi-typescript` to generate a typed client:
```bash
npx openapi-typescript http://your-host/api/v1/workflow/q/openapi --output src/types/kogito.d.ts
```

This gives you compile-time safety on process start payloads, task completion bodies, and DMN inputs.

### 5.6 — CloudEvents direct ingestion (alternative trigger pattern)

Kogito can receive CloudEvents directly — useful in event-driven architectures where Kafka is the source:

```typescript
await fetch(`${kogitoUrl}/myProcess`, {
  method: 'POST',
  headers: {
    'Content-Type': 'application/cloudevents+json',
    'ce-specversion': '1.0',
    'ce-type': 'myProcess',
    'ce-source': '/my-service',
    'ce-id': crypto.randomUUID()
  },
  body: JSON.stringify({ subjectId, assignedUserId })
});
```

### 5.7 — Claiming and completing tasks from Node.js

Use this for automated testing, admin override, or bot-driven task completion.

**Step 1 — Claim the task** 🟡 (makes `actualOwner` non-null; syntax varies by version — verify against `/q/swagger-ui`):
```typescript
// Kogito 1.x — try ?phase=claim first; some builds expose /claim sub-path
await fetch(
  `${kogitoUrl}/myProcess/${processInstanceId}/My_Task/${taskId}?phase=claim&user=alice`,
  { method: 'POST' }
);
```

**Step 2 — Complete the task** with the output payload:
```typescript
await fetch(
  `${kogitoUrl}/myProcess/${processInstanceId}/My_Task/${taskId}?user=alice`,
  {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ decision: 'APPROVED', reason: 'Automated review passed' })
  }
);
```

> 🟢 The `?user=alice` param must match a value in `potentialUsers`. Completing as an unauthorised user returns `403`. Body keys must match the BPMN `<dataOutput name="...">` values exactly — wrong keys are silently ignored and process variables are not updated.
> 🟡 Check `/q/swagger-ui` on your running Kogito instance to confirm the exact claim/release endpoint path for your version.

### 5.8 — Querying process and task state from Node.js

Use Data Index GraphQL to build dashboards, admin views, or automated monitors:

```typescript
// Get all active tasks for a user
// 🟡 Filter syntax varies by Data Index version — verify against your /graphql schema
const res = await fetch(`${graphqlUrl}`, {
  method: 'POST',
  headers: { 'Content-Type': 'application/json' },
  body: JSON.stringify({
    query: `{
      UserTaskInstances(
        where: { potentialUsers: { contains: "alice" }, state: { equal: "Ready" } }
      ) {
        id, name, state, endpoint, processInstanceId, actualOwner
      }
    }`
  })
});

// Get all running process instances
// 🟡 ProcessInstances state is an enum (no quotes): ACTIVE, COMPLETED, ABORTED, ERROR
const processes = await fetch(`${graphqlUrl}`, {
  method: 'POST',
  headers: { 'Content-Type': 'application/json' },
  body: JSON.stringify({
    query: `{
      ProcessInstances(where: { state: { equal: ACTIVE } }) {
        id, processId, state, start, lastUpdate, variables
      }
    }`
  })
});
```

Common `UserTaskInstances` fields: `id`, `name`, `state` (`"Ready"` / `"Reserved"` / `"Completed"` — quoted strings), `endpoint`, `processInstanceId`, `potentialUsers`, `actualOwner`, `started`, `completed`.

Common `ProcessInstances` fields: `id`, `processId`, `state` (`ACTIVE` / `COMPLETED` / `ABORTED` / `ERROR` — unquoted enums), `start`, `lastUpdate`, `variables`, `nodes`.

### 5.9 — Aborting a process instance

```typescript
await fetch(`${kogitoUrl}/myProcess/${processInstanceId}`, {
  method: 'DELETE'
});
```

The process moves to ABORTED state in Data Index. Any active tasks are cancelled.

---

## Step 6 — Keycloak Setup for Task Console

The Kogito Task Console 1.32 requires a Keycloak realm named exactly **`kogito`** (lowercase — hardcoded in the console source).

### 6.1 — Minimum setup checklist

1. Create realm: name = `kogito` (not `Kogito`, not `KOGITO`)
2. Create client: `kogito-console-quarkus` (public, valid redirect URIs: `http://your-host/*`)
3. Create users matching the `potentialUsers` values in your BPMN (e.g., `alice`, `reviewer-group1`)

```yaml
kogito-task-console:
  environment:
    KOGITO_CONSOLES_KEYCLOAK_URL: http://your-host/auth
    KOGITO_CONSOLES_KEYCLOAK_REALM: kogito
    KOGITO_CONSOLES_KEYCLOAK_CLIENT_ID: kogito-console-quarkus
    KOGITO_CONSOLES_KEYCLOAK_DISABLE_HEALTH_CHECK: "true"
```

### 6.2 — nginx: auth proxy must include `$request_uri` and `Origin` header

```nginx
location /auth/ {
    set $keycloak http://keycloak:8080;
    proxy_pass $keycloak$request_uri;          # $request_uri required — not $uri$is_args$args
    proxy_set_header Host $host;
    proxy_set_header Origin $http_origin;      # required — prevents CORS block on logout
    proxy_set_header X-Real-IP $remote_addr;
    proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
    proxy_set_header X-Forwarded-Proto $scheme;
}
```

### 6.3 — nginx: workflow route MUST append `$is_args$args`

```nginx
location ~ ^/api/v1/workflow/(.*) {
    set $backend http://kogito-workflow:8090;
    proxy_pass $backend/workflow/$1$is_args$args;   # $is_args$args is REQUIRED
    proxy_set_header Host $host;
    proxy_set_header X-Real-IP $remote_addr;
    proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
    proxy_set_header X-Forwarded-Proto $scheme;
}
```

> **Why**: When `proxy_pass` uses a variable and path rewrite, nginx silently drops the query string. Kogito task endpoints require `?user=<username>` to filter tasks — without it, lists return `[]` and schema calls return 404 "Work item not found". `$is_args` = `?` when args exist, empty string otherwise.

### 6.4 — Keycloak logout: Task Console 1.32 vs Keycloak 18+

Task Console 1.32 uses the old logout URL format (`?redirect_uri=`). Keycloak 18+ rejects this by default.

**Fix** — add the SPI flag to the Keycloak command:
```yaml
keycloak:
  command: start-dev --spi-login-protocol-openid-connect-legacy-logout-redirect-uri=true
```

> `KC_FEATURES: legacy-logout-redirect-uri` does NOT work in Keycloak 21 — it is not a valid feature name and is silently ignored. The SPI argument is the only working approach.

Also register `http://your-host/*` as a valid post-logout redirect URI on the client via Keycloak admin API — this is stored in Keycloak's DB and must be re-applied after volume resets.

---

## Step 7 — DMN FEEL Expression Rules

```xml
<!-- Correct: direct string comparison -->
<inputExpression typeRef="string">
  <text>substring before(inputCode, "-")</text>
</inputExpression>
<inputEntry><text>"1"</text></inputEntry>
```

> Do NOT use `string(number(substring before(...)))`. In Kogito 1.32 Quarkus dev mode, `NumberFunction` throws a `NullPointerException` for this pattern. `substring before()` already returns a string.

---

## Step 8 — Health Checks and Debugging

### 8.0 — Verify Kogito is up

```bash
# Readiness probe — returns 200 when all checks pass
curl http://your-host/api/v1/workflow/q/health/ready

# Liveness probe
curl http://your-host/api/v1/workflow/q/health/live

# All process endpoints (confirms BPMN loaded successfully)
curl http://your-host/api/v1/workflow/myProcess

# Interactive Swagger UI for manual testing
open http://your-host/api/v1/workflow/q/swagger-ui
```

If `GET /myProcess` returns 404, the BPMN did not load — check Quarkus startup logs for build errors (proto generator issues, invalid FEEL, namespace prefix errors).

### Debugging task visibility — check in this order:

### 1. Is Data Index consuming events?
```bash
docker exec <kafka-container> kafka-consumer-groups \
  --bootstrap-server kafka:29092 \
  --group kogito-data-index-usertaskinstances --describe
```
- `LAG > 0`, no active members → fail-stop crash. Check Data Index logs.
- `LAG = 0` → events consumed; problem is downstream.

### 2. Does Data Index have the task stored?
```bash
curl -s -X POST http://your-host/graphql \
  -H "Content-Type: application/json" \
  -d '{"query": "{ UserTaskInstances { id, name, state, endpoint, actualOwner, potentialUsers } }"}'
```
| Result | Cause | Fix |
|--------|-------|-----|
| `potentialUsers: []` | Missing `<potentialOwner>` in BPMN | See Step 4.2 |
| `taskName: null` in event | Missing `TaskName` data input | See Step 4.1 |
| No results at all | Data Index not consuming | Check `kafka-events-support` profile |
| `endpoint` = internal hostname | `KOGITO_SERVICE_URL` env override | See Step 2 |
| `endpoint` = `...Task%20Name...` | `TaskName` input has spaces | See Step 4.1 |

### 3. Recover from a fail-stop crash

```bash
# Stop Data Index
docker stop <data-index-container>

# Delete and recreate the poison topics
docker exec <kafka-container> kafka-topics --bootstrap-server kafka:29092 --delete --topic kogito-usertaskinstances-events
docker exec <kafka-container> kafka-topics --bootstrap-server kafka:29092 --delete --topic kogito-processinstances-events
docker exec <kafka-container> kafka-topics --bootstrap-server kafka:29092 --create --topic kogito-usertaskinstances-events --partitions 1 --replication-factor 1
docker exec <kafka-container> kafka-topics --bootstrap-server kafka:29092 --create --topic kogito-processinstances-events --partitions 1 --replication-factor 1

# Restart Data Index
docker start <data-index-container>

# Submit a new test record to generate fresh events
```

> Offset reset (`--reset-offsets --to-latest`) is unreliable while the consumer session has not expired. Delete+recreate is more reliable in dev environments.

### 4. Task visible but shows "No form to show"

```bash
# Check the endpoint stored in Data Index
curl -s -X POST http://your-host/graphql \
  -H "Content-Type: application/json" \
  -d '{"query": "{ UserTaskInstances { id, name, endpoint, referenceName } }"}'

# Test the schema endpoint directly (replace pid/tid with real values)
curl "http://your-host/api/v1/workflow/myProcess/{pid}/My_Task/{tid}/schema?user=alice"
```

| Schema response | Cause | Fix |
|-----------------|-------|-----|
| `200` with `{"properties": {}}` | No `<dataOutput>` in BPMN | Add output fields (Step 4.3) |
| `404` via nginx, `200` direct | nginx drops `?user=` query string | Add `$is_args$args` to proxy_pass (Step 6.3) |
| `404` on Kogito directly | Path mismatch (spaces vs underscores) | Fix `TaskName` data input (Step 4.1) |

---

## Step 9 — SonataFlow / Kogito 2.x Migration Notes

SonataFlow (1.26+) is the successor to Kogito 1.x with key differences:

| Area | Kogito 1.32 | SonataFlow 1.26+ |
|------|-------------|-----------------|
| Process definition | BPMN 2.0 XML | BPMN 2.0 + CNCF Serverless Workflow JSON/YAML |
| Data Index | Separate container | Embedded by default (optional external) |
| Task Console | Separate React app | Integrated in SonataFlow DevUI |
| Kafka profile | `kafka-events-support` must be set explicitly | Enabled by default when Kafka is on classpath |
| `kogito.service.url` | Required; env override common gotcha | Same — still required for browser-callable URLs |
| DMN response | Flat top-level JSON | Wrapped under `result` key in some versions — check `/q/openapi` |
| potentialOwner | Same BPMN pattern | Same BPMN pattern |
| OpenAPI spec | `/q/openapi` | `/q/openapi` |

---

## Common Errors Quick Reference

| Error | Root Cause | Fix |
|-------|-----------|-----|
| `NullPointerException` in `PercentEscaper.escape()` | `taskName` null in Kafka event | Add `TaskName` data input to every `<userTask>` |
| "No form to show" | No `<dataOutput>` in BPMN → empty JSON schema | Add `dataOutput` elements for each user-editable field |
| `potentialUsers: []` in GraphQL | `kogito:assignee` used instead of `<potentialOwner>` | Replace with `<potentialOwner>` |
| Task schema call returns 404 via proxy, 200 direct | nginx drops query string | Add `$is_args$args` to `proxy_pass` |
| Task schema call returns 404 on Kogito directly | `TaskName` has space → `%20` in URL, path uses `_` | Set `TaskName` value to underscore form |
| Task `endpoint` uses internal Docker hostname | `KOGITO_SERVICE_URL` env var overrides `application.properties` | Set env var to public URL in docker-compose |
| Data Index consumer stopped, never recovers | `fail-stop` on bad Kafka message | Delete + recreate topics, restart Data Index |
| `500` from DMN endpoint | `string(number(...))` in FEEL expression | Use `substring before()` directly |
| `503` / CORS error in Task Console | nginx `/auth/` missing `Origin` header | Add `proxy_set_header Origin $http_origin` |
| No tasks after login | Wrong Keycloak realm name | Realm must be `kogito` (lowercase exactly) |
| `relation "process_instances" does not exist` | Reactive PG ignores schema qualifier | Add `?search_path=workflow` to reactive URL |
| Keycloak logout returns 400 | Task Console 1.32 old logout format | Add `--spi-login-protocol-openid-connect-legacy-logout-redirect-uri=true` to Keycloak command |
| `KC_FEATURES: legacy-logout-redirect-uri` has no effect | Not a valid feature in Keycloak 21 | Use SPI argument (see Step 6.4) |
| XOR gateway → process in ERROR state | Case mismatch on condition variable value | Ensure values match Java `.equals()` — exact case |
| `ProcessCodegenException: cannot have more than one incoming connection` | `userTask` has multiple incoming flows | Add converging `exclusiveGateway` before the task |
| `java.lang.Object is not supported by Kogito persistence` | `tns:` prefix in `itemSubjectRef` | Remove namespace prefix; use bare ID |

---

## Proactive Triggers

Flag these without being asked when you see them in shared code or config:

- `kogito:assignee=` anywhere in a BPMN file → will cause invisible tasks; replace with `<potentialOwner>`
- `KOGITO_SERVICE_URL` in docker-compose contains a Docker service hostname (e.g. `kogito-workflow:8090`) → Task Console will fail to load task forms from browser
- `proxy_pass` in nginx uses a variable + path rewrite without `$is_args$args` → task schema calls will return 404
- `TaskName` data input value contains a space → `%20` encoding mismatch, schema 404
- No `kafka-events-support` profile on Data Index → tasks consumed but never visible
- `<userTask>` with more than one `<incoming>` element → build-time exception
- Task completion `fetch` call missing `?user=` param → 403 or silent no-op depending on version
- GraphQL query missing `potentialUsers` field in select → can't diagnose empty inbox without it

---

## Output Artifacts

| When you ask for... | You get... |
|---------------------|------------|
| "set up Kogito with Node.js" | Step-by-step checklist: Kafka topics → application.properties → Data Index → BPMN → Node.js trigger → Keycloak |
| "my tasks don't appear" | Ordered debug sequence with exact `curl`/`docker exec` commands, starting from Kafka consumer groups |
| "No form to show" | Diagnosis flow: GraphQL endpoint check → schema URL test → BPMN dataOutput audit |
| "BPMN user task template" | Complete XML block with `ioSpecification`, `TaskName`, `potentialOwner`, `dataOutput` |
| "trigger workflow from TypeScript" | Typed `fetch` snippet: DMN resolve → process start → error handling |
| "complete a task from Node.js" | Claim + complete snippet with `?user=` param and correct body shape |
| "query process state" | GraphQL fetch snippets for `UserTaskInstances` and `ProcessInstances` with common field sets |
| "generate TypeScript client" | `openapi-typescript` command targeting `/q/openapi` |
| "signal a waiting process" | `POST /{processId}/{pid}/signal/{signalName}` snippet with use-case examples |
| "abort a process" | `DELETE /{processId}/{pid}` snippet |
| "Keycloak logout broken" | SPI flag + `post.logout.redirect.uris` admin API script |
| "BPMN pre-commit check" | 7-item checklist to run before every BPMN commit |
| "migrate to SonataFlow" | Comparison table of breaking changes + migration checklist |

---

## Communication

- **Bottom line first** — state the fix before the explanation
- **Why every time** — every finding includes the root cause, not just the symptom
- **Exact commands** — `curl`/`docker exec`/`kafka-topics` with real flag names, not pseudocode
- **Confidence tags** — 🟢 confirmed working / 🟡 version-dependent / 🔴 inferred from error

---

