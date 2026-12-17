# Claude Prompt — Conductor Database Schema Diagram

Copy everything below the line into Claude. Attach `conductor-schema-for-diagram.json` as a file, or paste the JSON inline.

---

## PROMPT (copy from here)

You are a database architect creating a professional, publication-quality schema diagram.

I have attached a JSON file (`conductor-schema-for-diagram.json`) describing the **Netflix Conductor** persistence layer for our deployment:

| Store | Role |
|-------|------|
| **PostgreSQL** | Primary storage (metadata + execution + poll data) |
| **PostgreSQL indexing tables** | Search — only on clusters with `indexing.type=postgres` |
| **OpenSearch** | Search — only on clusters with `indexing.type=opensearch` |
| **Redis** | Task queues + workflow execution locks |

### What to produce

Create a **single comprehensive database schema diagram** with these requirements:

1. **Layout**
   - Use 4 clearly separated zones/boxes with labels and subtle background colors:
     - PostgreSQL (Primary) — blue tones
     - PostgreSQL Indexing (optional) — green tones, dashed border, label "optional: indexing.type=postgres"
     - Redis — red tones
     - OpenSearch (optional) — dark blue tones, dashed border, label "optional: indexing.type=opensearch"
   - Group Postgres tables into sub-sections: **Metadata**, **Execution**, **Poll**
   - Show **logical relationships** (FK-style arrows) even though Conductor does not enforce DB-level foreign keys
   - Use crow's foot notation for cardinality (1:N, 1:1)

2. **Table boxes**
   - Each table: name at top (bold), PK columns marked with 🔑, important columns listed
   - For `json_data` / `JSONB` columns, annotate as "JSON blob" or "searchable JSON"
   - Do NOT include `created_on` / `modified_on` unless space allows — they're on every table

3. **Redis structures**
   - Show as pseudo-tables with key pattern, Redis type, and example key
   - Task Queue: ZSET + Hash (`{prefix}.QUEUE.{name}.{shard}` and `{prefix}.QUEUE.{name}.{shard}_payload`)
   - Workflow Lock: Redisson RLock (`{namespace}.{workflowId}`)

4. **OpenSearch indices**
   - Show as document/index boxes (not SQL tables)
   - List key fields only (workflowId, status, etc.)

5. **Cross-store relationships** (dashed arrows, different color):
   - `workflow` → Redis Workflow Lock (locked during execution)
   - `task` → Redis Task Queue (task pushed to `TASK_TYPE_{type}` queue)
   - `workflow` → `workflow_index` OR `{prefix}_workflow` (indexing, optional)
   - `task` → `task_index` OR `{prefix}_task` (indexing, optional)

6. **Legend**
   - Solid line = Postgres internal relationship
   - Dashed line = cross-store / optional relationship
   - Note: `queue`, `queue_message`, `locks` Postgres tables exist in migrations but are **unused** in our setup — show them greyed out in a small "not used" corner OR omit entirely

7. **Output format**
   - Prefer **Mermaid erDiagram** or **Mermaid flowchart** syntax that renders in GitHub/Notion
   - Also provide a brief ASCII art fallback
   - If you can generate SVG or describe an Excalidraw layout, include that too

8. **Style**
   - Clean, readable, suitable for a technical wiki or architecture doc
   - Title: "Conductor Persistence Schema — Postgres + Redis + (Postgres|OpenSearch) Indexing"
   - Add a small config box showing the 4 key properties:
     ```
     conductor.db.type=postgres
     conductor.queue.type=redis_standalone
     conductor.workflow-execution-lock.type=redis
     conductor.indexing.type=postgres | opensearch
     ```

Read the attached JSON for exact table names, columns, primary keys, relationships, and key patterns. Do not invent tables or columns not in the JSON.

---

## ALTERNATIVE SHORT PROMPT (if file upload not supported)

Paste the JSON from `conductor-schema-for-diagram.json` after this line:

```
Using the JSON schema below, create a Mermaid erDiagram for Conductor's database schema.
Our stack: Postgres (primary), Redis (queues+locks), Postgres OR OpenSearch (indexing per cluster).
Group by store, show relationships, mark optional indexing with dashed borders.
```

Then paste the full JSON contents.

---

## QUICK MERMAID STARTER (if you just want something now)

Claude can refine this, but here's a starter you can paste directly into any Mermaid renderer:

```mermaid
erDiagram
    meta_workflow_def ||--o{ workflow : "defines (via type)"
    meta_task_def ||--o{ task : "defines (via type)"
    workflow ||--o{ task : "workflow_to_task"
    workflow ||--o{ task_scheduled : "has"
    workflow ||--o| workflow_pending : "listed"
    workflow ||--o{ workflow_def_to_workflow : "indexed"
    task ||--o| task_in_progress : "tracked"
    workflow ||--o| workflow_index : "indexed (optional PG)"
    task ||--o| task_index : "indexed (optional PG)"
    task ||--o{ task_execution_logs : "logs (optional PG)"
    workflow ||--o| OS_WORKFLOW : "indexed (optional OS)"
    task ||--o| OS_TASK : "indexed (optional OS)"
    task }o--|| REDIS_QUEUE : "queued in"
    workflow }o--|| REDIS_LOCK : "locked by"

    meta_workflow_def {
        varchar name PK
        int version PK
        int latest_version
        text json_data
    }
    meta_task_def {
        varchar name PK
        text json_data
    }
    workflow {
        varchar workflow_id PK
        varchar correlation_id
        text json_data
    }
    task {
        varchar task_id PK
        text json_data
    }
    workflow_to_task {
        varchar workflow_id PK
        varchar task_id PK
    }
    poll_data {
        varchar queue_name PK
        varchar domain PK
        text json_data
    }
    workflow_index {
        varchar workflow_id PK
        varchar status
        jsonb json_data
    }
    task_index {
        varchar task_id PK
        varchar status
        jsonb json_data
    }
    REDIS_QUEUE {
        string key "prefix.QUEUE.name.shard"
        zset messages
        hash payloads
    }
    REDIS_LOCK {
        string key "namespace.workflowId"
        rlock redisson
    }
    OS_WORKFLOW {
        keyword workflowId
        keyword status
        text input
    }
    OS_TASK {
        keyword taskId
        keyword status
        text input
    }
```
