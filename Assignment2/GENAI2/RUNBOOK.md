# HungryHop Capstone — Runbook (R1–R15)

Everything needed to rebuild the system from scratch, and to deploy it to dev and prod.
All paths are relative to this bundle root: `/Workspace/Users/sakshijain7945@gmail.com/cyntexa/Assignment2/GENAI2`.

## 0. Prerequisites

- A Databricks workspace with Unity Catalog enabled, and a user that is metastore admin (or has `CREATE CATALOG` on the metastore) and can create compute.
- Databricks CLI v2 on your machine (all `bundle`/`apps` commands below run against the workspace host configured in `databricks.yml`).
- The bundle root must stay inside the Git folder (`cyntexa/Assignment2/GENAI2`) — the bundle deploys from Git.

## 1. Catalog and schemas (R1)

Run `src/bronze/setup` once per environment. It creates:

- catalog `hop` (dev) — in prod the bundle variable points at its own catalog `hop_prod` (create it first: `CREATE CATALOG hop_prod;`)
- schemas `raw`, `gold`, `genai` (and the silver schema used by the pipeline)

## 2. Raw layer (R2)

Run `src/bronze/ingestion`. It lands the CSV sources into `<catalog>.raw` as Delta tables (orders, order_items, restaurants, riders, customers, support_tickets, sops).

## 3. Silver pipeline (R3–R4)

`src/hop_order_silver` is the Lakeflow Spark Declarative Pipeline (`from pyspark import pipelines as dp`): cleaned/typed orders with delivery KPIs. Deploy/start it from the Pipelines editor, or via `bundle deploy` once its resource YAML is added to `resources/` (see §8).

## 4. Gold + governance (R5–R7)

- Run `src/gold`: joins into `hop.gold.orders_enriched` (the table the agent's `get_order_status` tool reads).
- Run `src/governance`: grants/lineage/tags for the layers.

## 5. Analytics + dashboard (R8–R9)

- Run `src/analytics` (delivery-time by class, Simpson's-paradox analysis; memo in `evidence/r9_insight_memo.md`).
- The dashboard file is `dashboards/HungryHop Ops.lvdash.json` (screenshot in `evidence/screenshots/`).

## 6. GenAI layer (R10–R14) — `src/genai`

Run the notebook top-to-bottom on serverless:

1. `hop.genai.sop_chunks` — the SOP binder, one chunk per `##` section.
2. `hop.genai.sop_chunks_idx` — Delta Sync vector index on the `vector_db` endpoint (gte-large-en).
3. `hop.genai.ticket_classified` — ai_classify over raw tickets.
4. RAG chain + eval (`evidence/r11_eval.json`).
5. R12: `hop.genai.decide_compensation` (UC SQL rule function) + ai_query decisions over tickets.
6. R13: UC tools `hop.genai.get_order_status` + `hop.genai.search_sop`, plain-code guardrails, traced tool-calling agent (`evidence/genai_agent_traces`).
7. R14: supervisor multi-agent for ORD-50003; every attempt kept in `hop.genai.r14_attempts`.

Note: the two UC functions and the guardrail regexes are mirrored in the app (§7); if you change them here, change them there too.

## 7. Support chat app (R15)

Source: `src/support_chat/` (Flask; `app.py`, `app.yaml`, `requirements.txt`). Deployed by the bundle as resource `support_chat` (`resources/support_chat.app.yml`), dev name `hop-support-<your-name>`, prod name `hungryhop-support-prod`.

```bash
cd <bundle root>
databricks bundle validate --strict --target dev
databricks bundle deploy --target dev          # creates/updates the app
databricks apps start hop-support-sakshijain7945 --timeout 20m   # first deploy only
databricks apps get hop-support-sakshijain7945 --output JSON     # wait for app_status RUNNING
```

Then grant the app's service principal its minimum permissions (the SP id is in `apps get` output, `service_principal_client_id`):

```sql
GRANT USE CATALOG ON CATALOG hop TO `<sp>`;
GRANT USE SCHEMA ON SCHEMA hop.genai TO `<sp>`;
GRANT SELECT ON TABLE hop.genai.sop_chunks TO `<sp>`;
GRANT EXECUTE ON FUNCTION hop.genai.get_order_status TO `<sp>`;
GRANT EXECUTE ON FUNCTION hop.genai.search_sop TO `<sp>`;
GRANT CAN USE ON WAREHOUSE `4e4bc8a9e7c020b2` TO `<sp>`;
```

Note: warehouse grants are not parsed by Spark SQL — apply the `CAN USE` one through the permissions API instead:
`PATCH /api/2.0/permissions/sql/warehouses/<warehouse-id>` with `{"access_control_list":[{"service_principal_name":"<sp>","permission_level":"CAN_USE"}]}`.

Open the app `url` from `apps get` in a browser (app front doors authorize browser sessions, not header tokens) and try: a PII probe (blocked), an off-topic probe (blocked), an order-id question (facts from `get_order_status`), a policy question (cites SOP chunk ids from `search_sop`).

## 8. Deploying to prod

- Create the prod catalog: `CREATE CATALOG hop_prod;`
- Change `DATABRICKS_CATALOG` in `src/support_chat/app.yaml` to `hop_prod` (app env lives in app.yaml, not the bundle config).
- Run steps 1–6 against `hop_prod` (the notebooks/pipeline take the catalog as their working catalog), then:

```bash
databricks bundle validate --strict --target prod
databricks bundle deploy --target prod
```

Prod reuses the same bundle sources, its own catalog `hop_prod`, and a stable app name — the whole system therefore deploys identically in both environments.
