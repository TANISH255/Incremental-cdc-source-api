# Incremental source API

A small FastAPI app that behaves like a production source system for your Databricks pipeline.

- It starts with **30 of the 50 rows** (`seed/seed_initial_30.csv`).
- You release the remaining rows by uploading a CSV in the web console.
- Your pipeline pulls **only what is new or changed** using a watermark (`since_seq`).

## Run locally

```bash
pip install -r requirements-docker.txt
API_KEY=my-secret uvicorn app.main:app --reload
```

- Console UI: http://localhost:8000/ (enter the API key and press Connect)
- Swagger docs: http://localhost:8000/docs

If you don't set `API_KEY`, it defaults to `dev-key-change-me`.

Docker:

```bash
docker build -t party-api .
docker run --env-file .env -p 8000:8000 -v party_data:/app/data party-api
```

Put `API_KEY=your-secret-key` in `.env`. Docker passes it to the container at run time; the key is not copied into the image.

## Run on Cloudflare Workers with D1

The Cloudflare Worker uses `src/entry.py` and the D1 database configured in `wrangler.toml`. Install [uv](https://docs.astral.sh/uv/) and Node.js, then create a local `.dev.vars` file:

```dotenv
API_KEY=your-local-development-key
```

Run the Worker locally with the Python Workers toolchain:

```bash
uv run pywrangler dev
```

The first database-backed request seeds the initial 30 records. The migration `0001_init_schema.sql` was already applied remotely as an empty migration, so apply the new schema migration with:

```bash
npx wrangler d1 migrations apply party-altname-db --remote
```

Set the production API key as a Worker secret, then deploy:

```bash
npx wrangler secret put API_KEY
uv run pywrangler deploy
```

Do not put the production key in `wrangler.toml` or commit `.dev.vars`.

## Try the incremental flow

1. Open the console. 30 rows are released (`api_seq` 1 to 30).
2. Upload `samples/remaining_20.csv`. 20 rows are inserted (`api_seq` 31 to 50).
3. Click **Simulate updates**. A few existing rows change and get new `api_seq` values (51 and up). Some become soft deletes (`is_deleted_flag = Y`), which gives you real UPDATEs to MERGE.
4. Upload `samples/full_50.csv` again. Everything comes back as `unchanged`, so nothing is re-released. This shows the checksum-based idempotency.
5. **Reset** reloads the initial 30 rows, so you can re-run the whole exercise.

`client_example.py` is a stdlib-only consumer that keeps a watermark file. It shows the loop your Databricks job will run.

## Pull API (what Databricks calls)

`GET /api/v1/party-alternate-names?since_seq=0&limit=100`, with header `X-API-Key: <key>`.
Optional header: `X-Client-Name: databricks_bronze_job`, which is recorded in the pull log.

```json
{
  "data": [ { "...18 source columns...", "api_seq": 1, "api_row_checksum": "...", "api_ingested_at": "...", "api_batch_id": "...", "api_change_type": "INSERT" } ],
  "count": 100, "since_seq": 0, "next_since_seq": 100, "has_more": true, "max_seq_available": 130, "as_of": "..."
}
```

Loop until `has_more` is false, then save `next_since_seq` as your new watermark. Only save it after the rows are safely written.

| Field | Purpose |
|---|---|
| `api_seq` | Monotonic change sequence. Use it as the watermark. It increases on every insert or update. |
| `api_row_checksum` | SHA-256 over all 18 source columns, computed by the API. Use it to detect changes in your MERGE (`WHEN MATCHED AND t.checksum <> s.checksum`). |
| `api_batch_id` | Ties each row to an ingest batch. Use it for lineage and audit logging. |
| `api_change_type` | `INSERT` or `UPDATE`. |
| `edf_record_hash_key` | The original hash from your CSV, passed through untouched. |

Other endpoints:

- `GET /api/v1/status`
- `GET /health` (no key needed)
- Admin endpoints under `/api/v1/admin/*` (upload, simulate-updates, reset, records, batches, request-log)

The ingest batches and the pull log are stored in the API's own database and shown in the console. They are the "source side" audit trail to compare against your pipeline's logs.

## Suggested Databricks design

- **Bronze**: a notebook or job calls the API with `requests`, loops pages, and appends the raw JSON rows to a Delta table. It adds `_ingested_at`, `_run_id` and `_source_batch_id`. Keep the watermark in a small control table (`pipeline_watermark`: source, last_seq, run_id, status, updated_at). Advance it only after the Bronze write succeeds.
- **Silver**: `MERGE INTO silver.party_alternate_name t USING (latest row per alternate_name_id from this batch) s ON t.alternate_name_id = s.alternate_name_id`. Update when matched and the checksums differ. Insert when not matched. Treat `is_deleted_flag = 'Y'` as a soft delete.
- **Logging**: write one row per run to a `pipeline_run_log` table with rows pulled, inserted, updated, skipped, duration and status.
- Keep the API key in a Databricks secret scope, not in the notebook.

## Deploying to AWS

The API is stateless apart from one SQLite file, so the options are:

- **EC2 + Docker with an EBS volume**: simplest, and data survives restarts. Open port 8000 (or put nginx/ALB in front) and restrict the security group.
- **ECS Fargate or App Runner**: easy to deploy, but the container disk is ephemeral. Every redeploy resets to the 30-row seed. Mount EFS at `/app/data`, or move the storage to RDS/Postgres if you want it to persist.
- Databricks must be able to reach the URL. A public HTTPS endpoint with the API key is fine for practice. For anything more serious, use HTTPS only and keep the key in Secrets Manager.
- For local-only testing against Databricks, a tunnel such as ngrok or cloudflared also works.

## Data notes (useful for practice)

- 4 rows have a 33-character `EDF Record Hash Key` where the rest have 32 (PAN00025, PAN00026, PAN00027 and PAN00028). The API passes them through unchanged. It's a good DQ check for your Silver layer.
- 3 rows are soft deleted. PAN00008 and PAN00028 are in the first 30. PAN00043 is in the last 20.
- `Effective End Date = 9999-12-31 23:59:59` is the "open ended" sentinel (42 rows).
- `Middle Name` is blank on 16 rows. The API returns these as `null`.
- The API's `api_row_checksum` is separate from the source's `edf_record_hash_key`. The source hash comes from your upstream system, and the API checksum is how you detect change.
