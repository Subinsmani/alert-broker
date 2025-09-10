# Alert Broker

Alert Broker is a lightweight bridge between **Checkmk** alerts and **ManageEngine ServiceDesk Plus (SDP)**.  
It polls one or more Checkmk sites via Livestatus, maintains a normalized alert table, and automatically creates/updates/closes SDP tickets based on state transitions. A validator daemon ensures the SDP side stays consistent with the database, even across restarts.

> Git: `master` branch — https://gitlab.bridgeconn.com/Subins.Mani/alert-broker.git

---

## Features

- 🔄 **Multi‑site Checkmk ingestion** (RAW/CEE-safe Livestatus over TCP).
- 🗃️ **Normalized DB** with deduplication key `site_id:host:service`.
- 🎫 **SDP ticket lifecycle**:
  - Create/update based on Impact/Urgency (priority derived by SDP matrix).
  - Auto-close on **OK/RECOVERY** (DB first, then SDP if no technician assigned).
  - Mirrors SDP ID into `alerts.ticket_id`.
- 🧠 **Validator** with idempotent logic & DB-first consistency.
- 🧰 **Maintenance tool** to resolve any “DB closed but SDP open” backlog.
- 🐳 **Docker Compose** stack (API, Poller, Validator, MariaDB, Redis).
- 🔧 **Environment‑only configuration** (no credentials in compose).

---

## Architecture

```
Checkmk (Livestatus) ──> Poller ──┐
                                  ├──> MariaDB (alerts, incidents, history)
                         API <────┘
                                  └──> Validator ──> ServiceDesk Plus (SDP API)
```

- **Poller** (`app.ingestion.checkmk_poll`): collects hosts & services, writes/updates `alerts` and appends `alerts_history`.
- **Validator** (`app.workers.validator_runner` → `sdp_validator.validate_alert_against_sdp`): maps alert → SDP payload, creates/updates or closes tickets. On recovery it **closes DB first**, then **attempts SDP close** if no technician is assigned.
- **API** (`app.api.main`): health, debugging helpers (e.g., `/integrations/sdp/health`).

---

## Prerequisites

- Docker & Docker Compose v2+
- Network access from the **poller** container to each Checkmk Livestatus TCP endpoint
- SDP API access:
  - **On‑Prem**: Technician `authtoken` (+ optional `PORTALID`)
  - **Cloud**: OAuth2 (client id/secret + refresh token)

---

## Quick Start

1. **Clone**
   ```bash
   git clone https://gitlab.bridgeconn.com/Subins.Mani/alert-broker.git
   cd alert-broker
   ```

2. **Configure environment**
   - Copy the sample and edit values:
     ```bash
     cp .env.example .env
     # edit .env with your hosts, tokens, site codes, etc.
     ```

3. **Bring up the stack**
   ```bash
   docker compose up -d
   ```

4. **Check health**
   ```bash
   curl -s http://localhost:8080/integrations/sdp/health | jq .
   ```

If MariaDB is slow to become healthy, the API/poller/validator containers will wait for the `db` healthcheck to pass.

---

## Configuration

All configuration lives in `.env` (never commit secrets). See `.env.example` for full keys.

### Database (app connection)
```
DB_HOST=db
DB_USER=APP_USER
DB_PASSWORD=APP_PASSWORD
DB_NAME=APP_DB
```

### MariaDB container (compose)
```
MARIADB_DATABASE=APP_DB
MARIADB_USER=APP_USER
MARIADB_PASSWORD=APP_PASSWORD
MARIADB_ROOT_PASSWORD=ROOT_PASSWORD
```

### Redis
```
REDIS_HOST=redis
REDIS_PORT=6379
```

### Checkmk (multi-site)
```
CKMK_SITE_IDS=DWK,GER

CKMK_DWK_LIVESTATUS_HOST=10.0.0.10
CKMK_DWK_LIVESTATUS_PORT=6557
CKMK_DWK_NAME=DWK
CKMK_DWK_URL=http://dwkmonitor.example.com/monitoring
# Optional per-site blacklists:
#CKMK_DWK_BLACKLIST_CONTAINS=tmp,bench
#CKMK_DWK_BLACKLIST_HOSTS=host-a,host-b

CKMK_GER_LIVESTATUS_HOST=10.0.0.20
CKMK_GER_LIVESTATUS_PORT=6557
CKMK_GER_NAME=GER
CKMK_GER_URL=http://monitor.example.com/monitoring
#CKMK_GER_BLACKLIST_CONTAINS=LAB,TEST
#CKMK_GER_BLACKLIST_HOSTS=old-router,unused-db

# Global optional blacklists:
#CKMK_BLACKLIST_CONTAINS=lab,backup,test
#CKMK_BLACKLIST_HOSTS=legacy-db

CKMK_POLL_INTERVAL_SEC=20
```

### ServiceDesk Plus (SDP)
```
# onprem | cloud
SDP_MODE=onprem
SDP_BASE_URL=https://helpdesk.example.com
SDP_PORTAL_ID=1

# On-Prem auth:
SDP_AUTHTOKEN=CHANGE_ME

# OR Cloud OAuth2:
#SDP_OAUTH_CLIENT_ID=...
#SDP_OAUTH_CLIENT_SECRET=...
#SDP_OAUTH_REFRESH_TOKEN=...
#SDP_OAUTH_TOKEN_URL=https://accounts.zoho.com/oauth/v2/token

# Resolution status preference
SDP_STATUS_RESOLVED_ID=000
# Or by name (broker will resolve the id if provided):
#SDP_STATUS_RESOLVED_NAME=Alert Auto Cleared

# Requester identity (one of)
SDP_REQUESTER_ID=000
#SDP_REQUESTER_EMAIL=alerts@example.com

# Template & mode (defaults used in code: 301)
SDP_TEMPLATE_ID=301
```

### Worker tuning (optional)
```
VALIDATOR_INTERVAL_SEC=10
VALIDATOR_BATCH=400
```

---

## Running Services

- **API**: `uvicorn app.api.main:app`
  - Health endpoint: `GET /integrations/sdp/health`
- **Poller**: `python -m app.ingestion.checkmk_poll`
- **Validator**: `python -m app.workers.validator_runner`

Logs:
```bash
docker compose logs -f api
docker compose logs -f poller
docker compose logs -f validator
```

---

## Database Schema (overview)

- `sites(id, name, url, livestatus_host, livestatus_port, ...)`
- `alerts(id, site_id, host_name, service_desc, dedup_key, checkmk_state, plugin_output, first_seen, last_seen, last_state_change, occurrence_count, ticket_id, ...)`
- `alerts_history(site_id, host_name, service_desc, dedup_key, state, event_time, ack, downtime, ticket_id, ...)`
- `incidents(id, alert_id, sdp_request_id, ticket_id, status/status_name, impact_id, urgency_id, priority_id, opened_at, closed_at, dedup_key, ...)`

The deduplication key is `site_id:host_name:(service_desc or "_HOST_")`.

---

## SDP Mapping Notes

- **Template**: 301 (`CheckMK Alert`)
- **Category**: Alerts (23)
- **Service Category**: Servers (10)
- **Subcategory**: determined by `pick_subcategory_id(service_desc)` mapping, e.g.:
  - `CPU` → 301
  - `Memory` → 306
  - `Disk` → 307
  - `Service` → 308
  - `Network` → 309
  - `Uptime` → 310
  - `System Down` → 311
  - `Host Unreachable` → 312
  - `SSL Certificate` → 313
  - `Connectivity` → 314
- **Impact/Urgency** derive from state text (priority is NOT sent, SDP matrix sets it).
- **Custom Fields**:
  - `udf_sline_3548` ← HOST (string)

> Do not send `priority` to SDP; it is computed from Impact+Urgency by the SDP Priority Matrix.

---

## Recovery Semantics

- On **OK/RECOVERY**:
  1. Validator closes the **DB incident first** (idempotent).
  2. If an SDP ticket exists **and no technician is assigned**, it sets SDP status to the configured “resolved” status, with `status_change_comments` and a resolution note.
  3. If a technician is assigned, the broker leaves SDP open (human owns it) but DB is already closed.

- Consistency tool for backlog:
  ```bash
  docker compose run --rm \
    -e FORCE_CLOSE=0 \
    api bash -lc "pip install -r src/requirements.txt && python -m app.tools.close_sdp_for_closed_incidents"
  ```
  - `FORCE_CLOSE=1` → close on SDP **even if a technician is assigned** (use with caution).

---

## Useful cURL Examples

- **Close a specific SDP ticket by name (multipart mode with comments + resolution):**
  ```bash
  curl -s -X PUT \
    -H "Accept: application/vnd.manageengine.sdp.v3+json" \
    -H "authtoken: $SDP_AUTHTOKEN" \
    -H "PORTALID: $SDP_PORTAL_ID" \
    -F 'input_data={
      "request": {
        "status": { "name": "Alert Auto Cleared" },
        "resolution": { "content": "Auto-closed by Alert Broker (recovery)." },
        "status_change_comments": "Auto-closed by Alert Broker (recovery)."
      }
    }' \
    "$SDP_BASE_URL/api/v3/requests/998"
  ```

- **Health check**
  ```bash
  curl -s http://localhost:8080/integrations/sdp/health | jq .
  ```

---

## Troubleshooting

- **DB connection refused**: ensure `db` container is healthy and ports are not blocked (`docker compose ps`, `docker compose logs db`).
- **“Extra key found in JSON”** from SDP:
  - Custom fields must be nested under `request` or in `udf_fields` depending on your template. In this project the code uses `request[udf_sline_3548]` as per your template; if your SDP expects `udf_fields: { udf_sline_3548: "HOST" }`, adjust `sdp_validator.py` accordingly.
- **Rate limited by SDP**: Validator detects “maximum access limit” and backs off.
- **Multiple incidents per `dedup_key`**: the validator picks the newest/linked one and proceeds idempotently.

---

## Development

- Code style: black/ruff (optional)
- Python: 3.12 (containers use `python:3.12-slim`)
- Run services locally with compose; hot-reload is enabled for API via `--reload`

---

## License

Internal use. © Bridgeconn.
