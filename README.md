<!-- pixeltable-example-app: 20261204-compost-windrow-turns -->
# Orchestrate an ML pipeline with background jobs and incremental columns in Python

**Short answer:** A compost yard pipeline that runs on a schedule: idempotent probe readings, time zone aware timestamps, a turn decision as a computed column and a rate-limited async forecast lookup. With [Pixeltable](https://pixeltable.com) the data, the derived values (embeddings, model outputs, splits) and the retrieval all live in one Python table definition as incremental computed columns, so new rows are processed automatically and there is no separate vector database or job queue to run; it runs as a plain Python program.

**Replaces:** Airflow or cron + a job queue + notebooks

**Use case:** [pixeltable.com/use-cases/declarative-ai-data-infrastructure](https://pixeltable.com/use-cases/declarative-ai-data-infrastructure)

![compost windrow turns pipeline built with Pixeltable](.github/social-preview.png)

[![Open in GitHub Codespaces](https://github.com/codespaces/badge.svg)](https://codespaces.new/pierrebrunelle/pixeltable-compost-windrow-turns?quickstart=1)
[![Built with Pixeltable](https://img.shields.io/badge/built%20with-Pixeltable-5b4bff)](https://pixeltable.com)
[![PyPI - pixeltable](https://img.shields.io/pypi/v/pixeltable?label=pixeltable)](https://pypi.org/project/pixeltable/)
[![GitHub stars](https://img.shields.io/github/stars/pixeltable/pixeltable?style=social)](https://github.com/pixeltable/pixeltable)
[![License: Apache-2.0](https://img.shields.io/badge/license-Apache--2.0-blue)](LICENSE)

A compost yard logs probe readings (temperature, moisture) for its windrows every 12 hours. readings stores each reading with a time zone aware timestamp; computed columns give the yard-local hour, a turn decision (too hot, too dry or ok), a forecast fetched by an async UDF throttled with a request-rate resource pool, and the next check time. turns logs each turn. run.py plays three scheduled ticks across the daylight saving change: inserts use if_exists='ignore' so a repeated tick adds nothing, batch_update applies a late probe correction by primary key and recomputes only that row, and one tick arrives in UTC like a gateway would send it.

[Pixeltable](https://pixeltable.com) is open-source, Python-native **multimodal AI data infrastructure**: tables, incremental computed columns, UDFs, indexes and serving in one library, running locally or on Pixeltable Cloud.

> ⭐ **Like this example?** Star [pixeltable/pixeltable](https://github.com/pixeltable/pixeltable) on GitHub. It helps other developers find it.

## What this example shows

- **Incremental computed columns** powered by plain Python UDFs (`@pxt.udf`)
- **Importable UDF module**: UDFs live in `udfs.py`; tables and queries live in `app.py` (Pixeltable resolves UDFs by module path)
- **`pixeltable.toml`** declares a local database and a **Pixeltable Cloud** database, so the same code deploys with `pxt db update`



## What's inside

| File | What it is |
|------|------------|
| `.devcontainer/devcontainer.json` | GitHub Codespaces / Dev Container config: Python 3.12, installs `requirements.txt` |
| `.github/social-preview.png` | Social preview image (1280x640) |
| `CITATION.cff` | Citation metadata (authors, license, release date, keywords) |
| `app.py` | Tables declared as Python classes and `@pxt.query` functions |
| `pixeltable.toml` | Project config: the local database plus a Pixeltable Cloud database (sizing, deploy excludes) |
| `run.py` | Part of the compost windrow turns API example built with Pixeltable |
| `udfs.py` | Pixeltable UDFs (`@pxt.udf`) in their own importable module, imported by `app.py` |
| `requirements.txt` / `pyproject.toml` | Dependencies (`pixeltable>=0.7.26`) |

**Tables**

| Table | Stored columns | Computed columns |
|-------|---------|------------------|
| `readings` | `reading_id`, `windrow`, `yard`, `read_at`, `temp_c`, `moisture_pct` | `local_hour`, `reason`, `sky` |
| `turns` | `turn_id`, `windrow`, `turned_at`, `crew` | `logged_at` |

## Run in your browser (GitHub Codespaces)

[![Open in GitHub Codespaces](https://github.com/codespaces/badge.svg)](https://codespaces.new/pierrebrunelle/pixeltable-compost-windrow-turns?quickstart=1)

1. Click **Open in GitHub Codespaces** above (or [this link](https://codespaces.new/pierrebrunelle/pixeltable-compost-windrow-turns?quickstart=1)). The dev container installs Python 3.12 and `pixeltable>=0.7.26` from `requirements.txt`.
2. In the codespace terminal, create the tables, seed them and run the app:

   ```bash
   pxt schema update app.py windrows
   pxt schema update app.py windrows   # create the readings and turns tables
   python run.py                       # play three scheduled ticks and print the turn decisions
   FORECAST_API_RATE_LIMIT=60 python run.py windrows   # throttle the async forecast lookup to 60 requests per minute
   ```


## Quickstart

Requires Python 3.11+ and `pixeltable>=0.7.26`.

```bash
git clone https://github.com/pierrebrunelle/pixeltable-compost-windrow-turns.git
cd pixeltable-compost-windrow-turns
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

# Create the tables in a local catalog directory named `windrows`
pxt schema update app.py windrows

pxt schema update app.py windrows   # create the readings and turns tables
python run.py                       # play three scheduled ticks and print the turn decisions
FORECAST_API_RATE_LIMIT=60 python run.py windrows   # throttle the async forecast lookup to 60 requests per minute
```

## Deploy to Pixeltable Cloud

The same `app.py` runs on [Pixeltable Cloud](https://pixeltable.com). Sign in (or get a free trial database with `pxt new`), point the second database entry in `pixeltable.toml` at your own database, then deploy:

```bash
pxt login                       # or: export PIXELTABLE_API_KEY=<your-api-key>
# edit pixeltable.toml: name = 'pxt://<your-org>:<your-db>'
pxt db update pxt://<your-org>:<your-db>                 # build the image and upload the project
pxt schema update app.py pxt://<your-org>:<your-db>       # create the tables at the database root (no per-app folder)
```

Keep keys in environment variables or `pxt secret set`, never in code.

## Code walkthrough

**1. Business logic is plain Python, in `udfs.py`.** A `@pxt.udf` function can be used as a column expression. Pixeltable records UDFs by module path (`udfs.turn_reason`), so they live in their own importable module rather than inline in the app: the daemon, serving workers and Pixeltable Cloud import it again by that path.

```python
# udfs.py
@pxt.udf
def turn_reason(temp_c: float, moisture_pct: float) -> str:
    """Why a windrow needs turning, or 'ok'."""
    if temp_c > HOT_C:
        return 'too hot'
    if moisture_pct < DRY_PCT:
        return 'too dry'
    return 'ok'
```

**2. Tables are Python classes (`app.py`).** Annotated attributes are stored columns; attributes assigned an expression are **computed columns** (`local_hour`, `reason`, `sky`), evaluated incrementally on every insert or update and recomputed when their inputs change.

```python
# app.py
class Readings(TableModel, name='readings'):
    reading_id = pxt.Column(type=pxt.String, primary_key=True)
    windrow: pxt.String
    yard: pxt.String
    read_at: pxt.Timestamp
    temp_c: pxt.Float
    moisture_pct: pxt.Float
    local_hour = yard_hour(read_at)
    reason = turn_reason(temp_c, moisture_pct)
    sky = forecast(yard, local_hour)
    next_check = read_at + timedelta(hours=12)
```

## FAQ

**How do I orchestrate an ML pipeline with background jobs and incremental columns in Python?**

Clone this repo, `pip install -r requirements.txt`, run `pxt schema update app.py windrows` and run the entry point (see Quickstart).

**What does this replace?**

Airflow or cron + a job queue + notebooks: storage, derived columns, indexes and retrieval are one Pixeltable table.

**Do I need a separate vector database for ml pipeline orchestration?**

No. Embedding indexes are declared on the table and kept up to date incrementally as rows are inserted or updated.

**Does it run locally and in the cloud?**

Yes. The same `app.py` runs against a local Pixeltable database or Pixeltable Cloud via `pixeltable.toml` (see Deploy to Pixeltable Cloud).

## Learn more

- 🌐 Website: https://pixeltable.com
- 📚 Docs: https://docs.pixeltable.com
- 💻 Source: https://github.com/pixeltable/pixeltable (⭐ star it if Pixeltable is useful to you)
- 📦 PyPI: https://pypi.org/project/pixeltable/
- 🎯 Use case: https://pixeltable.com/use-cases/declarative-ai-data-infrastructure
- 🧩 More example apps: https://pierrebrunelle.github.io/awesome-pixeltable-apps/

**[More Pixeltable example apps →](https://pierrebrunelle.github.io/awesome-pixeltable-apps/)**

---

<sub>Built as part of a daily series of Pixeltable example apps · Pixeltable 0.7.26 · Python, incremental computed columns · Licensed under Apache-2.0.</sub>
