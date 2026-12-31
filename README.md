# Foundry Vantage — Rights Explorer and Natural-Language Query

Foundry Vantage is a Streamlit prototype for exploring a **locally generated,
synthetic media-rights dataset**. It combines rights, title, deal, work-order,
and vendor dashboards with a natural-language-to-SQL query experience.

The app is a demo, not a connector to a production rights-management system.
It creates and seeds a local SQLite database when it starts; the sample
records should not be treated as real business data.

## Features

- Rights, title, Do-Not-Air, sales-deal, deal, vendor, work-order, gap-analysis,
  regional comparison, alert, and title 360° views.
- Chat / Query translates questions into SQL using deterministic rules and,
  when enabled, a local Ollama model. The generated SQL is validated before
  execution; database query execution is restricted to read-only statements.
- Editable query chips expose recognized regions, platforms, titles, dates,
  statuses, and other filters.
- Custom dashboards, saved alerts, query history, and feedback are stored in
  SQLite.
- The Distribution Semantic Layer page is a proof of concept: it displays
  sample/mock data and generated SQL, not a live distribution warehouse.

## Architecture

```text
app.py
  ├── Streamlit navigation, dashboards, query UI, and session state
  ├── utils/query_pipeline.py     rule parsing, optional Ollama intent parsing,
  │                               SQL generation and validation
  ├── utils/query_chips_ui.py     editable intent/filter chips
  └── utils/database.py           SQLite schema, synthetic seeding, and
                                  read-only query execution
```

`utils/semantic_layer.py` holds the metric/dimension contracts used by the
Distribution POC. `utils/tableau_sync.py` contains optional Tableau publishing
helpers; it requires Tableau credentials and a reachable Tableau Server if
used. The current main app does not require Tableau to start.

## Requirements

- Python 3.10 or newer is recommended.
- Packages listed in [`requirements.txt`](requirements.txt).
- Optional: [Ollama](https://ollama.com) for model-assisted query parsing.
  The app defaults to `llama3.1` at `http://127.0.0.1:11434`; the rule-based
  parser can still process supported requests when Ollama is unavailable.

## Setup and run

```bash
git clone https://github.com/sudeepdbg/report-query-nlp.git
cd report-query-nlp
python -m venv .venv
source .venv/bin/activate       # Windows: .venv\Scripts\activate
python -m pip install --upgrade pip
pip install -r requirements.txt

# Optional, in another terminal:
ollama pull llama3.1
ollama serve

streamlit run app.py
```

Streamlit prints the local URL (usually <http://localhost:8501>). In the
sidebar, enable or disable **Use LLM (Ollama)**. No API key is needed by the
main query pipeline. `utils/llm_handler.py` is a separate helper that expects
a Streamlit `HF_TOKEN` secret; it is not the active Chat / Query pipeline.

## Example questions

Try questions such as:

- “Show me all delayed work orders”
- “List content for MAX Australia”
- “List top vendors”
- “Show active deals”
- “Get in progress work orders”
- “Show not ready content”

Natural-language coverage is domain- and rule-dependent. Inspect the generated
SQL and results rather than assuming an arbitrary question was understood.

## Data and configuration

- `utils/database.py` creates `foundry.db` in the current working directory
  by default. The application initializes the schema and reseeds its main
  demo tables on startup. Do not point it at a database containing data you
  need to preserve.
- Alerts, query logs, feedback, and session records are stored in SQLite.
- Ollama URL and model are constants in `utils/query_pipeline.py`
  (`OLLAMA_URL`, `OLLAMA_MODEL`); there is no documented environment-variable
  configuration for them.
- `utils/schema_index.py` defines a ChromaDB schema index helper. It creates
  its persistent index under `./chroma_db` if called; it is not required by
  the current main page flow.
- Tableau integration reads `TABLEAU_TOKEN_NAME`, `TABLEAU_TOKEN_VALUE`,
  `TABLEAU_SITE_ID`, and `TABLEAU_SERVER_URL` from Streamlit secrets when
  invoked. Keep these credentials out of source control.

## Tests and limitations

There is no automated test suite in this repository at present. The project
uses generated demo data, local SQLite, and (optionally) a local Ollama model;
it does not currently provide a production database connector or guarantees
that natural-language requests map to the intended business
meaning. The app has no authentication or authorization, so keep it on a
trusted network. Review generated SQL and outputs before using them for
decisions.

## Repository layout

```text
app.py
requirements.txt
templates/index.html
utils/
  charting.py
  database.py
  llm_handler.py
  query_chips_ui.py
  query_pipeline.py
  schema_index.py
  semantic_layer.py
  tableau_sync.py
```
