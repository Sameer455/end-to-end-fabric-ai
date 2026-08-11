# AI-Orchestrated Fabric Pipeline (Prototype)

A prompt-to-pipeline prototype: scan a Microsoft Fabric Lakehouse, describe an ETL job in plain Markdown, and get a validated PySpark notebook generated for you. Built to run entirely on free/local tooling (Ollama) plus your existing Fabric account.

## Pipeline stages

```
Fabric Lakehouse
    │
    ▼
discovery/        scan schema + profile data  -->  output/source-profile.md
    │
    ▼
specs/            you write pipeline.md describing the ETL intent
    │
    ▼
generation/        LLM turns spec + profile into a structured JSON plan
    │                 -->  output/etl_plan.json
    ▼
validation/        rules engine checks the plan before anything runs
    │
    ▼
generation/         LLM turns the validated plan into a PySpark notebook
    │                 -->  output/generated_notebook.py
    ▼
(you)               manually review, then import into Fabric and run
```

## Setup

```bash
python -m venv .venv
source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -r requirements.txt
cp .env.example .env         # then fill in your Fabric service principal details
```

If using the local/free LLM path: install Ollama (https://ollama.com), then:
```bash
ollama pull qwen2.5:7b-instruct
ollama pull qwen2.5-coder:7b
```

## Status

- [x] Step 1 — Repo scaffold
- [ ] Step 2 — Fabric authentication + connection test
- [ ] Step 3 — Lakehouse schema scanner
- [ ] Step 4 — pipeline.md spec format
- [ ] Step 5 — LLM plan generator
- [ ] Step 6 — Validator
- [ ] Step 7 — Fabric artifact generator
- [ ] Step 8 — End-to-end wiring

## Directory guide

- `discovery/` — Fabric auth + schema/data profiling scripts
- `generation/` — LLM calls that turn specs into plans, and plans into code
- `validation/` — rules engine that gates generation before anything touches Fabric
- `specs/` — your `pipeline.md` ETL descriptions live here
- `output/` — everything generated lands here (gitignored except `.gitkeep`)
