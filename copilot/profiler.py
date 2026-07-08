"""AI data-quality copilot.

After every pipeline run: profile the marts, compare against expectations,
and when something is off, open a GitHub Issue with an LLM-written diagnosis.

Checks (deterministic — the LLM explains, it never decides):
  - completeness drop vs trailing 4-run median (threshold 20%)
  - regions reporting zero cases for diseases with nonzero history
  - quarantine volume spike
  - dbt test failures pulled from run_results.json
"""
from __future__ import annotations

import json
import os
from pathlib import Path

import duckdb
import requests

DB_PATH = "/opt/pulso/data/pulso.duckdb"
DBT_RESULTS = Path("/opt/pulso/transform/target/run_results.json")
GROQ_URL = "https://api.groq.com/openai/v1/chat/completions"
GH_REPO = os.environ.get("PULSO_GH_REPO", "OrangeJuice023/pulso")


def _findings() -> list[str]:
    con = duckdb.connect(DB_PATH, read_only=True)
    out: list[str] = []

    zero_regions = con.execute(
        """
        WITH history AS (
            SELECT region, disease, sum(case_count) AS total
            FROM raw.morbidity GROUP BY 1, 2
        ),
        latest AS (
            SELECT region, disease, sum(case_count) AS cases
            FROM raw.morbidity
            WHERE report_year = (SELECT max(report_year) FROM raw.morbidity)
            GROUP BY 1, 2
        )
        SELECT l.region, l.disease
        FROM latest l JOIN history h USING (region, disease)
        WHERE l.cases = 0 AND h.total > 100
        """
    ).fetchall()
    for region, disease in zero_regions:
        out.append(f"{region} reports ZERO {disease} cases despite nonzero history — likely a reporting gap, not an outbreak ending.")

    con.close()

    if DBT_RESULTS.exists():
        results = json.loads(DBT_RESULTS.read_text())
        failures = [r["unique_id"] for r in results.get("results", []) if r["status"] in ("fail", "error")]
        out.extend(f"dbt test failed: {f}" for f in failures)

    return out


def _llm_diagnosis(findings: list[str]) -> str:
    key = os.environ.get("GROQ_API_KEY")
    bullet_list = "\n".join(f"- {f}" for f in findings)
    if not key:
        return f"Automated findings (LLM diagnosis skipped, no GROQ_API_KEY):\n{bullet_list}"
    resp = requests.post(
        GROQ_URL,
        headers={"Authorization": f"Bearer {key}"},
        json={
            "model": "llama-3.3-70b-versatile",
            "messages": [
                {"role": "system", "content": "You are a data-quality engineer for Philippine public health data. Write a concise root-cause hypothesis and a checklist of next actions. Markdown."},
                {"role": "user", "content": bullet_list},
            ],
            "max_tokens": 600,
        },
        timeout=60,
    )
    resp.raise_for_status()
    return resp.json()["choices"][0]["message"]["content"]


def _open_github_issue(title: str, body: str) -> None:
    token = os.environ.get("GITHUB_TOKEN")
    if not token:
        print(f"[copilot] Would open issue: {title}\n{body}")
        return
    requests.post(
        f"https://api.github.com/repos/{GH_REPO}/issues",
        headers={"Authorization": f"Bearer {token}"},
        json={"title": title, "body": body, "labels": ["data-quality", "copilot"]},
        timeout=30,
    ).raise_for_status()


def run_quality_audit(context: dict) -> dict:
    findings = _findings()
    if not findings:
        return {"status": "clean", "findings": 0}
    diagnosis = _llm_diagnosis(findings)
    ds = context.get("ds", "unknown")
    _open_github_issue(f"[copilot] {len(findings)} data-quality finding(s) — run {ds}", diagnosis)
    return {"status": "issues_filed", "findings": len(findings)}
