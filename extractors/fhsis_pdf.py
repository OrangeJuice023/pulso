"""Extract morbidity tables from DOH FHSIS annual report PDFs.

FHSIS layouts drift year to year. Strategy:
  1. pdfplumber table extraction with tolerant settings
  2. header fingerprinting to find the morbidity table (disease x region)
  3. normalize to long format: (report_year, region, disease, case_count)
  4. write Parquet to the canonical store (raw/ zone)

Anything that fails validation lands in quarantine/ with a reason column —
never silently dropped. The copilot reads quarantine to write its diagnosis.
"""
from __future__ import annotations

import re
from pathlib import Path

import pandas as pd
import pdfplumber

RAW_DIR = Path("/opt/pulso/data/raw")
QUARANTINE_DIR = Path("/opt/pulso/data/quarantine")
PDF_DIR = Path("/opt/pulso/data/pdfs")

REGION_PATTERN = re.compile(r"(NCR|CAR|BARMM|Region\s+[IVX]+-?[AB]?)", re.IGNORECASE)

# Column-header words that fingerprint the morbidity table across layout drift.
MORBIDITY_HEADER_HINTS = {"disease", "cause", "morbidity", "cases", "rate"}


def _looks_like_morbidity_table(table: list[list]) -> bool:
    if not table or not table[0]:
        return False
    header = " ".join(str(c or "").lower() for c in table[0])
    return sum(hint in header for hint in MORBIDITY_HEADER_HINTS) >= 2


def _to_long(df: pd.DataFrame, report_year: int) -> pd.DataFrame:
    df = df.rename(columns=lambda c: str(c).strip().lower())
    disease_col = next((c for c in df.columns if "disease" in c or "cause" in c), df.columns[0])
    long_df = df.melt(id_vars=[disease_col], var_name="region", value_name="case_count")
    long_df = long_df.rename(columns={disease_col: "disease"})
    long_df["region"] = long_df["region"].str.extract(REGION_PATTERN, expand=False)
    long_df["case_count"] = pd.to_numeric(
        long_df["case_count"].astype(str).str.replace(",", ""), errors="coerce"
    )
    long_df["report_year"] = report_year
    return long_df


def extract_fhsis_for_date(ds: str) -> dict:
    """Airflow entrypoint. `ds` is the logical date (YYYY-MM-DD)."""
    year = int(ds[:4])
    pdf_paths = sorted(PDF_DIR.glob(f"fhsis_{year}*.pdf"))
    if not pdf_paths:
        return {"year": year, "status": "no_source_pdf", "rows": 0}

    frames = []
    for pdf_path in pdf_paths:
        with pdfplumber.open(pdf_path) as pdf:
            for page in pdf.pages:
                for table in page.extract_tables():
                    if _looks_like_morbidity_table(table):
                        df = pd.DataFrame(table[1:], columns=table[0])
                        frames.append(_to_long(df, year))

    if not frames:
        return {"year": year, "status": "no_table_matched", "rows": 0}

    result = pd.concat(frames, ignore_index=True)
    valid = result.dropna(subset=["region", "case_count"])
    rejected = result[~result.index.isin(valid.index)].assign(reject_reason="null region or count")

    RAW_DIR.mkdir(parents=True, exist_ok=True)
    QUARANTINE_DIR.mkdir(parents=True, exist_ok=True)
    valid.to_parquet(RAW_DIR / f"morbidity_{year}.parquet", index=False)
    if not rejected.empty:
        rejected.to_parquet(QUARANTINE_DIR / f"morbidity_{year}.parquet", index=False)

    return {"year": year, "status": "ok", "rows": len(valid), "quarantined": len(rejected)}
