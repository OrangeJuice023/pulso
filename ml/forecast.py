"""Dengue case forecasting per region, tracked in MLflow.

Model: SARIMAX (statsmodels) on annual case counts per region.
Deliberately simple — the point is the MLOps loop: every run logs params,
metrics (MAPE on a holdout year), and the model artifact to MLflow, and the
dashboard reads only from the registered 'production' alias.
"""
from __future__ import annotations

import duckdb
import mlflow
import pandas as pd
from statsmodels.tsa.statespace.sarimax import SARIMAX

DB_PATH = "/opt/pulso/data/pulso.duckdb"
MLFLOW_URI = "http://localhost:5000"
TARGET_DISEASE = "dengue"


def _series_by_region() -> dict[str, pd.Series]:
    con = duckdb.connect(DB_PATH, read_only=True)
    df = con.execute(
        """
        SELECT region, report_year, sum(case_count) AS cases
        FROM raw.morbidity
        WHERE lower(disease) LIKE ?
        GROUP BY 1, 2 ORDER BY 1, 2
        """,
        [f"%{TARGET_DISEASE}%"],
    ).df()
    con.close()
    return {
        region: grp.set_index("report_year")["cases"]
        for region, grp in df.groupby("region")
        if len(grp) >= 5  # need enough history to hold one year out
    }


def train_and_log(ds: str) -> dict:
    mlflow.set_tracking_uri(MLFLOW_URI)
    mlflow.set_experiment("pulso-dengue-forecast")
    trained = 0

    for region, series in _series_by_region().items():
        train, holdout = series.iloc[:-1], series.iloc[-1]
        with mlflow.start_run(run_name=f"{region}-{ds}"):
            model = SARIMAX(train, order=(1, 1, 1)).fit(disp=False)
            pred = float(model.forecast(1).iloc[0])
            mape = abs(pred - holdout) / max(holdout, 1)
            mlflow.log_params({"region": region, "order": "1,1,1", "n_train": len(train)})
            mlflow.log_metrics({"holdout_mape": mape, "forecast_next": pred})
            mlflow.statsmodels.log_model(model, name="model")
            trained += 1

    return {"status": "ok", "models_trained": trained}
