import os
from pathlib import Path

import pandas as pd
import snowflake.connector
import yfinance as yf


SYMBOL = "AAPL"
START_DATE = os.getenv("START_DATE", "2010-07-01")
END_DATE = os.getenv("END_DATE", "2026-10-01")

PROJECT_ROOT = Path(__file__).resolve().parents[1]
RAW_DIR = PROJECT_ROOT / "data" / "raw"
OUTPUT_CSV_PATH = os.getenv("OUTPUT_CSV_PATH")

YAHOO_COLUMNS = {
    "Open": "OPEN",
    "High": "HIGH",
    "Low": "LOW",
    "Close": "CLOSE",
    "Adj Close": "ADJ_CLOSE",
    "Volume": "VOLUME",
}

RAW_SCHEMA_ADDITIONS = (
    ("OPEN", "FLOAT"),
    ("HIGH", "FLOAT"),
    ("LOW", "FLOAT"),
    ("ADJ_CLOSE", "FLOAT"),
    ("VOLUME", "NUMBER(38,0)"),
)


def extract_data():
    """Descarga los precios diarios y el volumen de Yahoo Finance."""

    print(f"Iniciando descarga de datos para {SYMBOL}...")

    data = yf.download(
        SYMBOL,
        start=START_DATE,
        end=END_DATE,
        auto_adjust=False,
        progress=False,
        multi_level_index=False,
    )

    if data.empty:
        raise ValueError("Yahoo Finance no devolvió datos.")

    missing_columns = sorted(set(YAHOO_COLUMNS) - set(data.columns))
    if missing_columns:
        raise ValueError(
            f"Yahoo Finance no devolvió estas columnas: {missing_columns}"
        )

    result = (
        data.loc[:, list(YAHOO_COLUMNS)]
        .rename(columns=YAHOO_COLUMNS)
        .dropna(subset=["CLOSE"])
        .sort_index()
        .rename_axis("DATE")
        .reset_index()
    )

    if result.empty:
        raise ValueError("Yahoo Finance no devolvió registros con precio de cierre.")

    if result["DATE"].duplicated().any():
        raise ValueError(f"Yahoo Finance devolvió fechas duplicadas para {SYMBOL}.")

    result["SYMBOL"] = SYMBOL
    result["SOURCE"] = "Yahoo Finance"

    print(f"Registros descargados: {len(result)}")

    return result


def save_raw_csv(data):
    """Guarda los datos extraídos como archivo CSV."""

    if OUTPUT_CSV_PATH:
        output_path = Path(OUTPUT_CSV_PATH)
    else:
        output_path = RAW_DIR / "aapl_daily.csv"

    output_path.parent.mkdir(parents=True, exist_ok=True)
    data.to_csv(output_path, index=False)

    print(f"Archivo CSV guardado en: {output_path}")


def load_to_snowflake(data):
    """Carga los registros en RAW utilizando staging y MERGE."""

    print("Conectando con Snowflake...")

    conn = snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        user=os.environ["SNOWFLAKE_USER"],
        password=os.environ["SNOWFLAKE_PASSWORD"],
        role=os.environ["SNOWFLAKE_ROLE"],
        warehouse=os.environ["SNOWFLAKE_WAREHOUSE"],
        database=os.environ["SNOWFLAKE_DATABASE"],
        schema=os.environ["SNOWFLAKE_SCHEMA"],
    )

    cursor = conn.cursor()

    try:
        # Crear la tabla en una instalación nueva.
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS PSET2_DB.RAW.AAPL_DAILY (
                SYMBOL VARCHAR(10),
                DATE DATE,
                CLOSE FLOAT,
                SOURCE VARCHAR(100),
                INGESTED_AT TIMESTAMP_NTZ(9),
                OPEN FLOAT,
                HIGH FLOAT,
                LOW FLOAT,
                ADJ_CLOSE FLOAT,
                VOLUME NUMBER(38,0)
            )
        """)

        # Agregar las columnas a las instalaciones que usaban solo CLOSE.
        for column, data_type in RAW_SCHEMA_ADDITIONS:
            cursor.execute(
                "ALTER TABLE PSET2_DB.RAW.AAPL_DAILY "
                f"ADD COLUMN IF NOT EXISTS {column} {data_type}"
            )

        cursor.execute("""
            CREATE OR REPLACE TEMPORARY TABLE AAPL_DAILY_STAGE
            LIKE PSET2_DB.RAW.AAPL_DAILY
        """)

        rows = [
            (
                row.SYMBOL,
                pd.Timestamp(row.DATE).date(),
                float(row.CLOSE),
                row.SOURCE,
                None if pd.isna(row.OPEN) else float(row.OPEN),
                None if pd.isna(row.HIGH) else float(row.HIGH),
                None if pd.isna(row.LOW) else float(row.LOW),
                None if pd.isna(row.ADJ_CLOSE) else float(row.ADJ_CLOSE),
                None if pd.isna(row.VOLUME) else int(row.VOLUME),
            )
            for row in data.itertuples(index=False)
        ]

        cursor.executemany("""
            INSERT INTO AAPL_DAILY_STAGE (
                SYMBOL, DATE, CLOSE, SOURCE,
                OPEN, HIGH, LOW, ADJ_CLOSE, VOLUME, INGESTED_AT
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, CURRENT_TIMESTAMP())
        """, rows)

        print(f"Registros cargados en staging: {len(rows)}")

        cursor.execute("""
            MERGE INTO PSET2_DB.RAW.AAPL_DAILY AS target
            USING AAPL_DAILY_STAGE AS source
                ON target.SYMBOL = source.SYMBOL
                AND target.DATE = source.DATE

            WHEN MATCHED THEN UPDATE SET
                target.CLOSE = source.CLOSE,
                target.SOURCE = source.SOURCE,
                target.OPEN = source.OPEN,
                target.HIGH = source.HIGH,
                target.LOW = source.LOW,
                target.ADJ_CLOSE = source.ADJ_CLOSE,
                target.VOLUME = source.VOLUME,
                target.INGESTED_AT = source.INGESTED_AT

            WHEN NOT MATCHED THEN INSERT (
                SYMBOL, DATE, CLOSE, SOURCE,
                OPEN, HIGH, LOW, ADJ_CLOSE, VOLUME, INGESTED_AT
            )
            VALUES (
                source.SYMBOL, source.DATE, source.CLOSE, source.SOURCE,
                source.OPEN, source.HIGH, source.LOW, source.ADJ_CLOSE,
                source.VOLUME, source.INGESTED_AT
            )
        """)

        conn.commit()
        print("MERGE ejecutado correctamente.")

        cursor.execute("SELECT COUNT(*) FROM PSET2_DB.RAW.AAPL_DAILY")
        total = cursor.fetchone()[0]

        print(f"Total de registros en Snowflake RAW: {total}")

    finally:
        cursor.close()
        conn.close()


def main():
    data = extract_data()
    save_raw_csv(data)
    load_to_snowflake(data)

    print("Proceso de ingesta finalizado correctamente.")


if __name__ == "__main__":
    main()