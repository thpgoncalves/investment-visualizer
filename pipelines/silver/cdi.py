from __future__ import annotations

import json
import logging
import shutil
import urllib.error
import urllib.parse
import urllib.request
from datetime import date, datetime, timedelta
from pathlib import Path

import pandas as pd
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.dataframe import DataFrame

from pipelines.shared.logging_utils import log_section_separator

logger = logging.getLogger(__name__)

BCB_SGS_CDI_SERIES_ID = 12
BCB_SGS_BASE_URL = (
    f"https://api.bcb.gov.br/dados/serie/bcdata.sgs.{BCB_SGS_CDI_SERIES_ID}/dados"
)
BCB_MAX_WINDOW_DAYS = 1825  # 5 anos por requisição (limite seguro da API SGS/BCB)


def _iter_date_chunks(start_date: date, end_date: date, max_days: int = BCB_MAX_WINDOW_DAYS) -> list[tuple[date, date]]:
    """
    Divide um intervalo de datas em janelas menores compatíveis com o limite da API SGS do Banco Central.

    Parâmetros:
        start_date: Data inicial inclusiva da consulta.
        end_date: Data final inclusiva da consulta.
        max_days: Quantidade máxima de dias corridos por requisição.

    Retorna:
        Lista de tuplas (chunk_start, chunk_end) cobrindo todo o intervalo.
    """
    chunks: list[tuple[date, date]] = []
    cursor = start_date
    while cursor <= end_date:
        chunk_end = min(cursor + timedelta(days=max_days), end_date)
        chunks.append((cursor, chunk_end))
        cursor = chunk_end + timedelta(days=1)

    return chunks


def fetch_cdi_rates(
    start_date: date,
    end_date: date,
    timeout: int = 15,
) -> pd.DataFrame:
    """
    Consulta a taxa diária do CDI (Série 12 — SGS/Banco Central do Brasil) via API pública REST.
    Endpoint: https://api.bcb.gov.br/dados/serie/bcdata.sgs.12/dados
    Parâmetros de query: formato=json, dataInicial=dd/MM/yyyy, dataFinal=dd/MM/yyyy.

    Em caso de indisponibilidade de rede ou erro HTTP, registra um aviso e retorna DataFrame vazio
    para permitir fallback gracioso via cache local.

    Parâmetros:
        start_date: Data inicial da consulta (inclusiva).
        end_date: Data final da consulta (inclusiva).
        timeout: Tempo limite de resposta HTTP em segundos.

    Retorna:
        DataFrame pandas com as colunas ['data_cdi', 'taxa_diaria_pct', 'extracted_at'].
    """
    empty_df = pd.DataFrame(columns=["data_cdi", "taxa_diaria_pct", "extracted_at"])
    if start_date > end_date:
        return empty_df

    extracted_at = datetime.now()
    records: list[dict] = []

    for chunk_start, chunk_end in _iter_date_chunks(start_date, end_date):
        params = urllib.parse.urlencode(
            {
                "formato": "json",
                "dataInicial": chunk_start.strftime("%d/%m/%Y"),
                "dataFinal": chunk_end.strftime("%d/%m/%Y"),
            }
        )
        url = f"{BCB_SGS_BASE_URL}?{params}"
        logger.info(
            "🏦 BCB CDI | Requesting SGS series %s | period=%s to %s",
            BCB_SGS_CDI_SERIES_ID,
            chunk_start,
            chunk_end,
        )

        request = urllib.request.Request(
            url=url,
            headers={
                "Accept": "application/json",
                "User-Agent": "investment-visualizer/0.1",
            },
            method="GET",
        )

        try:
            with urllib.request.urlopen(request, timeout=timeout) as response:
                raw_payload = response.read().decode("utf-8")
                payload = json.loads(raw_payload)
        except urllib.error.HTTPError as exc:
            if exc.code == 404:
                logger.info(
                    "🏦 BCB CDI | No CDI data published yet for period=%s to %s (HTTP 404)",
                    chunk_start,
                    chunk_end,
                )
            else:
                logger.warning(
                    "⚠️ 🏦 BCB CDI | API HTTP error | period=%s to %s | status=%s | error=%s",
                    chunk_start,
                    chunk_end,
                    exc.code,
                    exc,
                )
            continue
        except (urllib.error.URLError, TimeoutError, json.JSONDecodeError, OSError) as exc:
            logger.warning(
                "⚠️ 🏦 BCB CDI | API request failed | period=%s to %s | error=%s",
                chunk_start,
                chunk_end,
                exc,
            )
            continue

        if not isinstance(payload, list):
            logger.warning(
                "⚠️ 🏦 BCB CDI | Unexpected payload format | period=%s to %s | type=%s",
                chunk_start,
                chunk_end,
                type(payload).__name__,
            )
            continue

        for item in payload:
            raw_date = item.get("data")
            raw_val = item.get("valor")
            if raw_date is None or raw_val is None:
                continue
            records.append(
                {
                    "data_cdi": raw_date,
                    "taxa_diaria_pct": raw_val,
                    "extracted_at": extracted_at,
                }
            )

    if not records:
        return empty_df

    df_rates = pd.DataFrame(records)
    df_rates["data_cdi"] = pd.to_datetime(
        df_rates["data_cdi"],
        format="%d/%m/%Y",
        errors="coerce",
    ).dt.date
    df_rates["taxa_diaria_pct"] = pd.to_numeric(df_rates["taxa_diaria_pct"], errors="coerce")
    df_rates["extracted_at"] = pd.to_datetime(df_rates["extracted_at"], errors="coerce")
    df_rates = (
        df_rates
        .dropna(subset=["data_cdi", "taxa_diaria_pct"])
        .reset_index(drop=True)
    )

    logger.info(
        "🏦 BCB CDI | API lookup completed | rows=%s | min_date=%s | max_date=%s",
        len(df_rates),
        df_rates["data_cdi"].min() if not df_rates.empty else None,
        df_rates["data_cdi"].max() if not df_rates.empty else None,
    )
    return df_rates


def handler_cdi_cache(
    start_date: date,
    end_date: date,
    cache_dir: str | Path | None = None,
) -> pd.DataFrame:
    """
    Gerencia o cache persistente das taxas diárias do CDI em data/silver/cdi_cache/
    (Parquet + CSV), realizando busca incremental na API do BCB apenas para intervalos
    ainda não cobertos pelo cache local e deduplicando por data_cdi.

    Parâmetros:
        start_date: Data inicial necessária para os cálculos de reserva.
        end_date: Data final necessária para os cálculos de reserva.
        cache_dir: Diretório customizado para o cache (opcional; padrão data/silver/cdi_cache).

    Retorna:
        DataFrame pandas deduplicado e ordenado por data_cdi com as taxas diárias do CDI.
    """
    if cache_dir is None:
        project_root = Path(__file__).resolve().parents[2]
        final_dir = project_root / "data" / "silver" / "cdi_cache"
    else:
        final_dir = Path(cache_dir)

    temp_dir = final_dir.parent / f"{final_dir.name}_temp"
    final_parquet_file = final_dir / "cdi_cache.parquet"
    temp_parquet_file = temp_dir / "cdi_cache.parquet"
    temp_csv_file = temp_dir / "cdi_cache.csv"

    final_dir.parent.mkdir(parents=True, exist_ok=True)
    logger.info("💾 CDI CACHE | Check started | path=%s", final_dir)

    df_cache = pd.DataFrame(columns=["data_cdi", "taxa_diaria_pct", "extracted_at"])
    previous_rows = 0

    if final_parquet_file.exists():
        df_cache = pd.read_parquet(final_parquet_file)
        df_cache["data_cdi"] = pd.to_datetime(df_cache["data_cdi"], errors="coerce").dt.date
        df_cache["taxa_diaria_pct"] = pd.to_numeric(df_cache["taxa_diaria_pct"], errors="coerce")
        df_cache["extracted_at"] = pd.to_datetime(df_cache["extracted_at"], errors="coerce")
        df_cache = df_cache.dropna(subset=["data_cdi", "taxa_diaria_pct"]).reset_index(drop=True)
        previous_rows = len(df_cache)

    fetch_ranges: list[tuple[date, date]] = []
    if df_cache.empty:
        fetch_ranges.append((start_date, end_date))
    else:
        cached_min = df_cache["data_cdi"].min()
        cached_max = df_cache["data_cdi"].max()
        if start_date < cached_min:
            fetch_ranges.append((start_date, cached_min - timedelta(days=1)))
        if end_date > cached_max:
            fetch_ranges.append((cached_max + timedelta(days=1), end_date))

    fetched_frames: list[pd.DataFrame] = []
    for req_start, req_end in fetch_ranges:
        df_fetched = fetch_cdi_rates(req_start, req_end)
        if not df_fetched.empty:
            fetched_frames.append(df_fetched)

    if fetched_frames:
        df_new = pd.concat(fetched_frames, ignore_index=True)
        df_all = pd.concat([df_cache, df_new], ignore_index=True) if not df_cache.empty else df_new
        df_dedup = (
            df_all
            .sort_values(["data_cdi", "extracted_at"], ascending=[True, False])
            .drop_duplicates(subset=["data_cdi"], keep="first")
            .sort_values("data_cdi", ascending=True)
            .reset_index(drop=True)
        )

        if temp_dir.exists():
            shutil.rmtree(temp_dir)
        temp_dir.mkdir(parents=True, exist_ok=True)

        logger.info(
            "💾 CDI CACHE | Updating cache | previous_rows=%s | new_rows=%s | final_rows=%s",
            previous_rows,
            len(df_new),
            len(df_dedup),
        )
        df_dedup.to_parquet(temp_parquet_file, index=False)
        df_dedup.to_csv(temp_csv_file, index=False)

        if final_dir.exists():
            shutil.rmtree(final_dir)
        shutil.move(str(temp_dir), str(final_dir))
        logger.info("💾 CDI CACHE | Update completed | path=%s", final_dir)
        df_result = df_dedup
    else:
        if fetch_ranges and df_cache.empty:
            logger.warning("⚠️ 💾 CDI CACHE | No CDI data available from API or local cache")
        elif fetch_ranges:
            logger.warning(
                "⚠️ 💾 CDI CACHE | Using cached CDI data as fallback | rows=%s | max_date=%s",
                len(df_cache),
                df_cache["data_cdi"].max(),
            )
        else:
            logger.info(
                "💾 CDI CACHE | Cache already covers requested period | rows=%s",
                len(df_cache),
            )
        df_result = df_cache.sort_values("data_cdi", ascending=True).reset_index(drop=True)

    return df_result


def calculate_cdi_period_returns(
    df_cdi_positions: pd.DataFrame,
    df_cdi_rates: pd.DataFrame,
) -> pd.DataFrame:
    """
    Calcula o rendimento acumulado de 100% do CDI para cada intervalo consecutivo (d_{t-1}, d_t]
    de cada posição com metodo_retorno == 'cdi'.

    Fórmula:
        CDI_{(d_{t-1}, d_t]}(%) = (prod_{d in (d_{t-1}, d_t]} (1 + taxa_diaria_d / 100) - 1) * 100

    Na primeira data de apuração de cada posição (sem período anterior), retorna None.

    Parâmetros:
        df_cdi_positions: DataFrame pandas com colunas ['instituicao_fin', 'nome', 'data_apuracao'].
        df_cdi_rates: DataFrame pandas com colunas ['data_cdi', 'taxa_diaria_pct'].

    Retorna:
        DataFrame pandas com ['instituicao_fin', 'nome', 'data_apuracao', 'cdi_periodo_pct'].
    """
    if df_cdi_positions.empty:
        empty_result = pd.DataFrame(
            columns=["instituicao_fin", "nome", "data_apuracao", "cdi_periodo_pct"]
        )
        return empty_result

    rates = df_cdi_rates.copy()
    if not rates.empty:
        rates["data_cdi"] = pd.to_datetime(rates["data_cdi"]).dt.date
        rates["taxa_diaria_pct"] = pd.to_numeric(rates["taxa_diaria_pct"], errors="coerce")
        rates = rates.dropna(subset=["data_cdi", "taxa_diaria_pct"]).sort_values("data_cdi")

    positions = df_cdi_positions[["instituicao_fin", "nome", "data_apuracao"]].drop_duplicates().copy()
    positions["data_apuracao"] = pd.to_datetime(positions["data_apuracao"]).dt.date
    positions = positions.sort_values(["instituicao_fin", "nome", "data_apuracao"])

    output_rows: list[dict] = []
    for (inst, nome), group in positions.groupby(["instituicao_fin", "nome"], sort=False):
        dates = group["data_apuracao"].tolist()
        for idx, current_date in enumerate(dates):
            if idx == 0:
                cdi_pct = None
            else:
                prev_date = dates[idx - 1]
                if rates.empty:
                    cdi_pct = None
                else:
                    mask = (rates["data_cdi"] > prev_date) & (rates["data_cdi"] <= current_date)
                    period_rates = rates.loc[mask, "taxa_diaria_pct"]
                    if period_rates.empty:
                        cdi_pct = None
                        logger.warning(
                            "⚠️ 🏦 BCB CDI | No business-day CDI rates found for interval | "
                            "inst=%s | asset=%s | interval=(%s, %s]",
                            inst,
                            nome,
                            prev_date,
                            current_date,
                        )
                    else:
                        compound_factor = (1.0 + (period_rates / 100.0)).prod()
                        cdi_pct = round(float((compound_factor - 1.0) * 100.0), 4)

            output_rows.append(
                {
                    "instituicao_fin": inst,
                    "nome": nome,
                    "data_apuracao": current_date,
                    "cdi_periodo_pct": cdi_pct,
                }
            )

    df_result = pd.DataFrame(output_rows)
    return df_result


def enrich_with_cdi(
    df: DataFrame,
    cache_dir: str | Path | None = None,
) -> DataFrame:
    """
    Enriquece o DataFrame Silver com a coluna 'cdi_periodo_pct' para posições marcadas
    com metodo_retorno == 'cdi' (tipo reserva de emergência / caixinha).
    Quando não há nenhuma posição com metodo_retorno == 'cdi', evita chamadas externas
    e apenas projeta a coluna como nula.

    Parâmetros:
        df: DataFrame PySpark da camada Silver já com 'metodo_retorno' e 'valor_total'.
        cache_dir: Diretório opcional para o cache local de CDI.

    Retorna:
        DataFrame PySpark com a coluna 'cdi_periodo_pct' acoplada.
    """
    log_section_separator(logger)
    spark = df.sparkSession

    df_cdi_positions_spark = (
        df
        .filter(F.col("metodo_retorno") == F.lit("cdi"))
        .select("instituicao_fin", "nome", "data_apuracao")
        .distinct()
    )

    cdi_positions_pd = df_cdi_positions_spark.toPandas()
    if cdi_positions_pd.empty:
        logger.info("🏦 BCB CDI | No reserve positions detected (metodo_retorno='cdi'); skipping API lookup")
        df_skipped = df.withColumn("cdi_periodo_pct", F.lit(None).cast("double"))
        return df_skipped

    cdi_positions_pd["data_apuracao"] = pd.to_datetime(cdi_positions_pd["data_apuracao"]).dt.date
    min_date = cdi_positions_pd["data_apuracao"].min()
    max_date = cdi_positions_pd["data_apuracao"].max()
    query_start_date = min_date + timedelta(days=1)

    logger.info(
        "🏦 BCB CDI | Enriching reserve positions | distinct_points=%s | period=%s to %s",
        len(cdi_positions_pd),
        query_start_date,
        max_date,
    )

    df_cdi_rates = handler_cdi_cache(
        start_date=query_start_date,
        end_date=max_date,
        cache_dir=cache_dir,
    )
    df_cdi_returns_pd = calculate_cdi_period_returns(cdi_positions_pd, df_cdi_rates)

    cdi_schema = T.StructType(
        [
            T.StructField("instituicao_fin", T.StringType(), False),
            T.StructField("nome", T.StringType(), False),
            T.StructField("data_apuracao", T.DateType(), False),
            T.StructField("cdi_periodo_pct", T.DoubleType(), True),
        ]
    )
    df_cdi_returns_spark = spark.createDataFrame(df_cdi_returns_pd, schema=cdi_schema)

    df_result = (
        df.alias("silver")
        .join(
            df_cdi_returns_spark.alias("cdi"),
            on=(
                (F.col("silver.instituicao_fin") == F.col("cdi.instituicao_fin"))
                & (F.col("silver.nome") == F.col("cdi.nome"))
                & (F.col("silver.data_apuracao") == F.col("cdi.data_apuracao"))
            ),
            how="left",
        )
        .select(
            "silver.*",
            F.when(
                (F.col("silver.metodo_retorno") == F.lit("cdi"))
                & F.col("cdi.cdi_periodo_pct").isNotNull()
                & ~F.isnan(F.col("cdi.cdi_periodo_pct")),
                F.col("cdi.cdi_periodo_pct"),
            )
            .otherwise(F.lit(None).cast("double"))
            .alias("cdi_periodo_pct"),
        )
    )

    return df_result
