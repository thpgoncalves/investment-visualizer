from datetime import date, datetime, timedelta
from pathlib import Path
import logging
import shutil

import yfinance as yf
import pandas as pd

from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.dataframe import DataFrame

logger = logging.getLogger(__name__)


def get_tickers_price(df: DataFrame, lookback_days: int = 7) -> DataFrame:
    """
    Busca no Yahoo Finance o preço de fechamento mais recente disponível para cada ticker de ação
    presente na data mais recente de apuração (MAX(data_apuracao)) do DataFrame de entrada.

    Regra de Imutabilidade (DEB-01):
        A consulta ao Yahoo Finance é restrita exclusivamente às posições com `tipo = "stock"` e
        `preco_atual` vazio pertencentes à `MAX(data_apuracao)`, evitando consultas desnecessárias
        a ativos descontinuados/vendidos de meses passados.

    Parâmetros:
        df: DataFrame PySpark da camada Silver.
        lookback_days: Janela retroativa em dias corridos para busca no Yahoo Finance.

    Retorna:
        DataFrame Spark com as colunas `data_preco`, `ticker`, `close`, `extracted_at` e `data_apuracao`.
    """
    spark = df.sparkSession

    cutoff = date.today()
    start = cutoff - timedelta(days=lookback_days)

    max_date_row = df.agg(F.max("data_apuracao").alias("max_date")).first()
    max_date = max_date_row["max_date"] if max_date_row else None

    schema = T.StructType([
        T.StructField("data_preco", T.DateType(), False),
        T.StructField("ticker", T.StringType(), False),
        T.StructField("close", T.DoubleType(), True),
        T.StructField("extracted_at", T.TimestampType(), False),
        T.StructField("data_apuracao", T.DateType(), False),
    ])

    raw_schema = T.StructType([
        T.StructField("data_preco", T.DateType(), False),
        T.StructField("ticker", T.StringType(), False),
        T.StructField("close", T.DoubleType(), True),
        T.StructField("extracted_at", T.TimestampType(), False),
    ])

    if max_date is None:
        empty_df = spark.createDataFrame([], schema)
        return empty_df

    df_filtrado = (
        df
        .filter(F.col("data_apuracao") == F.lit(max_date))
        .filter(F.col("tipo") == F.lit("stock"))
        .filter(F.col("preco_atual").isNull())
        .select(F.col("nome").alias("ticker"))
        .filter(F.col("ticker").isNotNull() & (F.col("ticker") != ""))
        .distinct()
    )

    tickers_list = [r["ticker"] for r in df_filtrado.collect()]
    if not tickers_list:
        logger.info("📈 YAHOO | No missing stock prices on latest date (%s); skipping lookup", max_date)
        empty_df = spark.createDataFrame([], schema)
        return empty_df

    def _to_yahoo_ticker(ticker: str) -> str:
        """
        Converte o ticker para o formato esperado pelo Yahoo Finance.
        Caso o valor já possua um sufixo, ele é mantido; caso contrário, é adicionado `.SA`, assumindo negociação na B3.
        """
        yahoo_symbol = ticker if "." in ticker else f"{ticker}.SA"
        return yahoo_symbol

    yahoo_map = {_to_yahoo_ticker(t): t for t in tickers_list}
    yahoo_ticker_list = list(yahoo_map.keys())

    requested_tickers = [
        {
            "ticker": yahoo_map[yahoo_t],
            "yahoo_ticker": yahoo_t,
        }
        for yahoo_t in yahoo_ticker_list
    ]
    logger.info(
        "📈 YAHOO | Lookup started | period=%s to %s | requested=%s",
        start,
        cutoff,
        requested_tickers,
    )

    data = yf.download(
        tickers=yahoo_ticker_list,
        start=start,
        end=cutoff,
        interval="1d",
        auto_adjust=True,
        threads=False,
        progress=False,
    )

    extracted_at = datetime.now()

    def _close_series_for_ticker(yahoo_t: str):
        """
        Extrai a série de fechamento (`Close`) de um ticker a partir do retorno do Yahoo Finance,
        tratando tanto cenários com um único ticker quanto com múltiplos tickers.
        Organiza o resultado em um DataFrame pandas com as colunas `data_preco`, `ticker`, `close` e `extracted_at`.
        """
        try:
            if isinstance(data.columns, pd.MultiIndex):
                close_s = data["Close"][yahoo_t]
            else:
                close_s = data["Close"]

            df_close = close_s.reset_index()
            df_close.columns = ["data_preco", "close"]
            df_close["ticker"] = yahoo_t
            df_close["extracted_at"] = extracted_at

            result_close = df_close[["data_preco", "ticker", "close", "extracted_at"]]
            return result_close
        except Exception:
            return None

    dfs = []
    for yahoo_t in yahoo_ticker_list:
        df_ticker = _close_series_for_ticker(yahoo_t)

        if df_ticker is not None:
            dfs.append(df_ticker)

    if not dfs:
        missing_tickers = [
            {
                "ticker": yahoo_map[yahoo_t],
                "yahoo_ticker": yahoo_t,
            }
            for yahoo_t in yahoo_ticker_list
        ]
        logger.warning(
            "⚠️ 📈 YAHOO | No valid price returned | period=%s to %s | "
            "review_tickers=%s",
            start,
            cutoff,
            missing_tickers,
        )
        empty_df = spark.createDataFrame([], schema)
        return empty_df

    df_concat = pd.concat(dfs, ignore_index=True)

    # voltando os tickers ao nome original
    df_concat["ticker"] = df_concat["ticker"].map(yahoo_map)

    def build_latest_prices_spark_df(df_in, spark_session, spark_schema) -> DataFrame:
        """
        Normaliza os tipos do DataFrame pandas recebido e o converte para um DataFrame Spark com o schema informado.
        Em seguida, seleciona para cada ticker o preço de fechamento mais recente com valor válido,
        considerando apenas registros com `close` não nulo e maior que zero.

        Retorna um DataFrame Spark final com `data_preco`, `ticker`, `close`, `extracted_at` e `data_apuracao`.
        """
        df_local = df_in.copy()

        df_local["data_preco"] = pd.to_datetime(df_local["data_preco"], errors="coerce").dt.date
        df_local["ticker"] = df_local["ticker"].astype("string")
        df_local["close"] = pd.to_numeric(df_local["close"], errors="coerce")
        df_local["extracted_at"] = pd.to_datetime(df_local["extracted_at"], errors="coerce")

        spark_df = spark_session.createDataFrame(df_local, spark_schema)
        spark_df.createOrReplaceTempView("ticker_prices_raw")

        df_latest = spark_session.sql("""
            SELECT 
                data_preco,
                ticker,
                close,
                extracted_at,
                CAST(extracted_at as date) as data_apuracao 
            FROM (
                SELECT 
                    data_preco,
                    ticker,
                    ROUND(close, 2) as close,
                    extracted_at,
                    ROW_NUMBER() OVER(PARTITION BY ticker ORDER BY data_preco DESC) AS rn
                FROM ticker_prices_raw
                WHERE close IS NOT NULL AND NOT isnan(close) AND close > 0
            )
            WHERE rn = 1
        """)

        return df_latest

    df_final = build_latest_prices_spark_df(df_concat, spark, raw_schema)

    returned_prices = [
        row.asDict(recursive=True)
        for row in (
            df_final
            .select("ticker", "data_preco", "close")
            .orderBy("ticker")
            .collect()
        )
    ]
    returned_tickers = {price["ticker"] for price in returned_prices}

    logger.info(
        "📈 YAHOO | Lookup completed | returned=%s | prices=%s",
        len(returned_prices),
        returned_prices,
    )

    missing_tickers = [
        {
            "ticker": yahoo_map[yahoo_t],
            "yahoo_ticker": yahoo_t,
        }
        for yahoo_t in yahoo_ticker_list
        if yahoo_map[yahoo_t] not in returned_tickers
    ]

    if missing_tickers:
        logger.warning(
            "⚠️ 📈 YAHOO | No valid price returned for some tickers | "
            "period=%s to %s | review_tickers=%s",
            start,
            cutoff,
            missing_tickers,
        )

    return df_final


def handler_tickers_cache(df_prices: DataFrame, cache_dir: str | None = None) -> DataFrame:
    """
    Atualiza o cache parquet e csv de preços de tickers com salvaguarda automática (backup).
    Se já existir cache, faz union com os dados novos e deduplica por `ticker` e `data_preco`,
    mantendo o registro com `extracted_at` mais recente.
    Antes da substituição atômica da pasta oficial, gera uma cópia de segurança em
    `tickers_cache_backup/`.

    Parâmetros:
        df_prices: DataFrame PySpark com os preços novos extraídos do Yahoo Finance.
        cache_dir: Caminho opcional customizado para o diretório de cache.

    Retorna:
        DataFrame PySpark consolidado do cache atualizado.
    """
    spark = df_prices.sparkSession

    if cache_dir is None:
        project_root = Path(__file__).resolve().parents[2]
        final_dir = project_root / "data" / "silver" / "tickers_cache"
    else:
        final_dir = Path(cache_dir)

    temp_dir = final_dir.parent / f"{final_dir.name}_temp"

    final_parquet_file = final_dir / "tickers_cache.parquet"
    temp_parquet_file = temp_dir / "tickers_cache.parquet"
    temp_csv_file = temp_dir / "tickers_cache.csv"

    final_dir.parent.mkdir(parents=True, exist_ok=True)

    logger.info("💾 CACHE | Update started | path=%s", final_dir)

    df_new = df_prices.toPandas().copy()

    df_new["data_preco"] = pd.to_datetime(df_new["data_preco"], errors="coerce").dt.date
    df_new["extracted_at"] = pd.to_datetime(df_new["extracted_at"], errors="coerce")
    df_new["close"] = pd.to_numeric(df_new["close"], errors="coerce")
    previous_rows = 0

    if final_parquet_file.exists():
        logger.info("💾 CACHE | Existing cache found | action=merge")
        df_cache = pd.read_parquet(final_parquet_file)
        previous_rows = len(df_cache)

        df_cache["data_preco"] = pd.to_datetime(df_cache["data_preco"], errors="coerce").dt.date
        df_cache["extracted_at"] = pd.to_datetime(df_cache["extracted_at"], errors="coerce")
        df_cache["close"] = pd.to_numeric(df_cache["close"], errors="coerce")

        df_all = pd.concat([df_cache, df_new], ignore_index=True)

    else:
        logger.info("💾 CACHE | Cache not found | action=create")
        df_all = df_new

    df_dedup = (
        df_all
        .sort_values(["ticker", "data_preco", "extracted_at"], ascending=[True, True, False])
        .drop_duplicates(subset=["ticker", "data_preco"], keep="first")
        .dropna(subset=["close"])
        .reset_index(drop=True)
    )

    logger.info(
        "💾 CACHE | Summary | previous_rows=%s | new_rows=%s | final_rows=%s",
        previous_rows,
        len(df_new),
        len(df_dedup),
    )

    if temp_dir.exists():
        shutil.rmtree(temp_dir)

    temp_dir.mkdir(parents=True, exist_ok=True)

    logger.info("💾 CACHE | Writing files | parquet=%s | csv=%s", temp_parquet_file, temp_csv_file)
    df_dedup.to_parquet(temp_parquet_file, index=False)
    df_dedup.to_csv(temp_csv_file, index=False)

    # Política de salvaguarda (DEB-01): mantém backup do último cache válido antes da substituição
    if final_parquet_file.exists():
        backup_dir = final_dir.parent / f"{final_dir.name}_backup"
        backup_dir.mkdir(parents=True, exist_ok=True)
        shutil.copy2(final_parquet_file, backup_dir / "tickers_cache_backup.parquet")
        final_csv_file = final_dir / "tickers_cache.csv"
        if final_csv_file.exists():
            shutil.copy2(final_csv_file, backup_dir / "tickers_cache_backup.csv")
        logger.info("💾 CACHE | Backup updated | path=%s", backup_dir)

    if final_dir.exists():
        shutil.rmtree(final_dir)

    shutil.move(str(temp_dir), str(final_dir))

    logger.info("💾 CACHE | Update completed | path=%s", final_dir)

    df_cache_spark = spark.createDataFrame(df_dedup)
    return df_cache_spark
