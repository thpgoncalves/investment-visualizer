from __future__ import annotations

import logging
from pathlib import Path

import pandas as pd
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.dataframe import DataFrame
from pyspark.sql.window import Window

from infra.spark_utils import normalize_ptbr_number
from pipelines.shared.logging_utils import log_section_separator
from pipelines.shared.partition_handler import handler_partitions
from pipelines.silver.cdi import enrich_with_cdi
from pipelines.silver.tickers import get_tickers_price, handler_tickers_cache

logger = logging.getLogger(__name__)

RESERVE_ASSET_TYPES = (
    "reserva",
    "reserva de emergencia",
    "reserva de emergência",
    "caixinha",
)

INTERNATIONAL_TICKERS = [
    "BERK34",
    "IVVB11",
    "AAPL34",
    "MSFT34",
    "NVDC34",
    "GOGL34",
    "AMZO34",
    "TSLA34",
    "META34",
    "MELI34",
]


def extract_and_validate_summary(df: DataFrame) -> DataFrame:
    """
    Desdobra o campo multilinha 'resumo' em registros individuais de ativos.
    Descarta linhas vazias e valida se cada linha contém exatamente 5 campos
    delimitados por pipe com tipo, nome, qtd e preco_medio não vazios.

    Parâmetros:
        df: DataFrame PySpark da camada Bronze com o campo 'resumo'.

    Retorna:
        DataFrame PySpark explodido com linhas validadas.

    Raises:
        ValueError: Se houver linhas com menos ou mais de 5 campos ou campos obrigatórios vazios.
    """
    logger.info("🥈 SILVER | Exploding and validating summary lines")

    df_exploded = (
        df.withColumn("resumo", F.regexp_replace(F.col("resumo"), r"\r\n|\r", "\n"))
        .withColumn("_resumo_lines", F.split(F.col("resumo"), "\n"))
        .select(
            "*",
            F.posexplode(F.col("_resumo_lines")).alias("_resumo_line_index", "_resumo_line"),
        )
        .drop("resumo", "_resumo_lines")
        .withColumnRenamed("_resumo_line", "resumo")
        .withColumn("_resumo_line_number", F.col("_resumo_line_index") + F.lit(1))
        .drop("_resumo_line_index")
    )

    exploded_count = df_exploded.count()
    empty_line_condition = F.length(F.trim(F.col("resumo"))) == 0
    empty_line_count = df_exploded.filter(empty_line_condition).count()

    logger.info(
        "🥉 BRONZE | Summary lines | exploded=%s | empty_discarded=%s",
        exploded_count,
        empty_line_count,
    )

    df_non_empty = df_exploded.filter(~empty_line_condition)
    parts = F.split(F.col("resumo"), r"\|", -1)

    df_validated = (
        df_non_empty
        .withColumn("_summary_field_count", F.size(parts))
        .withColumn(
            "_missing_required_fields",
            F.array_compact(
                F.array(
                    F.when(F.length(F.trim(parts.getItem(0))) == 0, F.lit("tipo")),
                    F.when(F.length(F.trim(parts.getItem(1))) == 0, F.lit("nome")),
                    F.when(F.length(F.trim(parts.getItem(2))) == 0, F.lit("qtd")),
                    F.when(F.length(F.trim(parts.getItem(3))) == 0, F.lit("preco_medio")),
                )
            ),
        )
    )

    malformed_condition = (
        (F.col("_summary_field_count") != 5)
        | (F.size(F.col("_missing_required_fields")) > 0)
    )
    malformed_df = df_validated.filter(malformed_condition)
    malformed_count = malformed_df.count()

    if malformed_count:
        malformed_samples = [
            row.asDict(recursive=True)
            for row in (
                malformed_df
                .select(
                    "bronze_row_id",
                    "timestamp",
                    "data_apuracao",
                    "instituicao_fin",
                    "_resumo_line_number",
                    "resumo",
                    "_summary_field_count",
                    "_missing_required_fields",
                )
                .limit(10)
                .collect()
            )
        ]
        logger.error(
            "🥉 BRONZE | Malformed summary lines | count=%s | samples=%s",
            malformed_count,
            malformed_samples,
        )
        raise ValueError(
            "Malformed summary lines detected. "
            f"Expected exactly 5 fields and non-empty tipo, nome, qtd and preco_medio; "
            f"found {malformed_count} invalid line(s)."
        )

    valid_count = df_validated.count()
    logger.info("🥉 BRONZE | Summary validation passed | valid_lines=%s", valid_count)

    df_result = df_validated.drop(
        "_resumo_line_number",
        "_summary_field_count",
        "_missing_required_fields",
    )
    return df_result


def normalize_silver_data(df: DataFrame) -> DataFrame:
    """
    Extrai as colunas do resumo delimitado, aplica normalização numérica pt-BR
    e deriva as referências temporais de apuração (ano, mes_num, mes).

    Parâmetros:
        df: DataFrame PySpark explodido com o campo 'resumo' validado.

    Retorna:
        DataFrame PySpark com colunas individuais e dados normalizados.
    """
    logger.info("🥈 SILVER | Splitting and normalizing summary fields")
    parts = F.split(F.col("resumo"), r"\|")

    df_split = (
        df.withColumn("tipo", F.trim(parts.getItem(0)))
        .withColumn("nome", F.trim(parts.getItem(1)))
        .withColumn("qtd", F.trim(parts.getItem(2)))
        .withColumn("preco_medio", F.trim(parts.getItem(3)))
        .withColumn("preco_atual", F.trim(parts.getItem(4)))
    )

    df_normalized = (
        df_split.withColumn("tipo", normalize_ptbr_number(F.col("tipo")))
        .withColumn("nome", normalize_ptbr_number(F.col("nome")))
        .withColumn("qtd", normalize_ptbr_number(F.col("qtd")))
        .withColumn("preco_medio", normalize_ptbr_number(F.col("preco_medio")))
        .withColumn("preco_atual", normalize_ptbr_number(F.col("preco_atual")))
    )

    month_mapping = F.create_map(
        F.lit(1), F.lit("Jan"),
        F.lit(2), F.lit("Fev"),
        F.lit(3), F.lit("Mar"),
        F.lit(4), F.lit("Abr"),
        F.lit(5), F.lit("Mai"),
        F.lit(6), F.lit("Jun"),
        F.lit(7), F.lit("Jul"),
        F.lit(8), F.lit("Ago"),
        F.lit(9), F.lit("Set"),
        F.lit(10), F.lit("Out"),
        F.lit(11), F.lit("Nov"),
        F.lit(12), F.lit("Dec"),
    )

    df_temporal = (
        df_normalized
        .withColumn("data_apuracao", F.to_date(F.col("data_apuracao"), "dd/MM/yyyy"))
        .withColumn("ano", F.year(F.col("data_apuracao")))
        .withColumn("mes_num", F.month(F.col("data_apuracao")))
        .withColumn("mes", month_mapping[F.col("mes_num")])
    )

    df_result = df_temporal
    return df_result


def apply_asset_business_rules(df: DataFrame) -> DataFrame:
    """
    Aplica regras de negócio para classificação e padronização dos ativos:
    identifica reservas de liquidez (tipo 'reserva' e sinônimos) marcando metodo_retorno='cdi'
    e normalizando o tipo para 'renda fixa', converte fundos imobiliários para 'stock',
    define exposição nacional ou internacional e projeta os tipos do esquema final da Silver.

    Parâmetros:
        df: DataFrame PySpark normalizado e enriquecido com datas.

    Retorna:
        DataFrame PySpark com tipagem canônica e atributos de negócio aplicados.
    """
    logger.info("🥈 SILVER | Applying asset business rules and typing")
    df_classified = (
        df.withColumn("tipo", F.lower(F.col("tipo")))
        .withColumn(
            "metodo_retorno",
            F.when(F.col("tipo").isin(*RESERVE_ASSET_TYPES), F.lit("cdi"))
            .otherwise(F.lit("cota")),
        )
        .withColumn(
            "tipo",
            F.when(
                F.col("tipo").isin("fundo imobiliario", "fundo imobiliário"),
                "stock",
            )
            .when(
                F.col("tipo").isin(*RESERVE_ASSET_TYPES),
                "renda fixa",
            )
            .otherwise(F.col("tipo")),
        )
        .withColumn("instituicao_fin", F.upper(F.col("instituicao_fin")))
        .withColumn(
            "nome",
            F.when(F.col("tipo") == "stock", F.upper(F.col("nome"))).otherwise(F.lower(F.col("nome"))),
        )
        .withColumn(
            "exposicao",
            F.when(F.col("tipo") == "cripto", "internacional")
            .when(F.col("nome").isin(INTERNATIONAL_TICKERS), "internacional")
            .otherwise("nacional"),
        )
    )

    df_schema = df_classified.select(
        F.to_timestamp(F.col("timestamp"), "dd/MM/yyyy HH:mm:ss").alias("timestamp"),
        F.col("data_apuracao").cast("date").alias("data_apuracao"),
        F.col("bronze_row_id").cast("int").alias("bronze_row_id"),
        F.col("ano").cast("int").alias("ano"),
        F.col("mes_num").cast("int").alias("mes_num"),
        F.col("mes").cast("string").alias("mes"),
        F.col("instituicao_fin").cast("string").alias("instituicao_fin"),
        F.col("resumo").cast("string").alias("resumo"),
        F.col("tipo").cast("string").alias("tipo"),
        F.col("nome").cast("string").alias("nome"),
        F.col("qtd").cast("double").alias("qtd"),
        F.col("preco_medio").cast("double").alias("preco_medio"),
        F.col("preco_atual").cast("double").alias("preco_atual"),
        F.col("aporte").cast("double").alias("aporte"),
        F.col("exposicao").cast("string").alias("exposicao"),
        F.col("metodo_retorno").cast("string").alias("metodo_retorno"),
    )

    df_result = df_schema
    return df_result


def _apply_immutable_historical_prices(
    df: DataFrame,
    snapshots_dir: Path | None = None,
) -> DataFrame:
    """
    Preserva a imutabilidade dos preços unitários de meses já consolidados (DEB-01).
    Para posições de datas anteriores à MAX(data_apuracao) cujo `preco_atual` esteja ausente
    no arquivo Bronze, reaproveita o `preco_atual` congelado nos snapshots Silver de partições
    anteriores (priorizando o snapshot mais recente anterior à partição corrente).

    Parâmetros:
        df: DataFrame PySpark da camada Silver antes do enriquecimento de cotações.
        snapshots_dir: Diretório opcional contendo os snapshots Silver históricos.

    Retorna:
        DataFrame PySpark com `preco_atual` preenchido para meses históricos já consolidados.
    """
    spark = df.sparkSession
    max_date_row = df.agg(F.max("data_apuracao").alias("max_date")).first()
    max_date = max_date_row["max_date"] if max_date_row else None
    if max_date is None:
        return df

    current_partition = f"{max_date.year}{max_date.month:02d}"
    resolved_dir = (
        snapshots_dir
        if snapshots_dir is not None
        else Path(__file__).resolve().parents[2] / "data" / "silver" / "snapshots"
    )
    if not resolved_dir.exists():
        return df

    candidate_files = sorted(
        [
            file_path
            for file_path in resolved_dir.glob("*_silver_snapshot.csv")
            if file_path.name[:6].isdigit() and file_path.name[:6] < current_partition
        ],
        key=lambda p: p.name[:6],
        reverse=True,
    )
    if not candidate_files:
        return df

    history_frames: list[pd.DataFrame] = []
    for priority_idx, file_path in enumerate(candidate_files):
        try:
            snap_df = pd.read_csv(
                file_path,
                usecols=["data_apuracao", "instituicao_fin", "nome", "preco_atual"],
            )
        except Exception as exc:
            logger.warning("⚠️ 🥈 SILVER | Could not read historical snapshot %s: %s", file_path.name, exc)
            continue

        snap_df["data_apuracao"] = pd.to_datetime(snap_df["data_apuracao"], errors="coerce").dt.date
        snap_df["preco_atual"] = pd.to_numeric(snap_df["preco_atual"], errors="coerce")
        snap_df = snap_df.dropna(subset=["data_apuracao", "instituicao_fin", "nome", "preco_atual"])
        snap_df = snap_df[(snap_df["data_apuracao"] < max_date) & (snap_df["preco_atual"] > 0)].copy()
        if not snap_df.empty:
            snap_df["_priority"] = priority_idx
            history_frames.append(snap_df)

    if not history_frames:
        return df

    df_hist_pd = (
        pd.concat(history_frames, ignore_index=True)
        .sort_values("_priority", ascending=True)
        .drop_duplicates(subset=["data_apuracao", "instituicao_fin", "nome"], keep="first")
        .drop(columns=["_priority"])
        .reset_index(drop=True)
    )

    hist_schema = T.StructType([
        T.StructField("data_apuracao", T.DateType(), False),
        T.StructField("instituicao_fin", T.StringType(), False),
        T.StructField("nome", T.StringType(), False),
        T.StructField("_hist_preco_atual", T.DoubleType(), True),
    ])
    df_hist_spark = spark.createDataFrame(
        df_hist_pd.rename(columns={"preco_atual": "_hist_preco_atual"}),
        schema=hist_schema,
    )

    df_result = (
        df.alias("curr")
        .join(
            df_hist_spark.alias("hist"),
            on=(
                (F.col("curr.data_apuracao") == F.col("hist.data_apuracao"))
                & (F.col("curr.instituicao_fin") == F.col("hist.instituicao_fin"))
                & (F.col("curr.nome") == F.col("hist.nome"))
            ),
            how="left",
        )
        .select(
            "curr.*",
            F.col("hist._hist_preco_atual"),
        )
        .withColumn(
            "preco_atual",
            F.when(
                (F.col("data_apuracao") < F.lit(max_date)) & F.col("preco_atual").isNull(),
                F.col("_hist_preco_atual"),
            ).otherwise(F.col("preco_atual")),
        )
        .drop("_hist_preco_atual")
    )

    logger.info(
        "🥈 SILVER | Immutable historical prices applied | cutoff_date<%s | reference_snapshots=%s",
        max_date,
        len(candidate_files),
    )
    return df_result


def _enrich_with_ticker_prices(df: DataFrame, df_cache: DataFrame) -> DataFrame:
    """
    Mescla as cotações do cache com o DataFrame Silver.
    Aplica join exato por data de apuração e, apenas para posições ainda sem preço,
    fallback temporalmente seguro (priorizando cotações anteriores/iguais à data de apuração
    e, em último caso, a data mais próxima disponível), calculando o 'valor_total' ao final.

    Parâmetros:
        df: DataFrame PySpark de ativos tipado.
        df_cache: DataFrame PySpark contendo o cache histórico de cotações.

    Retorna:
        DataFrame PySpark com cotações mescladas e 'valor_total' calculado.
    """
    df_enriched = (
        df.alias("a")
        .join(
            df_cache.alias("b"),
            on=(
                (F.col("a.nome") == F.col("b.ticker"))
                & (F.col("a.data_apuracao") == F.col("b.data_apuracao"))
            ),
            how="left",
        )
        .select(
            "a.*",
            F.col("b.close").alias("_cache_close"),
        )
        .withColumn("preco_atual", F.coalesce("preco_atual", "_cache_close"))
        .drop("_cache_close")
    )

    missing_price_df = df_enriched.filter(
        (F.col("tipo") == "stock") & F.col("preco_atual").isNull()
    )

    if missing_price_df.limit(1).count():
        fallback_samples = [
            row.asDict(recursive=True)
            for row in (
                missing_price_df
                .select("instituicao_fin", "nome", "data_apuracao")
                .limit(20)
                .collect()
            )
        ]
        logger.warning(
            "⚠️ 📈 PRICE | Same-day price not found | applying temporal nearest-cache fallback | positions=%s",
            fallback_samples,
        )

        valid_cache = (
            df_cache
            .filter(F.col("close").isNotNull() & ~F.isnan("close") & (F.col("close") > 0))
            .select(
                F.col("ticker").alias("_fb_ticker"),
                F.col("data_apuracao").alias("_fb_cache_date"),
                F.col("close").alias("_fb_close"),
            )
        )

        missing_keys = (
            missing_price_df
            .select(
                F.col("nome").alias("_pos_ticker"),
                F.col("data_apuracao").alias("_pos_date"),
            )
            .distinct()
        )

        temporal_window = Window.partitionBy("_pos_ticker", "_pos_date").orderBy(
            F.col("_is_future").asc(),
            F.col("_day_distance").asc(),
            F.col("_fb_cache_date").desc(),
        )

        fallback_matches = (
            missing_keys
            .join(valid_cache, on=F.col("_pos_ticker") == F.col("_fb_ticker"), how="inner")
            .withColumn(
                "_is_future",
                F.when(F.col("_fb_cache_date") <= F.col("_pos_date"), F.lit(0)).otherwise(F.lit(1)),
            )
            .withColumn(
                "_day_distance",
                F.abs(F.datediff(F.col("_pos_date"), F.col("_fb_cache_date"))),
            )
            .withColumn("_rn", F.row_number().over(temporal_window))
            .filter(F.col("_rn") == 1)
            .select(
                F.col("_pos_ticker").alias("_match_ticker"),
                F.col("_pos_date").alias("_match_date"),
                F.col("_fb_close").alias("_fallback_close"),
            )
        )

        df_enriched = (
            df_enriched.alias("a")
            .join(
                fallback_matches.alias("b"),
                on=(
                    (F.col("a.nome") == F.col("b._match_ticker"))
                    & (F.col("a.data_apuracao") == F.col("b._match_date"))
                ),
                how="left",
            )
            .select(
                "a.*",
                F.col("b._fallback_close"),
            )
            .withColumn("preco_atual", F.coalesce("preco_atual", "_fallback_close"))
            .drop("_fallback_close")
        )

    df_result = (
        df_enriched
        .withColumn("valor_total", F.round(F.col("preco_atual") * F.col("qtd"), 2))
        .select(
            F.col("timestamp"),
            F.col("data_apuracao"),
            F.col("bronze_row_id"),
            F.col("ano"),
            F.col("mes_num"),
            F.col("mes"),
            F.col("instituicao_fin"),
            F.col("resumo"),
            F.col("tipo"),
            F.col("nome"),
            F.col("qtd"),
            F.col("preco_medio"),
            F.col("preco_atual").cast("double").alias("preco_atual"),
            F.col("valor_total").cast("double").alias("valor_total"),
            F.col("aporte"),
            F.col("exposicao"),
            F.col("metodo_retorno"),
        )
    )
    return df_result


def enrich_with_prices(df: DataFrame) -> DataFrame:
    """
    Preserva preços históricos imutáveis de snapshots Silver anteriores (DEB-01),
    busca cotações faltantes do mês corrente no Yahoo Finance, atualiza o cache local
    e integra os preços às posições acionárias da camada Silver.

    Parâmetros:
        df: DataFrame PySpark de ativos.

    Retorna:
        DataFrame PySpark enriquecido com preços de mercado atualizados.
    """
    log_section_separator(logger)
    logger.info("🥈 SILVER | Reusing immutable prices from previous snapshots")
    df_with_history = _apply_immutable_historical_prices(df)

    log_section_separator(logger)
    logger.info("📈 YAHOO | Fetching ticker prices (latest date only)")
    df_price = get_tickers_price(df_with_history)

    log_section_separator(logger)
    logger.info("💾 CACHE | Updating ticker prices")
    df_cache = handler_tickers_cache(df_price)

    log_section_separator(logger)
    logger.info("🥈 SILVER | Merging ticker prices")
    df_enriched = _enrich_with_ticker_prices(df_with_history, df_cache)

    df_result = df_enriched
    return df_result


def validate_silver_output(df: DataFrame) -> None:
    """
    Executa a auditoria de integridade do dataset Silver final.
    Verifica se o volume de dados é positivo e assegura que nenhuma posição
    possua 'preco_atual' ou 'valor_total' nulo.

    Parâmetros:
        df: DataFrame PySpark final da camada Silver a ser auditado.

    Raises:
        ValueError: Se o dataset estiver vazio ou com preços/totais ausentes.
    """
    stats = (
        df.agg(
            F.count(F.lit(1)).alias("rows"),
            F.countDistinct("instituicao_fin").alias("institutions"),
            F.min("data_apuracao").alias("min_date"),
            F.max("data_apuracao").alias("max_date"),
            F.sum(F.when(F.col("preco_atual").isNull(), 1).otherwise(0)).alias("missing_price"),
            F.sum(F.when(F.col("valor_total").isNull(), 1).otherwise(0)).alias("missing_total"),
        )
        .first()
    )

    logger.info(
        "🥈 SILVER | Dataset summary | rows=%s | institutions=%s | period=%s to %s | "
        "missing_price=%s | missing_total=%s",
        stats["rows"],
        stats["institutions"],
        stats["min_date"],
        stats["max_date"],
        stats["missing_price"],
        stats["missing_total"],
    )

    if stats["rows"] == 0:
        logger.error("🥈 SILVER | Validation failed | reason=empty_dataset")
        raise ValueError("Silver validation failed: the final dataset is empty.")

    if stats["missing_price"] or stats["missing_total"]:
        invalid_samples = [
            row.asDict(recursive=True)
            for row in (
                df
                .filter(F.col("preco_atual").isNull() | F.col("valor_total").isNull())
                .select(
                    "bronze_row_id",
                    "data_apuracao",
                    "instituicao_fin",
                    "tipo",
                    "nome",
                    "qtd",
                    "preco_atual",
                    "valor_total",
                )
                .limit(20)
                .collect()
            )
        ]
        logger.error(
            "🥈 SILVER | Validation failed | missing_price=%s | missing_total=%s | samples=%s",
            stats["missing_price"],
            stats["missing_total"],
            invalid_samples,
        )
        raise ValueError(
            "Silver validation failed: positions with missing preco_atual or valor_total were found. "
            f"Invalid positions: {invalid_samples}"
        )

    logger.info("🥈 SILVER | Validation passed")


def transform_silver(df_bronze: DataFrame) -> DataFrame:
    """
    Orquestra a transformação analítica pura da camada Silver:
    desdobramento de resumo, normalização pt-BR, regras de ativo, enriquecimento
    de preços de mercado e validação de qualidade dos dados.

    Parâmetros:
        df_bronze: DataFrame PySpark de entrada da camada Bronze.

    Retorna:
        DataFrame PySpark transformado e validado, pronto para persistência.
    """
    log_section_separator(logger)
    logger.info("🥈 SILVER | Transformations started")

    df_summary = extract_and_validate_summary(df_bronze)
    df_normalized = normalize_silver_data(df_summary)
    df_rules = apply_asset_business_rules(df_normalized)
    df_enriched = enrich_with_prices(df_rules)
    df_with_cdi = enrich_with_cdi(df_enriched)
    validate_silver_output(df_with_cdi)

    df_result = df_with_cdi
    return df_result


def save_silver_snapshot(df_silver: DataFrame) -> str:
    """
    Persiste o snapshot analítico da camada Silver particionado por período temporal.

    Parâmetros:
        df_silver: DataFrame PySpark processado e validado.

    Retorna:
        Caminho do arquivo CSV de snapshot gerado em data/silver/snapshots/.
    """
    log_section_separator(logger)
    logger.info("🥈 SILVER | Writing snapshot")
    saved_path = handler_partitions(df_silver, "silver")
    logger.info("🥈 SILVER | Snapshot ready | path=%s", saved_path)
    return saved_path
