from __future__ import annotations

from typing import Sequence

import pandas as pd
import plotly.graph_objects as go

SPECIAL_SERIES_COLORS: dict[str, str] = {
    "ALL": "#cb785c",                # terracotta, theme primary (consolidado)
    "Capital Investido": "#607580",  # blue gray (linha de referência tracejada)
}

PIE_CATEGORY_COLORS: dict[str, str] = {
    # Classes de ativo (schema Silver)
    "stock": "#2f6f73",          # muted teal
    "renda fixa": "#6f8f5a",     # moss
    "cripto": "#c59a43",         # soft ochre
    # Exposições geográficas (schema Silver)
    "nacional": "#2f6f73",       # muted teal
    "internacional": "#cb785c",  # terracotta
}

CHART_COLORS: list[str] = [
    "#2f6f73",  # muted teal
    "#6f8f5a",  # moss
    "#c59a43",  # soft ochre
    "#8b6f9f",  # muted violet
    "#a65f46",  # clay
    "#4a7c9b",  # steel blue
    "#b86b8b",  # dusty rose
    "#7c8c42",  # olive
    "#d18845",  # warm amber
    "#4e8a7d",  # eucalyptus
    "#6c5b8e",  # deep lavender
    "#9c7a54",  # warm bronze
    "#5a7d6c",  # sage pine
    "#b05a5a",  # muted crimson
    "#7b8494",  # cool slate
    "#8f8a78",  # warm gray
]


def is_reference_series(series_name: str) -> bool:
    """
    Identifica se uma série representa uma régua de referência de capital investido/aportado.

    Parâmetros:
        series_name: Nome textual da série exibida no gráfico.

    Retorna:
        True caso a série seja uma referência de capital investido; False caso contrário.
    """
    upper_name = str(series_name).upper()
    is_ref = ("INVESTIDO" in upper_name) or ("APORTADO" in upper_name)
    return is_ref


def sort_series_names(series_names: Sequence[str]) -> list[str]:
    """
    Ordena nomes de séries de forma determinística para manter legendas e cores estáveis
    entre gráficos: 'ALL' primeiro, séries regulares em ordem alfabética (case-insensitive)
    e séries de referência ('Capital Investido') por último.

    Parâmetros:
        series_names: Sequência de nomes de séries a ordenar.

    Retorna:
        Lista deduplicada e ordenada canonicamente de nomes de séries.
    """
    unique_names = list(dict.fromkeys(str(name) for name in series_names if pd.notna(name)))

    def _sort_key(name: str) -> tuple[int, str]:
        if name == "ALL":
            return (0, "")
        if is_reference_series(name):
            return (2, name.casefold())
        return (1, name.casefold())

    ordered_names = sorted(unique_names, key=_sort_key)
    return ordered_names


def collect_series_names(dfs: Sequence[pd.DataFrame], series_col: str) -> list[str]:
    """
    Coleta a união de todos os nomes de séries presentes em múltiplos DataFrames,
    antes de filtros temporais ou remoção de NaNs, preservando a estabilidade do mapa de cores.

    Parâmetros:
        dfs: Sequência de DataFrames que compartilham a mesma dimensão de séries.
        series_col: Nome da coluna que identifica cada série.

    Retorna:
        Lista ordenada canonicamente com todas as séries encontradas.
    """
    raw_names: list[str] = []
    for df in dfs:
        if df is not None and not df.empty and series_col in df.columns:
            raw_names.extend(str(name) for name in df[series_col].dropna().unique())

    collected_names = sort_series_names(raw_names)
    return collected_names


def build_series_color_map(
    series_names: Sequence[str],
    fixed_colors: dict[str, str] | None = None,
) -> dict[str, str]:
    """
    Constrói dinamicamente um dicionário determinístico {nome_serie: cor_hex}.
    Séries estruturais ('ALL', 'Capital Investido') e categorias semânticas opcionais
    recebem cores fixas; qualquer instituição ou investimento (inclusive novos ativos
    futuros) recebe automaticamente uma cor estável da paleta sem necessidade de cadastro manual.

    Parâmetros:
        series_names: Universo de séries presentes na página ou gráfico.
        fixed_colors: Mapa opcional de cores semânticas fixas (case-insensitive).

    Retorna:
        Dicionário mapeando cada nome de série à sua cor hexadecimal.
    """
    ordered_names = sort_series_names(series_names)
    fixed_lookup: dict[str, str] = {
        key.casefold(): color for key, color in SPECIAL_SERIES_COLORS.items()
    }
    if fixed_colors:
        for key, color in fixed_colors.items():
            fixed_lookup[key.casefold()] = color

    color_map: dict[str, str] = {}
    dynamic_names: list[str] = []

    for name in ordered_names:
        normalized_name = name.casefold()
        if normalized_name in fixed_lookup:
            color_map[name] = fixed_lookup[normalized_name]
        elif is_reference_series(name):
            color_map[name] = SPECIAL_SERIES_COLORS["Capital Investido"]
        else:
            dynamic_names.append(name)

    used_fixed_colors = set(color_map.values())
    available_palette = [color for color in CHART_COLORS if color not in used_fixed_colors]
    if not available_palette:
        available_palette = list(CHART_COLORS)

    for index, name in enumerate(dynamic_names):
        color_map[name] = available_palette[index % len(available_palette)]

    return color_map


def get_chart_color(index: int) -> str:
    """
    Retorna uma cor da paleta padrão pelo índice com rotação circular segura.

    Parâmetros:
        index: Índice inteiro da cor desejada.

    Retorna:
        String hexadecimal da cor selecionada.
    """
    color = CHART_COLORS[index % len(CHART_COLORS)]
    return color


def get_chart_colors(count: int) -> list[str]:
    """
    Retorna uma lista com a quantidade solicitada de cores da paleta padrão.

    Parâmetros:
        count: Quantidade de cores desejada.

    Retorna:
        Lista de strings hexadecimais.
    """
    colors = [get_chart_color(index) for index in range(count)]
    return colors


def format_compact_number(value: float | int) -> str:
    numeric_value = float(value)
    abs_value = abs(numeric_value)

    if abs_value >= 1_000_000:
        return f"{numeric_value / 1_000_000:.1f}M"

    if abs_value >= 1_000:
        return f"{numeric_value / 1_000:.1f}K"

    return f"{numeric_value:,.0f}"


def format_compact_currency(value: float | int) -> str:
    return f"R${format_compact_number(value)}"


# -------------------------------------------------------------------
# Esta função existe para validar se o DataFrame recebido possui
# as colunas mínimas necessárias para o gráfico.
#
# Por que isso é útil?
# - porque você quer que o componente de gráfico seja reutilizável;
# - então, se um DataFrame vier sem a coluna esperada, o erro fica claro;
# - isso evita um erro confuso mais para frente no Plotly.
#
# Importante:
# - esta função NÃO transforma dado;
# - ela só verifica a existência das colunas.
# -------------------------------------------------------------------
def validate_required_columns(
    df: pd.DataFrame,
    required_columns: Sequence[str],
    chart_name: str,
) -> None:
    """
    Valida se o DataFrame contém todas as colunas exigidas.

    Argumentos:
    - df:
      DataFrame já pronto, vindo da camada gold ou equivalente.

    - required_columns:
      sequência com os nomes das colunas obrigatórias.

    - chart_name:
      nome textual do gráfico.
      Serve apenas para melhorar a mensagem de erro.

    Retorno:
    - nenhum.
      Se faltar coluna, a função lança ValueError.
    """

    missing_columns = [column for column in required_columns if column not in df.columns]

    if missing_columns:
        raise ValueError(
            f"Missing required columns for {chart_name}: {missing_columns}. "
            f"Available columns: {list(df.columns)}"
        )


def build_base_layout(title: str) -> dict:
    return dict(
        title=dict(
            text=title,
            x=0.5,
            xanchor="center",
        ),
        margin=dict(l=20, r=20, t=50, b=50),
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
        colorway=CHART_COLORS,
        font=dict(color="#3d3a2a"),
        legend=dict(
            title=None,
            orientation="h",
            x=0.5,
            xanchor="center",
            y=-0.2,
            yanchor="top",
            font=dict(size=11),
        ),
        xaxis=dict(
            gridcolor="#e6e2d8",
            zerolinecolor="#d3d2ca",
        ),
        yaxis=dict(
            gridcolor="#e6e2d8",
            zerolinecolor="#d3d2ca",
        ),
    )


# -------------------------------------------------------------------
# GRÁFICO DE PIZZA
# -------------------------------------------------------------------
def build_pie_chart(
    df: pd.DataFrame,
    title: str,
    label_col: str,
    value_col: str,
    color_map: dict[str, str] | None = None,
) -> go.Figure:
    """
    Constrói um gráfico de pizza Plotly com cores determinísticas por rótulo.
    Categorias conhecidas de tipo/exposição mantêm a mesma cor em todas as abas e
    novas categorias recebem automaticamente cores da paleta sem necessidade de cadastro manual.

    Parâmetros:
        df: DataFrame contendo rótulos e valores das fatias.
        title: Título exibido no gráfico.
        label_col: Nome da coluna de rótulos das fatias.
        value_col: Nome da coluna numérica de valores.
        color_map: Mapa opcional {rotulo: cor_hex} para sobrescrever ou compartilhar cores.

    Retorna:
        Objeto go.Figure configurado para exibição no Streamlit.
    """
    validate_required_columns(
        df=df,
        required_columns=[label_col, value_col],
        chart_name="pie chart",
    )

    ordered_df = df.dropna(subset=[label_col, value_col]).copy()
    ordered_df["_sort_label"] = ordered_df[label_col].astype(str).str.casefold()
    ordered_df = ordered_df.sort_values("_sort_label").drop(columns=["_sort_label"])

    labels = ordered_df[label_col].astype(str).tolist()
    resolved_color_map = build_series_color_map(
        series_names=labels,
        fixed_colors={**PIE_CATEGORY_COLORS, **(color_map or {})},
    )
    slice_colors = [resolved_color_map[label] for label in labels]

    figure = go.Figure()

    figure.add_trace(
        go.Pie(
            labels=ordered_df[label_col],
            values=ordered_df[value_col],
            textinfo="label+percent",
            hole=0,
            sort=False,
            marker=dict(colors=slice_colors),
        )
    )

    formatted_title = title.replace(" (", "<br>(") if " (" in title and "<br>" not in title else title

    layout = build_base_layout(formatted_title)
    layout["height"] = 300
    layout["margin"] = dict(l=16, r=16, t=72, b=46)
    layout["title"] = dict(
        text=formatted_title,
        x=0.5,
        xanchor="center",
        y=0.96,
        yanchor="top",
        font=dict(size=14, color="#3d3a2a"),
    )

    figure.update_layout(**layout)

    return figure


# -------------------------------------------------------------------
# GRÁFICO DE LINHA
# -------------------------------------------------------------------
def build_line_chart(
    df: pd.DataFrame,
    title: str,
    x_col: str,
    y_col: str,
    series_col: str,
    percentual: bool = False,
    color_map: dict[str, str] | None = None,
) -> go.Figure:
    """
    Constrói um gráfico de linha temporal Plotly com ordenação canônica e cores
    padronizadas por nome de série.

    Parâmetros:
        df: DataFrame com os pontos temporais das séries.
        title: Título exibido no gráfico.
        x_col: Nome da coluna do eixo X.
        y_col: Nome da coluna do eixo Y.
        series_col: Nome da coluna que identifica cada série.
        percentual: Define formatação percentual (True) ou monetária (False).
        color_map: Mapa opcional {serie: cor_hex} compartilhado com outros gráficos da aba.

    Retorna:
        Objeto go.Figure configurado para exibição no Streamlit.
    """
    validate_required_columns(
        df=df,
        required_columns=[x_col, y_col, series_col],
        chart_name="line chart",
    )

    figure = go.Figure()
    valid_df = df.dropna(subset=[y_col])
    if valid_df.empty:
        layout = build_base_layout(title)
        layout["height"] = 320
        figure.update_layout(**layout)
        figure.add_annotation(
            text="Sem dados suficientes para exibição",
            showarrow=False,
            font=dict(size=12, color="#8f8a78"),
            xref="paper",
            yref="paper",
            x=0.5,
            y=0.5,
        )
        figure.update_xaxes(visible=False)
        figure.update_yaxes(visible=False)
        return figure

    y_min = valid_df[y_col].min()
    y_max = valid_df[y_col].max()
    y_range = y_max - y_min
    y_padding = max(y_range * 0.2, abs(y_max) * 0.12, 1)

    series_names = sort_series_names(valid_df[series_col].dropna().unique().tolist())
    resolved_color_map = build_series_color_map(
        series_names=series_names,
        fixed_colors=color_map,
    )

    for series_name in series_names:
        series_df = valid_df[valid_df[series_col].astype(str) == series_name]
        color = resolved_color_map[series_name]
        is_reference = is_reference_series(series_name)
        line_style = dict(color=color, dash="dash") if is_reference else dict(color=color)

        if percentual == False:
            figure.add_trace(
                go.Scatter(
                    x=series_df[x_col],
                    y=series_df[y_col],
                    mode="lines+markers+text",
                    name=str(series_name),
                    text=[""] * (len(series_df) - 1) + [format_compact_currency(series_df[y_col].iloc[-1])],
                    textposition="top right",
                    textfont=dict(size=11),
                    line=line_style,
                    marker=dict(color=color),
                )
            )
        else:
            figure.add_trace(
                go.Scatter(
                    x=series_df[x_col],
                    y=series_df[y_col],
                    mode="lines+markers+text",
                    name=str(series_name),
                    text=[""] * (len(series_df) - 1) + [f"{series_df[y_col].iloc[-1]:,.2f}%"],
                    textposition="top right",
                    textfont=dict(size=11),
                    line=line_style,
                    marker=dict(color=color),
                )
            )

    layout = build_base_layout(title)
    layout["height"] = 320
    if percentual == False:
        layout["yaxis"] = {
            **layout["yaxis"],
            "range": [0, y_max + y_padding],
            "tickformat": "~s",
        }
    else:
        layout["yaxis"] = {
            **layout["yaxis"],
            "range": [y_min - y_padding, y_max + y_padding],
        }
    figure.update_layout(**layout)

    return figure



# -------------------------------------------------------------------
# GRÁFICO DE BARRAS AGRUPADAS
# -------------------------------------------------------------------
def build_grouped_bar_chart(
    df: pd.DataFrame,
    title: str,
    x_col: str,
    y_col: str,
    series_col: str,
    percentual: bool = False,
    color_map: dict[str, str] | None = None,
) -> go.Figure:
    """
    Constrói um gráfico de barras agrupadas Plotly com ordenação canônica e cores
    padronizadas por nome de série.

    Parâmetros:
        df: DataFrame com os valores agrupados por período e série.
        title: Título exibido no gráfico.
        x_col: Nome da coluna categórica do eixo X.
        y_col: Nome da coluna numérica do eixo Y.
        series_col: Nome da coluna que identifica cada série.
        percentual: Define formatação percentual (True) ou monetária (False).
        color_map: Mapa opcional {serie: cor_hex} compartilhado com outros gráficos da aba.

    Retorna:
        Objeto go.Figure configurado para exibição no Streamlit.
    """
    working_df = df.copy()
    if x_col == "rotulo_ano" and "rotulo_ano" not in working_df.columns and "ano" in working_df.columns:
        valid_years = pd.to_numeric(working_df["ano"], errors="coerce")
        max_year = valid_years.max()
        working_df["rotulo_ano"] = valid_years.apply(
            lambda y: "YTD" if pd.notna(y) and y == max_year else (str(int(y)) if pd.notna(y) else "")
        )

    validate_required_columns(
        df=working_df,
        required_columns=[x_col, y_col, series_col],
        chart_name="grouped bar chart",
    )

    figure = go.Figure()
    valid_df = working_df.dropna(subset=[y_col])
    if valid_df.empty:
        layout = build_base_layout(title)
        layout["height"] = 320
        figure.update_layout(**layout)
        figure.add_annotation(
            text="Sem histórico suficiente para cálculo de variação",
            showarrow=False,
            font=dict(size=12, color="#8f8a78"),
            xref="paper",
            yref="paper",
            x=0.5,
            y=0.5,
        )
        figure.update_xaxes(visible=False)
        figure.update_yaxes(visible=False)
        return figure

    if "ano" in valid_df.columns:
        valid_df = valid_df.sort_values(by="ano")

    series_names = sort_series_names(valid_df[series_col].dropna().unique().tolist())
    resolved_color_map = build_series_color_map(
        series_names=series_names,
        fixed_colors=color_map,
    )

    for series_name in series_names:
        series_df = valid_df[valid_df[series_col].astype(str) == series_name]
        color = resolved_color_map[series_name]

        if percentual == False:
            figure.add_trace(
                go.Bar(
                    x=series_df[x_col],
                    y=series_df[y_col],
                    name=str(series_name),
                    text=[format_compact_currency(value) for value in series_df[y_col]],
                    textposition="outside",
                    textfont=dict(size=10),
                    cliponaxis=False,
                    marker_color=color,
                )
            )

        else:
            figure.add_trace(
                go.Bar(
                    x=series_df[x_col],
                    y=series_df[y_col],
                    name=str(series_name),
                    text=[f"{value:,.2f}%" for value in series_df[y_col]],
                    textposition="outside",
                    textfont=dict(size=10),
                    cliponaxis=False,
                    marker_color=color,
                )
            )

    layout = build_base_layout(title)
    layout["height"] = 320
    layout["xaxis"] = {
        **layout["xaxis"],
        "type": "category",
    }

    if percentual == False:
        layout["yaxis"] = {
            **layout["yaxis"],
            "tickformat": "~s",
        }

    figure.update_layout(**layout)

    return figure
