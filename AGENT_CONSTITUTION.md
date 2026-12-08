# AGENT_CONSTITUTION.md

> Documento mandatório de governança, diretrizes de arquitetura e regras de implementação para agentes de IA atuando no repositório **Investment Visualizer**.

---

## 1. Convenção Fundamental de Governança

### 1.1 Regra de Ouro do Repositório
Toda e qualquer IA que atuar neste repositório DEVE, obrigatoriamente, ao alterar código, pipeline, regras de negócio, transformações das camadas (Bronze, Silver, Gold), lógica de métricas financeiras ou componentes do dashboard:
1. **Verificar a integridade deste documento (`AGENT_CONSTITUTION.md`)** e atualizá-lo para que ele continue refletindo com 100% de exatidão o estado operacional e técnico do projeto.
2. **Manter o isolamento de dados privados:** Nunca inserir dados patrimoniais reais, valores confidenciais, notas particulares ou nomes de arquivos de rascunho local neste documento. Use sempre exemplos sintéticos e schemas canônicos baseados em `data/bronze/dummy.csv`.

### 1.2 Convenção de Implementação de Funções
Para toda função criada, refatorada ou estendida no repositório:
* **Docstring Obrigatória:** Descrever com clareza a responsabilidade, regras de negócio/fórmulas aplicadas, parâmetros de entrada e estrutura de retorno.
* **Retorno por Variável Intermediária:** O resultado da função deve sempre ser atribuído a uma variável nomeada antes da instrução de retorno (ex: `df_result = ...` seguido de `return df_result`), facilitando leitura, depuração e inspeção em runtime.

---

## 2. Visão Geral e Stack Tecnológica

O **Investment Visualizer** é um sistema em Python para consolidação, enriquecimento e acompanhamento de carteiras de investimentos a partir de arquivos de posições periódicas.

### Stack Tecnológica
* **Python**: Versão `>=3.11,<3.12`.
* **Apache Spark / PySpark**: Processamento distribuído local (`local[1]`, driver memory conservador de 4GB). Empregado para garantir robustez analítica, paralelismo controlado e estudo de arquiteturas de dados corporativas em escala pessoal.
* **Pandas**: Gestão do cache local de cotações e conversões intermediárias pontuais.
* **yfinance**: Coleta de preços de fechamento históricos da B3.
* **Streamlit**: Interface web analítica multipage com roteamento via `st.navigation`.
* **Plotly**: Visualizações interativas (gráficos de linha temporal, barras agrupadas e pizza).

---

## 3. Estrutura Canônica de Diretórios

```text
investment-visualizer/
├── AGENT_CONSTITUTION.md         # [ESTE ARQUIVO] Leis de governança e arquitetura para IA
├── README.MD                     # Documentação de apresentação e manual de inicialização
├── pyproject.toml                # Metadados do projeto, dependências e comandos CLI
├── app/                          # Aplicação Streamlit (Interface de Usuário)
│   ├── streamlit_app.py          # Entrypoint da UI, roteador global e seletor de competência
│   ├── commands.py               # Funções de inicialização via CLI (iv-run, iv-app)
│   ├── components/
│   │   ├── charts.py             # Componentes de gráficos Plotly (linha, barras, pizza)
│   │   └── commons.py            # Componentes visuais compartilhados, cards e estilos
│   ├── config/
│   │   └── pages.py              # Catálogo de páginas e escopos institucionais
│   ├── pages/
│   │   ├── home.py               # Visão consolidada geral da carteira
│   │   ├── aportes.py            # Matriz anual e histórico consolidado de aportes
│   │   ├── page_1.py             # Visão específica da instituição 1
│   │   ├── page_2.py             # Visão específica da instituição 2
│   │   ├── page_3.py             # Visão específica da instituição 3
│   │   └── page_4.py             # Visão específica da instituição 4
│   └── static/                   # Tipografia (SpaceGrotesk e SpaceMono)
├── data/                         # Camadas de dados locais (ignoradas no controle de versão)
│   ├── bronze/
│   │   ├── economias.csv         # Entrada de dados brutos a processar
│   │   ├── dummy.csv             # Conjunto de dados sintéticos mantido no Git como referência
│   │   └── history/              # Histórico de entradas brutas arquivadas pós-execução
│   ├── silver/
│   │   ├── snapshots/            # Snapshots particionados limpos e tipados
│   │   ├── tickers_cache/        # Cache persistente de cotações B3 (Parquet e CSV)
│   │   ├── tickers_cache_backup/ # Backup automático do último cache de cotações válido
│   │   └── cdi_cache/            # Cache persistente do CDI diário BCB SGS 12 (Parquet e CSV)
│   └── gold/
│       └── YYYYMM/               # Partições mensais com os 10 datasets prontos para a UI
├── infra/
│   └── spark_utils.py            # Sessão PySpark e normalização numérica pt-BR
└── pipelines/                    # Engenharia de Pipelines ETL
    ├── run_pipeline.py           # Orquestrador mestre funcional ("Sumário do Livro")
    ├── bronze/
    │   └── ingestion.py          # Leitura do CSV bruto, normalização de cabeçalhos e arquivamento
    ├── shared/
    │   ├── logging_utils.py      # Padronização de logs e coletor de avisos da execução
    │   └── partition_handler.py  # Gestão de partição e gravação por camada
    ├── silver/
    │   ├── transformations.py    # Pipeline Silver: funções puras (resumo, normalização, tipagem, validação)
    │   ├── tickers.py            # Integração com Yahoo Finance e gestão de cache
    │   └── cdi.py                # Integração com API BCB (SGS Série 12 — CDI) e gestão de cache
    └── gold/
        ├── metrics_builders.py   # Cálculos matemáticos puros e builders analíticos por domínio
        └── gold_metrics.py       # Orquestrador analítico (transform_gold) e persistência (save_gold_snapshots)
```

---

## 4. Comandos de Linha de Comando (CLI)

Registrados no `pyproject.toml` e implementados em `app/commands.py`:

| Comando | Função Python | Comportamento |
| :--- | :--- | :--- |
| `iv-run` | `iv_run()` | Executa o pipeline ETL completo e, em seguida, abre o Streamlit |
| `iv-app` | `iv_app()` | Inicia exclusivamente o servidor do dashboard Streamlit |
| `python -m pipelines.run_pipeline` | `run_pipeline()` | Executa apenas o pipeline de dados de ponta a ponta |

---

## 5. Pipeline ETL (Medallion Architecture Funcional)

```mermaid
flowchart TD
    A["Bronze: data/bronze/economias.csv"] --> B["load_bronze_input()"]
    B --> C["transform_silver()"]
    C --> D["tickers.py (Yahoo Finance + Cache Local)"]
    D --> C
    C --> D2["cdi.py (API BCB SGS 12 + Cache Local)"]
    D2 --> C
    C --> E["save_silver_snapshot()"]
    C --> F["transform_gold()"]
    F --> G["metrics_builders.py (4 Builders de Domínio + TWR)"]
    G --> F
    F --> H["save_gold_snapshots() (10 datasets)"]
    H --> I["archive_bronze_input()"]
    H --> J["Streamlit UI (Leitura direta dos CSVs Gold)"]
```

### 5.1 Camada Bronze (`pipelines/bronze/ingestion.py`)
* **Arquivo esperado:** `data/bronze/economias.csv` (contendo os lançamentos históricos até a data de corte).
* **Contrato de colunas:** `timestamp`, `data_apuracao`, `instituicao_fin`, `resumo`, `aporte`.
* **Normalização In-place:** Detecta e renomeia automaticamente cabeçalhos originários do Google Forms/Excel.
* **Identificador de Linha:** Adiciona `bronze_row_id` com `monotonically_increasing_id()`.
* **Formato do campo `resumo`** (multilinha, delimitado por pipe `|`):
  ```text
  tipo | nome | qtd | preco_medio | preco_atual
  ```
  - `tipo = "stock"`: O `preco_atual` pode vir em branco para busca automática de cotação.
  - Demais classes (renda fixa, fundos, cripto): O `preco_atual` deve vir informado no registro.
* **Arquivamento (`archive_bronze_input`):** Concluída a pipeline com sucesso, o arquivo de entrada é movido para `data/bronze/history/{YYYYMM}_economias.csv`.

### 5.2 Camada Silver (`pipelines/silver/transformations.py`)
1. **Explosão do Resumo:** A célula multilinha de cada instituição é desdobrada em linhas unitárias de investimento.
2. **Validação Estrita:** Cada linha gerada precisa conter rigorosamente os 5 campos esperados. Linhas vazias são descartadas; linhas com ausência de campos mandatórios abortam a execução com `ValueError`.
3. **Normalização pt-BR:** Conversão padronizada de números com vírgula e ponto para formato decimal numérico (`1.234,56` $\rightarrow$ `1234.56`).
4. **Enriquecimento Temporal:** Derivação de `ano`, `mes_num` e `mes` textual.
5. **Regras de Negócio de Tipagem:**
   - Fundos imobiliários são normalizados para `tipo = "stock"`.
   - Reservas de liquidez declaradas explicitamente com `tipo` em `("reserva", "reserva de emergencia", "reserva de emergência", "caixinha")` recebem `metodo_retorno = "cdi"` e são normalizadas para `tipo = "renda fixa"` (para manter a distribuição nos gráficos de pizza); todos os demais ativos (incluindo CDBs/títulos de renda fixa convencionais, mesmo com "CDI" no nome) recebem `metodo_retorno = "cota"`.
   - Criptoativos e tickers listados em `INTERNATIONAL_TICKERS` recebem `exposicao = "internacional"`; demais recebem `"nacional"`.
6. **Imutabilidade Histórica, Cotações e Cache (`pipelines/silver/tickers.py` e `transformations.py`):**
   - **Imutabilidade de Meses Consolidados:** Antes de consultar o Yahoo Finance, `_apply_immutable_historical_prices` reaproveita automaticamente o `preco_atual` dos snapshots Silver de partições anteriores (`< partição corrente`) para todas as posições com `data_apuracao < MAX(data_apuracao)` sem preço informado no Bronze, impedindo alterações retroativas em meses já fechados.
   - **Busca Restrita ao Mês Corrente:** `get_tickers_price` consulta no Yahoo Finance via `yfinance` (sufixo `.SA`, lookback de 7 dias) **exclusivamente** os tickers de ações sem preço na `MAX(data_apuracao)`.
   - **Cache com Salvaguarda:** `handler_tickers_cache` atualiza `data/silver/tickers_cache/` deduplicando por `(ticker, data_preco)` e grava automaticamente uma cópia de segurança em `data/silver/tickers_cache_backup/` antes de cada substituição.
   - **Join Exato + Fallback Temporal Seguro:** Aplica primeiro o join exato por `(ticker, data_apuracao)`; para posições ainda sem preço, utiliza o cache mais próximo com `cache.data_apuracao <= data_apuracao` (priorizando sempre datas passadas/iguais para nunca contaminar meses anteriores com cotações futuras).
7. **CDI Oficial e Cache (`pipelines/silver/cdi.py`):**
   - Acionado exclusivamente quando existem posições com `metodo_retorno = "cdi"` no dataset Silver (caso contrário, `cdi_periodo_pct` é projetada como nula sem chamadas externas).
   - Consulta a API pública REST do Banco Central do Brasil (SGS Série 12 — CDI diário): `https://api.bcb.gov.br/dados/serie/bcdata.sgs.12/dados?formato=json&dataInicial=dd/MM/yyyy&dataFinal=dd/MM/yyyy` (com busca incremental, janelas de até 5 anos e fallback gracioso via cache local).
   - Persiste o cache em `data/silver/cdi_cache/` (`cdi_cache.parquet` e `cdi_cache.csv`), deduplicado por `data_cdi`.
   - Calcula `cdi_periodo_pct` para cada intervalo consecutivo $(d_{t-1}, d_t]$:
     $$\text{CDI}_{(d_{t-1}, d_t]}(\%) = \left(\prod_{d \in (d_{t-1}, d_t]} \left(1 + \frac{\text{taxa\_diaria}_d}{100}\right) - 1\right) \times 100$$
8. **Validação Final:** Se qualquer posição permanecer com `preco_atual` ou `valor_total` nulo, a pipeline é imediatamente abortada.

---

## 6. Camada Gold e Modelagem Financeira (`pipelines/gold/gold_metrics.py`)

A camada Gold processa o snapshot Silver gerado e entrega **10 datasets** modelados para consumo imediato pela interface do usuário.

### 6.1 Regra da Foto Full da Carteira Atual
* **Problema Resolvido:** Quando um ativo deixa de ser informado em um mês recente (venda total ou remoção da carteira), ele não pode ser trazido de meses passados ("ativo fantasma").
* **Implementação Técnica:** A identificação dos ativos atuais (`df_dados_atuais` e `df_val_atual_page`) utiliza janela particionada estritamente por instituição, ordenando por data decrescente:
  ```python
  latest_inst_window = Window.partitionBy("instituicao_fin").orderBy(F.col("data_apuracao").desc())
  df_dados_atuais = (
      df_silver
      .withColumn("_rank", F.dense_rank().over(latest_inst_window))
      .filter(F.col("_rank") == 1)
      .drop("_rank")
  )
  ```
* **Efeito:** Apenas os ativos que figuram expressamente no último registro de cada instituição compõem a tabela de posições e os gráficos de pizza.

### 6.2 Rentabilidade Mensal Unificada por Cota e CDI (`build_monthly_asset_returns`)
* **Problema Resolvido:** Aportes/resgates não registrados, compras/vendas parciais de cotas e rebalanceamentos entre corretoras distorciam a variação percentual quando calculada sobre o saldo total em reais, gerando também divergência entre a Home (`home_linha`) e a aba da instituição (`instituicao_linha`).
* **Regra por Ativo Individual:**
  - **Ativos convencionais (`metodo_retorno == 'cota'`):** variação exclusiva do preço unitário/cota:
    $$r_{i, t} = \frac{\text{preço\_atual}_{i, t} - \text{preço\_atual}_{i, t-1}}{\text{preço\_atual}_{i, t-1}} \times 100$$
  - **Reservas de liquidez (`metodo_retorno == 'cdi'`):** rendimento composto oficial do CDI no intervalo $(d_{t-1}, d_t]$ (`cdi_periodo_pct`), preservando o saldo real nos gráficos absolutos sem contaminar os percentuais com depósitos ou saques na reserva.
* **Regra para Consolidados Mensais (Instituição `ALL` e Home `ALL`):** Média ponderada pelo patrimônio de cada ativo no período anterior ($t-1$):
  $$r_{\text{consolidado}, t} = \frac{\sum_i \left(\text{valor\_total}_{i, t-1} \times r_{i, t}\right)}{\sum_i \text{valor\_total}_{i, t-1}}$$
* **Paridade Garantida:** `home_linha` (por instituição e `ALL`), `home_botoes` e `instituicao_linha` (`ALL`) consomem a mesma base unificada (`build_monthly_asset_returns`), exibindo exatamente o mesmo percentual mensal em todo o dashboard.

### 6.3 Rentabilidade Anual / YTD por TWR Composto (`get_annual_twr_variation`)
* **Problema Resolvido:** Unifica o acumulado anual/YTD de carteiras, instituições e reservas de liquidez com a rentabilidade mensal ponderada, eliminando falsos lucros/prejuízos em rebalanceamentos entre corretoras e garantindo transição exata na virada de ano civil.
* **Fórmula Adotada (Time-Weighted Return — TWR):**
  $$\text{TWR}_{\text{ano}}(\%) = \left(\prod_{m \in \text{ano}} \left(1 + \frac{r_m}{100}\right) - 1\right) \times 100$$
* **Escopos Aplicados:**
  - `home_barras` (`ALL` e por instituição).
  - `instituicao_barras` para o consolidado `ALL` da instituição e para ativos individuais com `metodo_retorno == 'cdi'`.
  - Ativos individuais convencionais (`metodo_retorno == 'cota'`) em `instituicao_barras` continuam usando `get_annual_asset_variation` (variação da cota no ano).

### 6.4 Tabela Detalhada de Investimentos (`instituicao_label`)
* **Regra de Exibição:** Na tabela detalhada de cada instituição, a coluna `Var. %` representa o **retorno acumulado da posição desde a aquisição em relação ao preço médio**:
  $$\text{Retorno da Posição (\%)} = \frac{\text{valor\_total} - \text{preço\_entrada}}{\text{preço\_entrada}} \times 100 = \frac{\text{preço\_atual} - \text{preço\_médio}}{\text{preço\_médio}} \times 100$$
  onde $\text{preço\_entrada} = \text{qtd} \times \text{preço\_médio}$.

### 6.5 Escada de Aportes nos Gráficos de Absolutos (`Capital Investido`)
* **Problema Resolvido:** No gráfico temporal de valores absolutos (R$), o investidor precisa distinguir visualmente o patrimônio flutuante de mercado do capital que efetivamente saiu do bolso ao longo do tempo.
* **Fórmula Adotada (Opção 2 — Escada de Aportes):**
  $$\text{Capital Aportado}_0 = V_0 \quad (\text{patrimônio inicial de partida no mês } t=0)$$
  $$\text{Capital Aportado}_t = \text{Capital Aportado}_{t-1} + \text{Aporte}_t \quad (\text{para } t \ge 1)$$
* **Implementação:** Função `get_cumulative_capital` em `metrics_builders.py`.
* **Escopos e Comportamento Visual:**
  - **Na Home (`home_linha`):** Série adicional identificada por `instituicao_fin = 'Capital Investido'`, refletindo o capital acumulado consolidado da carteira com `variacao_percentual = None`.
  - **Na Instituição (`instituicao_linha`):** Série adicional identificada por `nome = 'Capital Investido'`, particionada por `instituicao_fin`, refletindo o capital acumulado de cada instituição com `variacao_percentual = None`.
  - **Componente de Gráfico (`build_line_chart` em `charts.py`):** A série `Capital Investido` é estilizada automaticamente com linha tracejada (`dash="dash"`), servindo como régua visual do capital investido. Nos gráficos de percentuais, séries sem variação numérica são ignoradas defensivamente, sem poluição de `nan%`.
  - **Isolamento de Datasets:** Os datasets pontuais (`home_botoes`, `instituicao_label` e barras anuais) são gerados antes do acoplamento dessa série, garantindo total isolamento das tabelas de ativos e atalhos.

### 6.6 Dinâmica de Anos Consolidados, YTD e Cálculo Anual nos Gráficos de Barras (`rotulo_ano`)
* **Problema Resolvido:** O ano corrente em andamento não representa um ciclo de 12 meses fechado; além disso, carteiras ou ativos iniciados no primeiro ano da base não possuem fechamento do ano anterior (`lag` nulo), o que impedia a apuração da rentabilidade acumulada no ano (Year-To-Date).
* **Regra de Rotulagem Dinâmica (`rotulo_ano`):**
  - `rotulo_ano = "YTD"` para o ano corrente (`ano == max_ano`).
  - `rotulo_ano = str(ano)` para qualquer ano civil já encerrado (`ano < max_ano`).
  - **Transição Automática:** Quando o primeiro mês de um novo ano (ex: 2027) for processado, o ano anterior (2026) torna-se automaticamente encerrado, congelando sua barra como `"2026"` consolidado, enquanto o novo ano assume a barra `"YTD"`.
* **Regra Matemática — Consolidado, Instituições e Reservas CDI (`get_annual_twr_variation`):**
  - Aplicada em `home_barras` (`ALL` e por instituição), na série consolidada `ALL` de `instituicao_barras` e em ativos individuais com `metodo_retorno == 'cdi'`.
  - Compõe os retornos mensais ponderados ($r_m$) dentro do ano civil avaliado via TWR:
    $$\text{TWR}_{\text{ano}}(\%) = \left(\prod_{m \in \text{ano}} \left(1 + \frac{r_m}{100}\right) - 1\right) \times 100$$
  - **Virada de ano automática:** o primeiro mês do ano novo ($a$) já calcula $r_m$ sobre o fechamento do ano anterior ($a-1$), garantindo acumulação exata sobre a base de fechamento do ano passado.
  - **Histórico insuficiente (nenhum retorno mensal válido no ano):** Retorna `None` (`NaN`).
* **Regra Matemática — Ativos Individuais (`get_annual_asset_variation`):**
  - Aplicada em `instituicao_barras` para ativos individuais (`nome != 'ALL'`), medindo exclusivamente a oscilação da **cota/preço unitário (`preco_atual`)** para evitar distorções de novas compras ou vendas parciais de cotas:
    $$\text{Variação Anual da Cota (\%)} = \frac{P_{\text{fechamento}, a} - P_{\text{base}}}{P_{\text{base}}} \times 100$$
  - **Anos com histórico anterior:** $P_{\text{base}}$ corresponde ao `preco_atual` de fechamento do ano anterior ($a-1$).
  - **Ano de entrada do ativo (sem ano anterior):** $P_{\text{base}}$ corresponde ao primeiro `preco_atual` registrado para o ativo naquele ano (desde que exista mais de uma data de apuração).
  - **Ativo com apenas 1 data de apuração:** Retorna `None` (`NaN`).
* **Comportamento nos Gráficos (`app/components/charts.py`):**
  - Nos **Absolutos** (`valor_total`): Exibe o último snapshot apurado de cada ano (ex: `2025` e `YTD`).
  - Nos **Percentuais** (`variacao_percentual`): Registros com variação `NaN` (ex: ativos recém-adquiridos com apenas 1 snapshot) são filtrados defensivamente, mantendo apenas barras com retornos válidos.
  - **Estado Vazio Elegante e Retrocompatibilidade de Time Travel:** Caso todas as séries filtradas possuam valores nulos (`valid_df.empty`), tanto `build_grouped_bar_chart` quanto `build_line_chart` aplicam `build_base_layout(title)`, ocultam os eixos numéricos e exibem uma anotação centralizada (`"Sem histórico suficiente para cálculo de variação"` nas barras e `"Sem dados suficientes para exibição"` nas linhas). Adicionalmente, ao ler snapshots Gold históricos anteriores à criação de `rotulo_ano`, `build_grouped_bar_chart` deriva `rotulo_ano` dinamicamente a partir de `ano` (`"YTD"` para o maior ano do snapshot e `str(ano)` para os anteriores), mantendo o Time Travel funcional.

### 6.7 Padronização Dinâmica de Cores e Ordenação nos Gráficos (`app/components/charts.py`)
* **Problema Resolvido:** Atribuir cores pelo índice de aparição no DataFrame (`unique()`) fazia a mesma série (ativo ou instituição) trocar de cor entre gráficos de linha e barra, entre seções de Absolutos e Percentuais (quando séries com `NaN` eram descartadas) e nos gráficos de pizza entre abas.
* **Arquitetura Implementada (Zero Hardcoding de Ativos/Instituições):**
  - **Paleta Estendida:** `CHART_COLORS` possui 16 cores harmônicas ao tema do app (com rotação circular segura acima de 16 séries), evitando colisões em instituições com muitos ativos.
  - **Cores Estruturais e Semânticas Reservadas:**
    - `SPECIAL_SERIES_COLORS`: `ALL` (cor primária `#cb785c`) e `Capital Investido` (cinza-azulado `#607580` tracejado), reservadas exclusivamente para essas séries.
    - `PIE_CATEGORY_COLORS`: cores fixas para as categorias canônicas do schema Silver (`stock`, `renda fixa`, `cripto`, `nacional`, `internacional`), com atribuição dinâmica automática caso novas categorias surjam no futuro.
  - **Mapa Dinâmico por Página (`collect_series_names` + `build_series_color_map`):**
    - Cada página (`home.py`, `aportes.py`, `page_1.py`..`page_4.py`) gera um único `color_map` sobre a união de todas as séries dos datasets da aba **antes** de filtros temporais e remoção de `NaN`s, repassando esse mapa para todos os gráficos de linha e barra da aba.
    - Novas instituições ou novos investimentos adicionados em `data/bronze/economias.csv` recebem cores automaticamente de forma determinística (ordem canônica: `ALL` primeiro, séries em ordem alfabética case-insensitive, `Capital Investido` por último), sem exigir edição de código.
    - A página `aportes.py` compartilha o mesmo universo de instituições de `home_barras` quando disponível, garantindo paridade de cores entre Home e Aportes.

### 6.8 Catálogo dos 10 Datasets Gold

Gerados na pasta `data/gold/{YYYYMM}/` no formato `{YYYYMM}_gold_{nome}_snapshot.csv`:

| # | Identificador | Escopo Temporal e Agrupamento | Consumo no Dashboard |
|---|---|---|---|
| 1 | `home_linha` | Mensal: consolidado `ALL`, por instituição e `Capital Investido` | Gráfico temporal da Home (valores absolutos, rentabilidade Opção A e escada de aportes) |
| 2 | `home_botoes` | Último mês: `ALL` e por instituição | Botões de atalho da Home com valor total e rentabilidade recente |
| 3 | `home_barras` | Anual: `ALL` e por instituição (com `rotulo_ano`: consolidado vs `YTD`) | Gráfico anual consolidado deduzindo aportes anuais |
| 4 | `aportes_linha` | Mensal: `ALL` e por instituição | Gráfico temporal de evolução dos aportes realizados |
| 5 | `aportes_barras` | Anual: `ALL` e por instituição | Gráfico anual de barras de aportes |
| 6 | `pizza_expo` | Última foto: Nacional vs Internacional | Gráficos de distribuição por exposição geográfica |
| 7 | `pizza_tipo` | Última foto: Stock, Cripto, Renda Fixa | Gráficos de distribuição por classe de ativo |
| 8 | `instituicao_linha` | Mensal: por ativo individual, `ALL` e `Capital Investido` | Gráfico de evolução na tela da instituição (oscilação de cota, rentabilidade ponderada e escada de aportes) |
| 9 | `instituicao_label` | Última foto: detalhamento por ativo | Tabela de investimentos da instituição com preço médio, cota e retorno acumulado |
| 10 | `instituicao_barras` | Anual: por ativo individual e `ALL` (com `rotulo_ano`: consolidado vs `YTD`) | Gráficos anuais de barras na tela da instituição |

---

## 7. Diretrizes de Privacidade e Dados Locais

1. **Separação Rígida entre Código e Dados Pessoais:**  
   O repositório é concebido para ser compartilhado publicamente como demonstração de engenharia de dados e governança de agentes.
2. **Política de `.gitignore`:**  
   Todas as saídas analíticas geradas, históricos e entradas contendo registros reais de patrimônio em `data/**` (exceto o arquivo sintético de teste `data/bronze/dummy.csv`) permanecem estritamente ignoradas no controle de versão.
3. **Massa de Teste Canônica:**  
   Qualquer teste funcional ou demonstração automatizada deve se basear na massa mockada `data/bronze/dummy.csv`, executável com:
   ```powershell
   python -c "from pipelines.run_pipeline import run_pipeline; run_pipeline('data/bronze/dummy.csv')"
   ```
