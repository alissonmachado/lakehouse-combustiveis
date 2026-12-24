# Lakehouse de Combustíveis

Pipeline na Databricks que transforma a pesquisa de preços da ANP em tabelas
confiáveis para responder: **onde o combustível está mais caro e como isso
muda ao longo do tempo?**

## Arquitetura

```mermaid
flowchart LR
    A[ANP: ZIP semestral] --> B[Volume landing]
    B --> C[Bronze: texto original]
    C --> D{Regras de qualidade}
    D -->|válidas| E[Silver: dados tipados]
    D -->|inválidas| F[Quarentena com motivo]
    E --> G[Gold: dimensão, fato e agregado]
    G --> H[SQL e dashboards]
```

| Componente | Papel |
|---|---|
| Unity Catalog | Organiza schemas, tabelas, volume e permissões |
| Apache Iceberg | Formato das tabelas gerenciadas |
| PySpark e SQL | Transformação dos dados |
| Databricks Jobs | Executa bronze, silver e gold em ordem |
| Databricks Bundles | Mantém o job versionado como código |
| GitHub Actions | Testa o pipeline e publica o job em dev |

## Regras do projeto

### Ingestão
| Regra | Descrição |
|---|---|
| I1 | O semestre segue o formato `AAAA-01` ou `AAAA-02`. |
| I2 | O ZIP original é preservado e só é baixado se ainda não existir. |
| I3 | A carga para se faltar uma coluna obrigatória. |
| I4 | A bronze guarda os valores como texto, com arquivo e horário da carga. |

### Limpeza
| Regra | Descrição |
|---|---|
| L1 | Datas `dd/mm/aaaa` viram `DATE`. |
| L2 | A vírgula decimal vira ponto e o preço vira `DECIMAL(10,3)`. |
| L3 | O CNPJ perde a pontuação e aceita letras, como no novo formato. |
| L4 | Município, UF, região, produto e bandeira ficam em maiúsculas. |

### Qualidade
| Regra | A linha vai para a quarentena quando |
|---|---|
| Q1 | A data está ausente ou não existe. |
| Q2 | O preço está ausente, não é número ou não é maior que zero. |
| Q3 | O CNPJ não tem 14 caracteres. |
| Q4 | O produto está vazio. |
| Q5 | A UF não é uma das 27 siglas brasileiras. |

- **Q6:** acima de 1% de rejeição, o job falha e a silver não é alterada.
- **Q7:** a quarentena guarda o motivo e os valores originais de data e preço.

### Negócio
| Regra | Descrição |
|---|---|
| N1 | Linhas com mesmo CNPJ, produto, unidade, data e preço contam uma vez. |
| N2 | A dimensão usa o cadastro mais recente de cada revenda. |
| N3 | O preço médio é a média simples das coletas, sem ponderar por volume. |
| N4 | Produtos com unidades diferentes nunca são misturados. |
| N5 | Médias com menos de 30 coletas são sinalizadas. |

### Reprocessamento
- **R1:** repetir um semestre substitui os dados dele, sem duplicar.
- **R2:** a gold é recalculada por completo a partir da silver.

## Tabelas

| Tabela | Uma linha representa |
|---|---|
| `combustiveis_bronze.precos` | Uma linha do CSV original |
| `combustiveis_silver.precos` | Um preço válido coletado |
| `combustiveis_silver.precos_rejeitados` | Uma linha rejeitada, com motivo |
| `combustiveis_gold.dim_revenda` | Um posto revendedor |
| `combustiveis_gold.fato_preco` | Um preço distinto por posto, produto, unidade e data |
| `combustiveis_gold.preco_mensal_uf` | Um mês, UF, produto e unidade |

## Como rodar

Você precisa de uma conta [Databricks](https://www.databricks.com) com Unity
Catalog e da Databricks CLI.

```bash
databricks auth login --host https://SEU-WORKSPACE
databricks bundle validate
databricks bundle deploy
databricks bundle run combustiveis
```

Para carregar outro semestre:

```bash
databricks bundle run combustiveis --params semestre=2025-02
```

Se o workspace não puder acessar o site da ANP, a primeira execução cria o
volume `combustiveis_bronze.landing` e informa o link. Baixe o ZIP, envie-o
para o volume sem mudar o nome e execute de novo.

## Consulta de exemplo

```sql
SELECT uf, preco_medio, amostras
FROM workspace.combustiveis_gold.preco_mensal_uf
WHERE produto = 'GASOLINA'
  AND amostra_suficiente
  AND mes = (SELECT max(mes) FROM workspace.combustiveis_gold.preco_mensal_uf)
ORDER BY preco_medio DESC;
```

## Resultados

Carga do 1º semestre de 2026, com coletas de 01/01 a 30/06:

| Indicador | Valor |
|---|---:|
| Linhas lidas | 422.412 |
| Linhas rejeitadas | 0 |
| Linhas válidas | 422.412 |
| Postos | 7.963 |
| Tempo do job | 1min36s |

### Onde a gasolina estava mais cara em junho de 2026

| UF | Preço médio (R$/litro) | Coletas |
|---|---:|---:|
| RR | 7,68 | 75 |
| AC | 7,46 | 48 |
| RO | 7,36 | 266 |
| … | … | … |
| DF | 6,46 | 214 |
| RS | 6,44 | 1.517 |
| MG | 6,36 | 2.232 |

A diferença entre Roraima e Minas Gerais era de **R$ 1,31 por litro
(20,7%)**. Os três maiores preços são da região Norte, mas o Amapá ficou entre
os cinco menores.

Os valores são médias simples de 20.390 coletas de gasolina comum. RR, AC e AP
têm menos de 100 coletas cada, então suas médias são menos precisas.

## Testes

Os testes cobrem conversões, regras Q1 a Q5, colunas obrigatórias e formato do
semestre. Use Python 3.11 e Java 17:

```bash
pip install -r requirements-dev.txt
python -m pytest
```

## CI e CD com GitHub Actions

O workflow em `.github/workflows/ci-cd.yml` executa os
testes PySpark em pushes e pull requests. A CI dispensa
credenciais e confere se os notebooks do bundle existem.

Após a CI passar em um push na branch `main`, o CD
valida e publica o bundle no destino `dev`. A publicação atualiza o job
sem executar a carga. Em **Settings ? Environments**, restrinja o ambiente
`dev` ? branch `main`. Cadastre os dois segredos no reposit?rio em
**Settings ? Secrets and variables ? Actions ? New repository secret**.

| Segredo | Valor |
|---|---|
| `DATABRICKS_HOST` | URL base do workspace com https, sem caminho ou par?metros |
| `DATABRICKS_TOKEN` | Token de acesso pessoal (PAT) do Databricks |

O deploy usa as permiss?es do titular do token para criar jobs e gravar os
arquivos do bundle. Para executar a carga, a identidade do job precisa de
compute serverless e permiss?es no Unity Catalog para criar schemas,
tabelas e volumes e ler e gravar dados.

## Estrutura

```text
databricks.yml        job e parâmetros
src/lakehouse.py      regras testáveis
src/01_bronze.py      ingestão
src/02_silver.py      limpeza e qualidade
src/03_gold.py        modelo analítico
tests/                testes das regras
```

## Limitações

- A pesquisa da ANP é uma amostra e não cobre todos os postos.
- Os preços são nominais, sem correção pela inflação.
- A troca de um semestre usa `DELETE` e `INSERT`. Se falhar entre os dois, é
  preciso executar o job de novo.
- O semestre é informado manualmente, sem agendamento.

## Próximos passos

- Dashboard com evolução e comparação entre estados.
- Identificação automática de novos arquivos da ANP.
- Previsão de preços com MLflow.

## Fonte

[Série Histórica de Preços de Combustíveis, ANP](https://www.gov.br/anp/pt-br/centrais-de-conteudo/dados-abertos/serie-historica-de-precos-de-combustiveis)