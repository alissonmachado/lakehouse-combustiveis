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
sem executar a carga. Para ativar o CD no repositório do GitHub, crie
o ambiente `dev` em **Settings → Environments** e restrinja-o à branch
`main`. Configure nesse ambiente os seguintes valores.

| Tipo | Nome | Valor |
|---|---|---|
| Variável | `DATABRICKS_HOST` | URL do workspace com https |
| Variável | `DATABRICKS_CLIENT_ID` | ID do aplicativo da entidade de serviço |
| Segredo | `DATABRICKS_CLIENT_SECRET` | Segredo OAuth da entidade de serviço |

Conceda à entidade acesso ao workspace e permissão para criar jobs e gravar
os arquivos do bundle. Para executar o pipeline, a identidade do job também
precisa de compute serverless e permissões no Unity Catalog para criar
schemas, tabelas e volumes e ler e gravar os dados. O deploy pessoal e o
da entidade de serviço podem criar jobs separados no modo de desenvolvimento.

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