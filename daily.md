# Daily — Databricks medallion (AdventureWorks)

Diário de estudo e projeto: DABs + Terraform + CI/CD no GitHub + Databricks.
Uma seção por dia, e dentro dela uma subseção por PR (PRs parecidos viram uma só).

## Índice

- [2026-10-14 e 2026-10-16: bundle inicial](#2026-10-14-e-2026-10-16--bundle-inicial)
- [2026-11-01: primeiro pipeline, CI/CD e deploy](#2026-11-01--primeiro-pipeline-cicd-e-deploy)
- [2026-11-06: Terraform, seeder e CI](#2026-11-06--terraform-seeder-e-ci)
- [2026-11-07: bind, dedup, options, regras de domínio e permissões](#2026-11-07--bind-dedup-options-regras-de-domínio-e-permissões)
- [2026-11-10: orquestrador e ajustes de endereço](#2026-11-10--orquestrador-e-ajustes-de-endereço)
- [2026-11-14 e 2026-11-15: novo workspace de prd](#2026-11-14-e-2026-11-15--novo-workspace-de-prd)
- [2026-11-16 a 2026-11-22: prd no ar, histórico limpo e domínio HR](#2026-11-16-a-2026-11-22--prd-no-ar-histórico-limpo-e-domínio-hr)
- [2026-11-27: domínio buyer](#2026-11-27--domínio-buyer)
- [2026-11-28: regions, CI e landing do prd via Delta Sharing](#2026-11-28--regions-ci-e-landing-do-prd-via-delta-sharing)

## Como consolidar no fim do dia

Copie o modelo, preencha e cole no fim do arquivo. Datas em horário local (UTC-3).

```markdown
## AAAA-MM-DD — tema do dia

### PR #N (+ #M, se forem parecidos) — título curto
- **O que mudou:**
- **Motivo:**
- **Erros e correções:**
  - erro → causa → correção
- **O que aprendi:**
- **O que melhorar:**
```

---

## 2026-10-14 e 2026-10-16 — bundle inicial

Poucos detalhes: o histórico desta conversa começa depois. Fica só o que o Git registra.

### PR #1 e #2 — projeto inicial e primeira configuração
- **O que mudou:** bundle `dev_platform` criado com o template `default-python` (14/10). Depois, ajustes de configuração do Databricks e renomeação de variáveis no `databricks.yml` (16/10).
- **Motivo:** ter um ponto de partida de DABs para treinar deploy.
- **O que melhorar:** anotar o motivo de cada decisão no dia em que ela acontece. Aqui já não dá para reconstruir.

---

## 2026-11-01 — primeiro pipeline, CI/CD e deploy

### PR #3 + #4 + #5 — pipeline medalhão do customer, CI/CD e deploy serverless
- **O que mudou:**
  - Padrão de projeto: um `Pipeline` único com Reader, Transformers e Writer injetados (Strategy). Uma factory por transição de camada: `landing → raw` e `raw → trusted`.
  - Transformers genéricos em `transformers/` e regras de domínio em `domains/customer/`.
  - Entrypoints finos, jobs por camada, um orquestrador com `run_job_task` e `depends_on`.
  - CI (validate + testes) e CD (deploy em `-t prod` no push para `main`), com o service principal `sp_databricks_bundle` recriado e as secrets no GitHub.
  - 3 testes baratos: transformação com DataFrame pequeno, contrato de schema e composição.
  - Trabalho dessa data que só entrou no `main` pelo PR #32: `.gitignore` reescrito, taxonomia de tags (`conf/data_tags.yml` + função que aplica as tags) e README.
- **Motivo:** o primeiro deploy integrado de ponta a ponta da tabela customer em prod, com regras de negócio separadas das genéricas e uma ordem clara entre camadas.
- **Erros e correções:**
  - `F.col(col_name.lower())` → baixava o nome da coluna, não o valor → `F.lower(F.col(col_name))`.
  - Imports `from core.common...` e duas classes com o mesmo nome → `dev_platform.core...` e `NormalizeMaritalStatus`.
  - `include: jobs/**/*.yml` carregava só um nível → o `run_job_task` apontava para um job que não existia, e o `validate` passou mesmo assim → globs explícitos (`jobs/*.yml`, `jobs/*/*.yml`, `jobs/*/*/*.yml`).
  - Secrets criadas como *environment secrets* → o job do CI não as via → duas *repository secrets* (`DATABRICKS_CLIENT_ID` e `DATABRICKS_CLIENT_SECRET`).
  - No serverless, `delta>=0.4.2` em `dependencies` (pacote errado do PyPI) → removido, o runtime já traz o Delta.
  - Wheel com `requires-python ==3.12.*` num serverless com Python 3.11 → relaxado para `>=3.10` (#5).
  - SP deletado e recriado → App ID novo e grants velhos → atualizar `variables.yml` e refazer os grants.
  - O display name do SP não resolve em `permissions` → usar o Application ID (UUID).
- **O que aprendi:**
  - Camadas (landing, raw, trusted) têm duas ordens: a lista de transformers (dentro da camada) e o `depends_on` do job (entre camadas).
  - `bundle validate` não pega referência de recurso quebrada nem caminho de wheel. Só o deploy ou o `plan` pega.
  - Secret de ambiente do GitHub só aparece em job que declara `environment:`.
- **O que melhorar:**
  - Rodar `bundle plan` no CI, além do `validate`.
  - Teste de composição precisa de SparkSession real: a factory chama `col(...)` ao construir.

---

## 2026-11-06 — Terraform, seeder e CI

### PR #32 + #33 — Terraform para a infra, seeder de landing e CI
- **O que mudou:**
  - **Terraform** (`infra/`): schemas `raw`, `trusted` e `enriched`, e os grants do SP. DABs ficou só com jobs e wheel, então `conf/schemas.yml` foi removido.
  - **Seeder** `seed-customer`: escreve lotes de 8 linhas na landing, em modo serverless, com job agendado a cada 30 minutos.
  - **CI** consertado, com `databricks-connect` fora do grupo dev e `requires-python = ">=3.11,<3.13"`.
  - Co-author removido dos commits.
  - **#33:** o job de seed passa a nascer `PAUSED`.
- **Motivo:** treinar o ciclo completo (Terraform para infra, DABs para jobs, CD automático) e ter dado novo chegando sem upload manual, sem estourar o custo.
- **Erros e correções:**
  - **Quase destruí o prod.** O plan mostrou `catalog_name advworks_prd → advworks_dev` e 5 destroys. A causa era `var.catalog` com default `advworks_dev`, enquanto o state do prod guardava objetos de `advworks_prd`. Parei antes do apply. A correção foi `local.catalog = terraform.workspace == "prod" ? ...` nos **dois** arquivos, `schemas.tf` e `grants.tf` (o segundo ficou esquecido e o plan ainda mostrou 3 destroys).
  - `Duplicate local value definition` → `catalog` estava definido em dois arquivos.
  - Grant criado antes do schema → o schema era uma string, sem aresta de dependência → referenciar o recurso (`databricks_schema.layers[each.key]`).
  - Seed gerado com `pa.timestamp("ns")` → o Spark não lê → `"us"`.
  - CI falhou: o `databricks-connect` (que exige Python 3.12 ou 3.13) tinha voltado ao grupo dev e o runner usou 3.14 → removido do dev, com versão do Python limitada.
  - Seed entrou em prod `UNPAUSED` e rodaria sozinho a cada 30 minutos → `PAUSED` (#33).
  - `git commit --amend` mudou o hash → push exigiu `--force-with-lease`.
- **O que aprendi:**
  - `terraform import` adota o que já existe, não é "criar se não existir".
  - `databricks_grants` é autoritativo (apaga o que não está na lista). `databricks_grant` é aditivo, e é o que serve para recursos compartilhados.
  - O state do Terraform é isolado por workspace. Ler o plan **antes** do apply é o que evita o desastre.
  - `terraform.workspace` + `locals` troca dev e prod sem duplicar código.
- **O que melhorar:**
  - `terraform plan` no CI, para ver destroy no PR e não no terminal.
  - Todo job novo nasce `PAUSED` por padrão.
  - Antes de commitar `pyproject.toml`, rodar `uv lock` e o `pytest` da forma que o CI roda.

---

## 2026-11-07 — bind, dedup, options, regras de domínio e permissões

### PR #34 + #35 — renomear jobs com `bind`, orquestrador seed → raw → trusted e dedup
- **O que mudou:**
  - Chaves dos jobs renomeadas (`raw_customer_ingestion`, `trusted_customer_ingestion`, `customer_seed`, `customer_orchestrator`) sem recriar os jobs em prod.
  - Orquestrador com a sequência seed → raw → trusted.
  - Novo `DeduplicateTransformer`: 1 linha por `customerid`, ficando a ingestão mais recente, antes do MERGE.
  - README inicial.
- **Motivo:** testar `bind`/`unbind` em prod e corrigir o MERGE da trusted, que falhava.
- **Erros e correções:**
  - `unbind` → renomear no yml → `bind <chave nova> <job_id>` → `plan`. O `unbind` exige a chave **antiga** ainda no config.
  - Orquestrador com task dependendo dela mesma e `depends_on` para uma task que não existia → bloco de tasks corrigido.
  - `bundle deploy --dry-run` não existe → `bundle plan`.
  - `plan` mostrou 4 add + 4 change + 0 delete → os 4 add eram só as permissions dos jobs (o `unbind` as tira do state).
  - `DELTA_MULTIPLE_SOURCE_ROW_MATCHING_TARGET_ROW_IN_MERGE` → a raw guarda uma linha por endereço, o MERGE exige uma por chave → dedup.
  - `git push` sem credencial → `gh auth setup-git`.
- **O que aprendi:**
  - Renomear a chave de um recurso **sem** `bind` é destroy + create.
  - O state é compartilhado entre o terminal local e o CD. Depois do deploy local, o rename precisa chegar ao `main` logo, senão o próximo CD destrói os jobs.
  - Falha no MERGE faz rollback atômico e a tabela fica intacta.
- **O que melhorar:** o dedup assume `inserted_date` como desempate. Se a coluna sumir, a ordem fica arbitrária. Vale um teste de contrato.

### PR #36 + #37 + #38 — options, liquid clustering e regras de domínio (3 PRs empilhados)
- **O que mudou:**
  - **#36:** `options` em readers e writers. `partition_by` ou `cluster_by`, mutuamente exclusivos. `schema_evolution` no `TableMergeWriter`.
  - **#37:** regras do customer movidas para `domains/customer/rules/`, `EmailFlagTransformer`, decorators `Logging*` e seed job movido para `jobs/workflows/seed/`.
  - **#38:** renda como `decimal(18,2)` (`minincome` e `maxincome`), classe de renda (`low`, `middle-low`, `middle`, `upper-middle`, `high`, `Not Available`), idade a partir de `BirthDate` e normalização de gênero e estado civil. Clustering por `customerid` e `countryregioncode`.
- **Motivo:** um único PR misturava infraestrutura do writer, refatoração e regra nova. Separei em PRs que dá para revisar, com ordem de merge.
- **Erros e correções:**
  - `overwriteSchema=true` aplicado **depois** das options do chamador anulava as options → o chamador tem que vencer o default (`opts.update(self._options)`).
  - Imports dos testes quebrados e Pylance sem enxergar `src/` → `extraPaths` no `.vscode` da raiz e `pythonpath` no `pyproject`.
  - Teste de composição comparava o tipo exato → decorators `Logging*` mudam o tipo → helper `_unwrap`.
  - Seed job movido de pasta: o caminho do wheel `../../dist/*.whl` quebrou. O `validate` passou e o `bundle plan` falhou → `../../../dist/*.whl`.
  - CI do PR #37 vermelho depois do merge do #36 → o GitHub testava uma combinação antiga e *re-run* reaproveita a mesma → fechar e reabrir, ou "Update branch".
  - O cast de renda do `customerincometransformer.py` não surtia efeito: `trim` e `coalesce(..., lit("0"))` devolviam string de novo. Com ANSI ligado, `greater than 100000` quebrava com `CAST_INVALID_INPUT` (e `getItem(1)` com `INVALID_ARRAY_INDEX`) → `regexp_extract_all`, `try_element_at` e `try_cast`.
  - Três transformers que **não faziam nada, sem avisar**: `columns="birthdate"` (string, minúscula; a coluna é `BirthDate`), ranking apontando para `YearlyIncome` em vez de `minincome`, e `months_between` sem o 2º argumento. Os testes antigos passavam. O contrato de schema passou a conferir as colunas novas.
  - Conflito "fantasma" no PR #38 (merges em cruz entre PR 1, 2 e 3) → merge do `main` na branch, sem nenhuma diferença de conteúdo.
- **O que aprendi:**
  - `ColumnValidator` descarta coluna em silêncio, e é sensível a maiúsculas e minúsculas. Erro de nome vira no-op, e o teste passa.
  - Delta MERGE ignora as options do `DataFrameWriter`.
  - Com ANSI ligado (padrão no Spark 4 e no serverless), cast inválido e índice fora do array **quebram**. `try_cast` e `try_element_at` devolvem nulo.
  - `liquid clustering` só vale na criação da tabela. Em tabela existente: `ALTER TABLE ... CLUSTER BY` e `OPTIMIZE`.
  - PRs empilhados: merge commit funciona, squash gera ruído.
- **O que melhorar:**
  - `ColumnValidator` deveria avisar ou falhar quando a coluna pedida não existe.
  - Os testes de composição deveriam checar o **efeito** (a coluna nova apareceu), não só que o pipeline monta.
  - `rules/*` e `email.py` ainda sem teste. Ruff acusa `B008` (`ColumnValidator()` como default de argumento).
  - Conferir `DESCRIBE advworks_prd.trusted.customer` antes do 1º run: se `minincome` já existir como string, o MERGE falha na troca de tipo.

### PR #39 — schema evolution no MERGE para serverless
- **O que mudou:** o MERGE usa `.withSchemaEvolution()` no builder do Delta. Saiu o código que ligava e restaurava a conf da sessão.
- **Motivo:** o orquestrador em prod falhou com `CONFIG_NOT_AVAILABLE.SERVERLESS_DELTA_SCHEMA_AUTO_MERGE_ENABLED`.
- **Erros e correções:**
  - `spark.databricks.delta.schema.autoMerge.enabled` não é aceito no serverless → evolução por comando, no builder.
  - A mensagem sugere `.option("mergeSchema", "true")`, mas isso é do `DataFrameWriter`, e o MERGE do `DeltaTable` ignora → `withSchemaEvolution()`.
- **O que aprendi:** o que funciona em cluster pode não funcionar no serverless. Conf de sessão é o primeiro suspeito. O teste local usa um Delta simulado, então só o run em prod prova.
- **O que melhorar:** um teste de integração com Delta real (cluster ou serverless), fora do CI padrão.

### PR #40 + #41 — higiene do repositório e permissão do SP (2 mudanças pequenas)
- **O que mudou:**
  - **#40:** notebook de `connect/` sai do Git (continua no disco) e `/typings/` entra no `.gitignore`.
  - **#41:** `SELECT` entra nos grants do SP nos schemas `raw`, `trusted` e `enriched`.
- **Motivo:** o `.gitignore` já ignorava `connect/*.ipynb`, mas o notebook estava versionado. E o job de trusted falhava com `PERMISSION_DENIED: does not have SELECT on Table 'advworks_prd.raw.customer'`.
- **Erros e correções:**
  - Ignorar não vale para arquivo já rastreado → `git rm --cached`.
  - `MODIFY` não dá leitura no Unity Catalog → o job lê a raw e o MERGE lê o destino → `SELECT` junto.
  - `grants get` voltou vazio: ele só mostra grants **diretos** da tabela → `grants get-effective` mostra os herdados do schema.
  - `git pull` com branches divergentes → `git pull --no-rebase` (e `git config pull.rebase false`). Antes, backup do notebook e descarte das cópias locais que já estavam no `main`.
- **O que aprendi:**
  - Permissão de escrita (`MODIFY`) não implica leitura (`SELECT`). Testes locais com o seu usuário (dono da tabela) escondem esse erro.
  - O `grants.tf` precisa refletir o que foi aplicado, senão o próximo `apply` remove a permissão.
- **O que melhorar:** rodar um job pelo SP em prod logo após mudar grants. E aplicar o Terraform também no workspace de dev (`default`), que ainda não recebeu o `SELECT`.

### PR #43 — README
- **O que mudou:** itens concluídos do roadmap (deploys 1 e 2) marcados no README.

### Fora de PR neste dia
- Working tree limpo: o que sobrou (mover `apply_tags` para `utils/`, `splitcolumn.py` e a remoção de `fixtures/.gitkeep`) foi guardado em `git stash`.
- **Pendente:** o entry point `apply-tags` do `pyproject.toml:36` aponta para `entrypoints/apply_tags.py`. Se o arquivo voltar a sair daquela pasta, o entry point quebra.
- **Pendente:** rodar o orquestrador em prod depois do deploy do #39, para provar o fix do MERGE.


## 2026-11-10 — orquestrador e ajustes de endereço

Só tenho o que os commits dizem; o que não foi registrado na hora fica como "sem registro".

### PR #44 + #45 — orquestrador de jobs e transformers de endereço
- **O que mudou:**
  - **#44:** job `customer_orchestrator` (sequencia seed → raw → trusted), job `teste_job`, e `StandardizeAddressTransformer` passa a receber `addressline1`.
  - **#45:** `FillNullValues` para `addressline2` e `custaddress`; `RAW_METADATA_COLUMNS` ganha `YearlyIncome` e `addressline1`.
- **Motivo:** rodar as camadas em ordem por um único job, e preencher nulos de endereço em vez de deixar vazio.
- **Erros e correções:** sem registro.
- **O que aprendi:** sem registro.
- **O que melhorar:** o #45 deixou o teste `test_schema_contract` vermelho (ver 2026-11-14). Rodar `pytest` local antes de abrir PR.


## 2026-11-14 e 2026-11-15 — novo workspace de prd

Prd passou a ser uma conta e um workspace próprios (`dbc-ea2c3f22-c40e`, id 7474653833427612). Dev continua no workspace antigo.

### PR #46 — branch `chore/new-prd-workspace`
- **O que mudou:**
  - Alvo `prod`, `ci.yml` e `cd.yml` apontam para o workspace novo. `root_path` fica na pasta da SP (sem e-mail pessoal).
  - SP nova `sp_databricks_bundle_prd` (`43bd6c8a-…`) no `variables.yml`. No Terraform o padrão continua sendo a SP do dev; o prd recebe `-var sp_application_id`.
  - Catálogo do prd renomeado para `advworks` (schemas `raw`, `trusted`, `enriched` dentro dele). Dev segue `advworks_dev`.
  - Terraform: catálogo como recurso (`catalog.tf`), volume de landing gerenciado só no prd (`landing.tf`, flag `create_landing_volume`), mapa workspace → catálogo no `main.tf`.
  - `permissions` do prod: dono do prd (`saldanha.s.douglas`) no lugar do `egcpdata` (dono do dev).
  - Genie Space como código (JSON + `scripts/deploy_genie_space.py`); a pasta de destino vem do usuário autenticado.
  - Correção do teste `test_schema_contract`.
- **Motivo:** o deploy passa a simular promoção real dev → prod entre contas. Service principal é objeto da conta, então prd precisa de uma própria.
- **Erros e correções:**
  - `bundle validate -t prod` com host do profile ≠ host do bundle → eu estava na branch antiga; validei num worktree da branch certa.
  - `DIRECTORY_PROTECTED` em `/Workspace/Users/0000…` → era o SP placeholder; passou com o Application ID real.
  - `Metastore storage root URL does not exist` ao criar o catálogo pelo Terraform → conta com Default Storage não cria catálogo pela API sem `storage_root`. Criei por SQL (`CREATE CATALOG`) e fiz `terraform import`. A suposição de que a API criaria foi minha.
  - O apply tentou **apagar** os catálogos importados (`Catalog is not empty`) → o `storage_root` importado é ForceNew e a config não o declarava. Correção: `ignore_changes = [storage_root]` + `prevent_destroy = true`. Nada foi apagado porque `force_destroy` é falso.
  - `Schema 'advworks.raw' does not exist` nos grants → o grant citava o schema só pelo nome, sem dependência. Correção: `depends_on`. No dev nunca apareceu porque os schemas já existiam.
  - `Error acquiring the state lock` → havia um `terraform apply` rodando. Esperei terminar; não forcei unlock.
  - `git push` recusado (`without workflow scope`) → `gh auth refresh -s workflow`; o remote passou a SSH.
  - CI: `AMBIGUOUS_REFERENCE YearlyIncome` → o teste declarava `YearlyIncome` e também adicionava `RAW_METADATA_COLUMNS`, que agora o contém. O teste ignora o que já declarou. O erro já existia na `main` desde o #45.
  - Um commit levou o Genie junto por engano (arquivos já staged + `git add -u`) → `git reset --soft`, desstage e novo commit.
- **O que aprendi:**
  - Conta com Default Storage: catálogo nasce por UI/SQL; Terraform só importa.
  - Recurso importado precisa de `terraform plan` lido linha a linha: `forces replacement` e `destroy` são o alerta. `prevent_destroy` transforma isso em erro.
  - Referência por string não cria dependência no Terraform; `depends_on` explícito.
  - Cada workspace Terraform tem state e lock próprios. Conferir `terraform workspace show` antes de qualquer comando.
  - Push que mexe em `.github/workflows/` exige o escopo `workflow` no token.
- **O que melhorar:** rodar `pytest` local antes do PR. Mover o state do Terraform para backend remoto. Decidir se o landing do prd vira `advworks.raw.landing_data` (hoje é `example.raw.landing_data`, só para não mexer no código).

### PR #49 — docs do prd
- **O que mudou:** documentação do workspace dedicado de prd e de como usar o Terraform nele (um workspace Terraform por ambiente).

### Fora de PR nestes dias
- **Pesquisa Copilot/MCP (data sem registro):** o caminho para Microsoft 365 Copilot é o Copilot Studio com o conector "Databricks" e a ferramenta MCP "Databricks Genie". Falta confirmar com o cliente: Databricks em Azure ou AWS, licença de conectores premium, e tolerância ao MCP em preview.
- **Genie no dev:** criei "AdventureWorks - Customer Analytics" (`space_id 01f1e12ec2ec13be98f750210a3099d3`) sobre `advworks_dev.trusted.customer`. No prd, só depois que `advworks.trusted.customer` existir.
- **Prd (feito pelo usuário):** SP criada no account console e atribuída ao workspace; secrets do GitHub atualizados; `terraform apply` no workspace `prd` (14 recursos: catálogos, schemas, volume, grants).
- **Feito depois (ver 2026-11-16 a 2026-11-22):** #46 mergeado, CD fez o deploy, `customer_orchestrator` rodou no prd e o Genie do prd foi criado (warehouse `672e9b06d1581692`).
- **Pendente:** `terraform import databricks_catalog.this advworks_dev` no workspace `default` antes do próximo apply do dev.
- **Pendente:** decidir o fim do prod antigo (`bundle destroy` num checkout com a config antiga).


## 2026-11-16 a 2026-11-22 — prd no ar, histórico limpo e domínio HR

Só tenho o que os commits e a sessão registraram. Os itens de 16 a 21 não têm data exata e ficam como "sem registro". Os PRs #50 e #51 foram mergeados em 2026-11-22 e o CD de prd rodou com sucesso nos dois.

### PR #50 — prefixo `DEV_`/`PRD_` nos jobs
- **O que mudou:**
  - Nomes dos 5 jobs em maiúsculas (`CUSTOMER_SEED`, `RAW_CUSTOMER_INGESTION`, `TRUSTED_CUSTOMER_INGESTION`, `CUSTOMER_ORCHESTRATOR`, `TESTE_JOB`) e `task_key` do orquestrador também.
  - Cada target prefixa o nome com `presets.name_prefix`: `DEV_` no dev, `PRD_` no prd.
  - O dev perdeu `mode: development` e ganhou `presets.trigger_pause_status: PAUSED`.
  - Chaves dos recursos e `${resources.jobs.<chave>.id}` ficaram iguais: o job é renomeado no lugar, não recriado.
- **Motivo:** distinguir dev e prd na UI com o mesmo bundle.
- **Erros e correções:**
  - `bundle validate -o json 2>/dev/null` escondeu um erro real e o dev parecia válido → o validate rodado direto no terminal mostrou `prefix should contain the current username or ${workspace.current_user.short_name}`. Em `mode: development` o prefixo precisa do usuário, o que conflita com um `DEV_` puro → saí do modo development e fixei a pausa dos schedules.
- **O que aprendi:**
  - Validar sempre com `--strict` e com o stderr visível.
  - O `name_prefix` é concatenado direto (`DEV_` + `CUSTOMER_SEED`).
  - Sem `mode: development` o dev perde o isolamento por usuário e o lock de deploy volta. Hoje só eu uso o workspace.
- **O que melhorar:** os READMEs ainda não citam o padrão `DEV_`/`PRD_`.

### PR #51 — domínio HR: salesperson (pipelines, regras de gerente e seed)
- **O que mudou:**
  - Domínio `humanresources`: `landing → raw` e `raw → trusted` do salesperson, entrypoints, jobs e `salesperson_orchestrator`.
  - Regras de gerente que preenchem o que a fonte deixa vazio: território, país, região, comissão, quota (maior quota da região + acréscimo) e bônus (maior bônus da região × multiplicador). O mapa título → valor é argumento do construtor, não id fixo.
  - Seed esporádico: cada execução sorteia se carrega (padrão 50%) e, se carregar, grava de 1 a 3 linhas. Uma execução sem carga termina com sucesso. O schema é fixado por teste contra o parquet real.
  - `ExtractPrefixLogin` mantém o usuário depois do domínio (`adventure-works\pamela0` → `pamela0`).
  - `CleanStringsTransformer` passou de maiúsculas para minúsculas.
  - Entrypoints do customer movidos para `entrypoints/customer/` e `pyproject.toml` ajustado (3 do customer e 3 novos).
  - Commit à parte só de formatação (`ruff format`).
- **Motivo:** segundo domínio no mesmo molde do customer, com regras de negócio que dependem de dado real (gerentes chegam sem território, quota, bônus e comissão).
- **Erros e correções:**
  - `like(f"{prefix}%)")` com um `)` dentro da string → nenhuma linha casava e nada falhava → removi o `)`.
  - `CleanStrings` em maiúsculas deixava o `jobtitle` em `NORTH AMERICAN…` e o `like` é case-sensitive → mudei para minúsculas e as chaves dos mapas também.
  - Região por `groupname`: o valor real era só `Sales and Marketing` (grupo do departamento) → usei `continentname`.
  - Comissão e bônus dos gerentes são `0`, não `null`, então `coalesce` nunca preenchia → condição "nulo ou zero".
  - `"coutrycode"` na lista do `CleanStrings` → `AnalysisException`; a classe não valida colunas → `countryregioncode`.
  - `self._tion_column` (typo), `return df` ausente e `_continent_column` inexistente nas classes novas.
  - `FilterInvalidTransformer(["businessentityid"])` → a classe espera expressão `Column`, não nome → `col("businessentityid").isNotNull()`.
  - `pyproject.toml` apontando para módulos que eu tinha movido → `ModuleNotFoundError` ao resolver os entry points; faltavam `hr-salesperson-ingest` e `hr-salesperson-trusted`.
- **O que aprendi:**
  - Olhar `printSchema()` e os valores reais antes de assumir coluna.
  - Regra que depende de outra tem ordem: território antes de país.
  - Testar a regra num DataFrame pequeno e o pipeline inteiro com leitor e escritor falsos pega esse tipo de erro em segundos. Ficaram 37 testes passando.
  - Um mapa passado por argumento troca "mudar a classe" por "mudar a chamada".
- **O que melhorar:** o `CleanStrings` em minúsculas também muda `city`, `statename`, `firstname` e `lastname` do customer; as linhas antigas só se uniformizam quando o trusted do customer rodar de novo. O landing do salesperson do prd ainda é `example.raw.landing_data`.

### Fora de PR (de 16 a 21, sem data)
- **Prd verificado:** `Genie Space` do prd criado e respondendo (`space_id 01f1e137bebf129e86609ca006c46676`), `SELECT` concedido ao dono do prd (`saldanha.s.douglas`), secrets do GitHub rotacionados e CI/CD verde. O estado local do bundle do prod antigo ficou isolado em `.databricks/bundle/prod.old-account` depois do erro de lineage ao trocar de conta.
- **Co-autor removido do histórico:** `git filter-branch --msg-filter` numa lista explícita de branches, sem `--all`, para não mexer no backup. Push com `--force-with-lease` por branch; 3 branches foram atualizadas e 6 recusaram com `stale info` porque já tinham sido apagadas no GitHub após o merge. Resultado: `dougdss89` com 66 commits e 0 `Co-Authored-By` na `main`. Aprendi que o gráfico de contribuidores olha só a branch padrão e que `refs/pull/*` guarda os commits antigos.

### Fora de PR (2026-11-22)
- **Git folders com "unrelated histories":** depois da reescrita, os dois Git folders `dev_platform` (dev e prd) mostravam `Refusing to merge unrelated histories`, com Pull 75 e Push 66 no prd. Antes de agir comparei o conteúdo: o head de cada pasta (`362ba07` e `7d34151`) tinha o mesmo `tree` que um commit do histórico novo (`11f2aa4` e `19477e1`), então só mudaram os hashes. Correção: `git fetch origin && git reset --hard origin/main` no Web Terminal de cada pasta. Não clicar em Push (66): reenviaria o histórico antigo com os co-autores. O `repos list` pelo CLI não mostra essas pastas.
- **ssh-agent no shell do Claude Code:** `SSH_AUTH_SOCK` fixo em `~/.ssh/agent.sock` e a chave `gitssh` carregada. A variável também foi para o bloco `env` do `~/.claude/settings.json`; o bloco colado fora do objeto deixou o arquivo com JSON inválido e foi corrigido. Sessão ou VS Code precisam reiniciar para herdar o ambiente.
- **Branches mergeadas apagadas** (remoto e local): `feat/job-name-prefix`, `feat/hr-salesperson` e `chore/new-prd-workspace`, mais `docs/prd-environment` só no local. Ficaram `main` e `advworks_dev`.
- **Orquestrador do salesperson:** rodou em dev com SUCCESS (cerca de 4 min). No prd, rodado por mim depois do deploy; resultado sem registro.
- **Pendente:** decidir o landing do prd (`advworks.raw.landing_data` em vez de `example.raw.landing_data`).
- **Pendente:** `terraform import databricks_catalog.this advworks_dev` no workspace `default` antes do próximo apply do dev; backend remoto do state.
- **Pendente:** decidir o fim do prod antigo e limpar `.databricks/bundle/prod.old-account`; alinhar o CLI (aviso de versão 1.26.0 do bundle contra 1.23.0 local).


## 2026-11-27 — domínio buyer

Só tenho o que os commits e a sessão registraram. O PR do buyer ainda não foi aberto e o deploy em dev ainda não foi rodado por mim, então não há número de PR nem resultado de execução aqui.

### PR da `feat/buyer` (a abrir) — domínio buyer: seed, raw e trusted
- **O que mudou:**
  - Domínio `buyer` (compras): `landing → raw` e `raw → trusted`, entrypoints `buyer-ingest` e `buyer-trusted`, jobs `RAW_BUYER_INGESTION` e `TRUSTED_BUYER_INGESTION` e o `BUYER_ORCHESTRATOR` (seed → raw → trusted).
  - Seed esporádico no mesmo molde do salesperson (`seed-buyer`, job `BUYER_SEED`, `PAUSED`): cada execução sorteia se carrega (padrão 50%) e grava de 1 a 3 linhas, com ids a partir de `4_000_000`. O schema (22 colunas) foi lido do parquet real em `example.raw.landing_data/buyer` e fixado por teste.
  - O trusted começa com `DeduplicateTransformer` por `businessentityid` (ordem `inserted_date`, `startdate`, `ratechangedate`) e termina com `DropColumnsTransformer` nas colunas de metadados do raw.
  - Na mesma branch: o raw do salesperson passou a usar os decoradores `Logging*`, como o trusted; `.vscode` no `.gitignore`; `fixtures/.gitkeep` removido.
  - 12 testes novos (6 do seed e 6 do pipeline). Suíte inteira: 49 passando.
- **Motivo:** terceiro domínio no mesmo molde do customer e do salesperson, com um dado real que quebra o MERGE se não for tratado: o landing repete cada funcionário por departamento e por faixa de salário (20 linhas para 12 funcionários; o id 250 aparece 9 vezes).
- **Erros e correções:**
  - `Pipeline(nome=...)` e `transformer=[...]` → a classe espera `name` e `transformers` → `TypeError` ao montar os dois pipelines. Corrigido.
  - Sem deduplicação, a primeira execução cria a tabela com duplicatas e a segunda falharia no MERGE com `DELTA_MULTIPLE_SOURCE_ROW_MATCHING_TARGET_ROW_IN_MERGE`. Ordenar por `enddate` com `desc_nulls_last` jogaria a linha atual (`enddate` nulo) para o fim; por isso a ordem usa `startdate` e `ratechangedate`.
  - Orquestrador do buyer com a chave `customer_orchestrator` → `multiple resources or scripts have been defined with the same key` no `bundle validate` → chave `buyer_orchestrator`.
  - Jobs apontavam `hr-buyer-ingest` e `hr-buyer-trusted`, que não existem no `pyproject.toml`, e o `bundle validate` passou mesmo assim → entry points `buyer-ingest` e `buyer-trusted` criados e os jobs ajustados.
  - O teste do schema do seed falhou sozinho: `StructType.fromDDL` precisa de uma SparkSession ativa e o teste não pedia a fixture `spark` → passou a receber `spark`.
- **O que aprendi:**
  - `bundle validate` não confere entry points de `python_wheel_task`; só o deploy e a execução mostram.
  - Ler o `printSchema()` e os valores do landing real antes de escrever o seed evitou um schema inventado (por exemplo `departmentid` é `short` e os flags são `boolean`).
  - Um MERGE exige chave única na origem; quando o raw é append-only e relê o landing inteiro, a deduplicação do trusted é obrigatória.
- **O que melhorar:** o raw é append e relê o landing inteiro a cada execução, então ele cresce com linhas repetidas; o trusted absorve isso, mas o raw não.

### Fora de PR (2026-11-27)
- **Branch separada do daily:** a `feat/buyer` tinha saído da `advworks_dev` e levaria 301 linhas do `daily.md` para a `main`. Refiz a branch com `git rebase --onto origin/main 613beff feat/buyer`: ficou um commit só do buyer em cima da `origin/main`. Backup local em `backup/feat-buyer-before-split`. O remoto ainda tem o commit antigo e precisa de `git push --force-with-lease origin feat/buyer`.
- **Ruff e argumentos em coluna:** não existe opção para quebrar a partir de N argumentos. O que força um por linha é a vírgula depois do último argumento (magic trailing comma). Testado com o ruff 0.13.0 e `line-length = 120`. O formato com `LoggingReader(VolumeParquetReader.for_landing(` colado não é gerado: cada nível de chamada ganha a sua linha.
- **Pendente:** abrir o PR da `feat/buyer`, rodar `BUYER_ORCHESTRATOR` em dev e conferir a contagem do `trusted.buyer` (12 linhas ou mais, conforme o seed sortear).
- **Pendente:** mesmos itens abertos de 2026-11-22 (landing do prd, `terraform import`, prod antigo, versão do CLI).


## 2026-11-28 — regions, CI e landing do prd via Delta Sharing

Só tenho o que os commits, o CI e a sessão registraram. Não há registro de execução de orchestrator em prd depois do deploy.

### PR #54 (`feat/region`, 14 commits, mergeado às 21:33Z) — stateprovince, countryregion, lowercase e landing do prd
- **O que mudou:**
  - Domínios `stateprovince` e `countryregion` (landing → raw → trusted): pipelines, entrypoints `*-ingest` e `*-trusted`, jobs de raw e trusted, orchestrators sem a task `SEED` (não há seeder; o landing vem de fora) e entradas em `conf/data_catalog/`. `stateprovince` usa a chave `stateprovinceid` e `countryregion` usa `territoryid`.
  - `LowercaseColumnNames` (genérico, aceita a lista de colunas ou, sem argumento, todas) e `DropColumnsTransformer` aceitando listas aninhadas (`["a", RAW_METADATA_COLUMNS]`).
  - Trusted do salesperson com `DeduplicateTransformer` por `businessentityid` (vence o `inserted_date` mais recente).
  - Prd passa a ler o landing de `landing_from_dev` (catálogo criado a partir do share): variável `landing_catalog` (padrão `example`; o target `prod` usa `landing_from_dev`), repassada como 2º parâmetro dos 5 jobs de raw e lida como `sys.argv[2]` nos 5 entrypoints de ingest.
  - Terraform: `infra/shared_landing.tf` (`USE_CATALOG`, `USE_SCHEMA` e `READ_VOLUME` do service principal de prd em `landing_from_dev`), com as variáveis `grant_shared_landing` (padrão `false`) e `shared_landing_catalog`. Aplicado no workspace `prd`: 3 recursos criados; `grants get` confirmou os 3 grants.
- **Motivo:** completar os domínios de referência, padronizar nomes de coluna no trusted e fazer o raw de prd ler os dados de dev (o volume `example` de prd só tinha o que o seed gravou: buyer, customer e salesperson).
- **Erros e correções:**
  - Trusted do salesperson falhava com `DELTA_MULTIPLE_SOURCE_ROW_MATCHING_TARGET_ROW_IN_MERGE` → o raw é `append` e relê o landing inteiro, então `businessentityid` se repete (3 linhas por id em `advworks_dev.raw.salesperson`) → `DeduplicateTransformer` antes do `DropColumnsTransformer`. A primeira consulta deu vazio porque rodei em `advworks` (catálogo do prod); o dev usa `advworks_dev`.
  - `ruff check format dev_platform/` → `E902 No such file or directory` → `format` foi lido como caminho de arquivo; são dois subcomandos: `ruff check` e `ruff format`.
  - Revisão do stateprovince antes do CI: `LowercaseColumnNames([...])` com lista dava `TypeError`; `DropColumnsTransformer([..., RAW_METADATA_COLUMNS])` não removia os metadados e apagava as colunas do `cluster_by`; chave `businessentityid` copiada do buyer (a correta é `stateprovinceid`); entry points fora do `pyproject.toml`; orchestrator apontando para `stateprovince_seed`, que não existe. O `bundle validate` não pegou nenhum deles.
  - CI falhou 3 vezes (fixtures, não os pipelines): `AMBIGUOUS_REFERENCE` em `YearlyIncome` (a fixture tinha `yearlyincome` e `YearlyIncome` e o lowercase juntou as duas); `UNRESOLVED_COLUMN inserted_date` no teste end-to-end do salesperson (a fixture não tinha a coluna que o dedup usa); `KeyError 'HomeOwnerFlag'` e depois `'minincome'` no `test_schema_contract` (a fixture foi para minúsculo, mas o `ColumnValidator` compara o nome exato e o pipeline espera CamelCase na entrada). Correção: voltar a fixture ao CamelCase do raw real e conferir as saídas em minúsculo. Suíte final: 58 passando.
- **O que aprendi:**
  - `pytest` local com `databricks-connect` no venv não cria SparkSession; o jeito de reproduzir o CI é `UV_PROJECT_ENVIRONMENT=<dir> uv run --only-group test pytest`.
  - O Spark prefere o nome com a caixa exata quando há `yearlyincome` e `YearlyIncome`; depois de `toDF` em minúsculo as duas viram o mesmo nome e a ambiguidade é real.
  - O `ColumnValidator` é sensível à caixa; `withColumn` num nome existente mantém o nome que já estava no DataFrame.
  - Rodar o teste antes de dar o CI como resolvido: três rodadas de CI vermelhas saíram de correções que eu não tinha executado.
- **O que melhorar:** o raw continua `append` com leitura do landing inteiro; ingestão incremental (Auto Loader) resolveria. O `DropColumnsTransformer` do customer ainda lista nomes em CamelCase depois do lowercase, então não remove essas colunas.

### Fora de PR (2026-11-28)
- **Delta Sharing dev → prd:** o recipient `dbk_prd_share` (autenticação `EMAIL`) não enviou nada, porque o Databricks não manda o link de ativação por e-mail. Para dois workspaces Databricks o caminho é D2D: em dev, `CREATE RECIPIENT prd_recipient USING ID '<sharing identifier do prd>'`, `CREATE SHARE landing_share`, `ALTER SHARE ... ADD VOLUME example.raw.landing_data` e `GRANT SELECT ON SHARE ... TO RECIPIENT`. O provider não aparecia em prd porque ninguém tinha `USE_PROVIDER` no metastore (o grupo de admins do workspace só tinha `CREATE_PROVIDER`, `CREATE_RECIPIENT` e `CREATE_SHARE`, e o dono do metastore era outro principal). Depois de conceder as permissões à minha conta, o provider `doug` apareceu e `CREATE CATALOG landing_from_dev USING SHARE` funcionou. O catálogo do share é somente leitura, então o seed não pode gravar nele.
- **Seed em prd:** os jobs de seed continuam gravando no `example` de cada ambiente. Em dev, o `example` é a origem do share, então o que o seed de dev grava chega ao raw de prd. Em prd, o seed grava num volume que o raw não lê mais, e os orchestrators de buyer, customer e salesperson ainda têm a task `SEED`.
- **Credenciais de dev em prd:** não servem; são contas e metastores diferentes (`218dc433…` e `b38b154c…`) e o service principal de dev não existe em prd.
- **Fluxo de CI/CD:** o merge no `main` já dispara o `cd.yml` e faz `bundle deploy -t prod`; o deploy do #54 deu SUCCESS em 29s. O CD não roda jobs nem Terraform. O environment `prod` não tem revisores obrigatórios e não consegui ler proteção de branch no `main`, então o CI não bloqueia o merge. Não há Git folder em dev nem em prd (`repos list` vazio); os jobs `PRD_*` vêm do CD.
- **Pendente:** decidir se a task `SEED` sai dos orchestrators de prd (mantendo o seed em dev).
- **Pendente:** rodar um orchestrator em prd e conferir que o raw lê `/Volumes/landing_from_dev/raw/landing_data/<dataset>`; `stateprovince` e `countryregion` dependem de o landing existir no share.
- **Pendente:** melhorar o CI/CD: exigir o check do CI no `main`, revisores no environment `prod`, `paths-ignore` para docs e `concurrency` no CD, `ruff` no CI (hoje há 28 erros antigos no `src/`) e `terraform plan` no PR (antes, backend remoto do state).
- **Pendente:** `bundle validate -t prod` depois das mudanças de `landing_catalog` só rodou no CI do PR; conferir o resultado do CI desse PR.
- **Pendente:** itens de 2026-11-22 que continuam abertos (`terraform import databricks_catalog.this advworks_dev`, backend remoto, prod antigo, versão do CLI). O item do landing do prd foi resolvido pelo share.
