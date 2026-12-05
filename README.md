<img src="./src/Page/assets/logo.svg" alt="OpenCNPJ" height="64" />

Projeto aberto para baixar, processar e publicar dados públicos das empresas do Brasil.

## Pastas

- `src/ETL/Processor`: ETL em Rust que baixa, processa e publica dados do CNPJ.
- `src/Page`: página/SPA estática para consulta dos dados publicados.
- `src/Worker`: Worker Cloudflare que lê shards publicados no R2.
- `src/scripts`: scripts operacionais, incluindo o deploy versionado do Worker.

## Requisitos

- Rust estável, com `cargo`
- Node.js, para os scripts de deploy, o Worker e a página
- `rclone` instalado e autenticado no seu storage (ex.: Backblaze, R2, S3, Azure Storage, ...). Por padrão o comando é `rclone`, mas `Rclone.Executable` pode apontar para um caminho absoluto.
- `bq` instalado e autenticado somente quando `BigQuery.Enabled=true`.
- Espaço em disco e boa conexão (a primeira execução pode levar tempo -- dias até).

## Configuração

O arquivo principal de configuração do ETL é `src/ETL/Processor/config.json`. Os valores abaixo refletem o arquivo versionado atual; caminhos relativos são resolvidos a partir do diretório em que o ETL roda, normalmente `src/ETL/Processor`.

### Paths

| Campo | Tipo | Padrão no `config.json` | Descrição |
|---|---|---|---|
| `DataDir` | string | `./extracted_data` | Diretório dos CSVs extraídos e dos insumos das integrações. |
| `ParquetDir` | string | `./parquet_data` | Diretório dos Parquets gerados pelo ETL e pelas integrações. É preservado pelo cleanup para permitir recomposição incremental. |
| `OutputDir` | string | `./cnpj_shards` | Diretório dos shards, índices, ZIPs e metadados de release antes da publicação. |
| `DownloadDir` | string | `./downloads` | Diretório dos ZIPs baixados da Receita Federal. |

### Rclone

| Campo | Tipo | Padrão no `config.json` | Descrição |
|---|---|---|---|
| `Executable` | string | `rclone` | Nome ou caminho do executável do rclone. Se ausente, vazio ou só com espaços, o ETL e os scripts usam `rclone`. |
| `RemoteBase` | string | `Opencnpj:opencnpj/files` | Remote e diretório base de publicação. Pode ser sobrescrito por `RCLONE_REMOTE`. |
| `Transfers` | int | `4` | Número de transferências paralelas passadas para `rclone copy`. O ETL usa no mínimo `1`. |
| `UploadVerificationRetries` | int | `3` | Número de tentativas de upload com verificação de contagem/hash remoto. O ETL usa no mínimo `1`. |
| `UploadVerificationDelaySeconds` | int | `15` | Espera, em segundos, entre tentativas de verificação/upload. O ETL usa no mínimo `1`. |
| `CommandTimeoutSeconds` | int | `21600` (6 horas) | Tempo máximo, em segundos, de **cada** execução do rclone pelo ETL (transferência ou verificação). Deve ser maior que zero. |

`Rclone.Executable` escolhe o binário do rclone. `Rclone.RemoteBase` escolhe o remote e o destino dentro do storage. São configurações diferentes.

Uma execução do rclone que passe de `Rclone.CommandTimeoutSeconds` é encerrada; os uploads seguem para a próxima tentativa. Para transferências grandes, ajuste o limite ao volume e à velocidade da conexão. O limite não se aplica aos comandos rclone chamados diretamente pelos scripts shell de deploy/entrypoint.

Quando o rclone está no `PATH`, mantenha:

```json
"Executable": "rclone"
```

Quando ele está fora do `PATH`, configure um caminho absoluto:

```json
"Executable": "/opt/rclone/rclone"
```

```json
"Executable": "C:\\Tools\\rclone\\rclone.exe"
```

Com um caminho absoluto, o fluxo que usa esse `config.json` não precisa descobrir o executável pelo `PATH`. A imagem Docker continua instalando `/usr/local/bin/rclone` e expondo `rclone` no `PATH`, então a configuração padrão segue funcionando em container.

### Shards

| Campo | Tipo | Padrão no `config.json` | Descrição |
|---|---|---|---|
| `PrefixLength` | int | `3` | Quantidade de caracteres do CNPJ usada como prefixo de shard e roteamento. |
| `MaxParallelProcessing` | int | `1` | Workers da conversão dos CSVs e da geração dos shards. O ETL usa no mínimo `1`. |

Cada worker usa de 140 a 250 MB. A base de 2026-11 inteira (29,1 GB de CSV), do CSV aos 987 shards e ao ZIP, levou 41 min e no máximo 800 MB com 4 workers, em um i5-7600 com o disco limitado a 85 MB/s. Mais memória não acelera. A conversão escala com os núcleos; a geração dos shards depende da velocidade de gravação, e em HDD 2 workers já bastam.

### Downloader

| Campo | Tipo | Padrão no `config.json` | Descrição |
|---|---|---|---|
| `ParallelDownloads` | int | `2` | Downloads simultâneos dos ZIPs da Receita. O downloader usa no mínimo `1`. |
| `PublicShareRoot` | string | URL WebDAV da Receita | Raiz pública WebDAV do SERPRO+/Nextcloud usada para listar meses e baixar ZIPs da Receita. |

### CnoIntegration

| Campo | Tipo | Padrão no `config.json` | Descrição |
|---|---|---|---|
| `Enabled` | bool | `true` | Habilita a integração do Cadastro Nacional de Obras. |
| `PublicShareRoot` | string | URL WebDAV do CNO | Pasta pública onde o ZIP do CNO é localizado. |
| `ZipFileName` | string | `cno.zip` | Nome exato do ZIP esperado na pasta pública. |
| `RefreshHours` | int | `24` | Intervalo lógico de atualização usado pela integração para versionar/reutilizar fonte. |

### RntrcIntegration

| Campo | Tipo | Padrão no `config.json` | Descrição |
|---|---|---|---|
| `Enabled` | bool | `true` | Habilita a integração do RNTRC. |
| `PackageShowUrl` | string | URL CKAN da ANTT | Endpoint `package_show` usado para descobrir o CSV mais recente. |
| `RefreshHours` | int | `24` | Intervalo lógico de atualização usado pela integração para versionar/reutilizar fonte. |

### PortalTransparenciaIntegration

| Campo | Tipo | Padrão no `config.json` | Descrição |
|---|---|---|---|
| `Enabled` | bool | `true` | Habilita as integrações do Portal da Transparência. |
| `CatalogBaseUrl` | string | `https://portaldatransparencia.gov.br/download-de-dados` | URL base dos catálogos de download. Deve ser HTTP(S) absoluta. |
| `EnabledDatasets` | string[] | 12 datasets | Lista de datasets habilitados. Vazio ou ausente habilita todos os datasets conhecidos. |

Datasets aceitos em `EnabledDatasets`: `favorecidos_pj`, `ceis`, `cepim`, `cnep`, `acordos_leniencia`, `licitacoes`, `contratos`, `renuncias_fiscais`, `notas_fiscais`, `convenios`, `emendas_parlamentares` e `emendas_documentos`. Também são aceitos os slugs dos catálogos correspondentes.

A integração do Portal habilita 12 módulos independentes. Os módulos históricos consideram somente períodos de 2013 em diante; quando a fonte começa depois desse corte, a publicação começa no primeiro período realmente disponível. Anos formados por arquivos mensais são projetados um mês por vez, e anos encerrados são consolidados em segmentos anuais.

### BigQuery

| Campo | Tipo | Padrão no `config.json` | Descrição |
|---|---|---|---|
| `Enabled` | bool | `false` | Habilita publicação no BigQuery. Com `false`, o pipeline emite aviso e segue sem exigir `bq` ou credenciais Google. Pode ser sobrescrito por `OPENCNPJ_BIGQUERY_ENABLED`. |
| `ProjectId` | string | vazio | Projeto BigQuery. Obrigatório quando BigQuery está habilitado; pode ser sobrescrito por `OPENCNPJ_BIGQUERY_PROJECT_ID`. |
| `Dataset` | string | `public` | Dataset BigQuery de destino. Deve ser um identificador ASCII simples e existir antes da publicação. |
| `TablePrefix` | string | vazio | Prefixo opcional para tabelas finais/staging. Se informado, deve manter nomes ASCII simples. |
| `Location` | string | vazio | Localização opcional passada como `--location` nos comandos `bq`. |
| `BqExecutable` | string | `bq` | Nome do comando `bq`. Se ausente ou vazio, o ETL usa `bq`. |

Quando `BigQuery.Enabled=true`, o pipeline carrega 1 tabela por módulo: `receita`, `cno`, `rntrc` e futuras integrações que publiquem um Parquet canônico. O projeto é passado explicitamente em todos os comandos BigQuery, então o fluxo não depende do projeto default configurado no `gcloud`.

### Variáveis de ambiente

| Variável | Onde é usada | Precedência e efeito |
|---|---|---|
| `RCLONE_REMOTE` | ETL, deploy e entrypoint Docker | Quando definida, sobrescreve `Rclone.RemoteBase`. |
| `RCLONE_CONFIG_BASE64` | entrypoint Docker | Tem precedência sobre `RCLONE_CONFIG`; é decodificada para um arquivo temporário e exportada como `RCLONE_CONFIG`. |
| `RCLONE_CONFIG` | entrypoint Docker e rclone | Caminho de arquivo de configuração do rclone. No entrypoint, é obrigatório quando `RCLONE_CONFIG_BASE64` não foi definido. |
| `OPENCNPJ_BIGQUERY_ENABLED` | ETL, deploy e entrypoint Docker | Sobrescreve `BigQuery.Enabled`. Aceita apenas `true` ou `false`. |
| `OPENCNPJ_BIGQUERY_PROJECT_ID` | ETL, deploy e entrypoint Docker | Sobrescreve `BigQuery.ProjectId`; espaços nas pontas são removidos pelo ETL. |
| `OPENCNPJ_GOOGLE_CREDENTIALS_BASE64` | entrypoint Docker | Quando BigQuery está habilitado, pode conter a credencial Google em base64. O entrypoint decodifica, ativa `gcloud auth activate-service-account` e remove o arquivo temporário. |
| `OPENCNPJ_RELEASE_ID` | deploy | Define o release id usado pelo deploy, equivalente a passar `--release-id`. |
| `OPENCNPJ_BASE_URL` | deploy | URL pública usada na validação pós-deploy quando `--base-url` não é informado. |
| `OPENCNPJ_VALIDATE_CNPJ` | deploy | CNPJ usado nas validações pós-deploy. |
| `OPENCNPJ_FETCH_JSON_RETRIES` / `OPENCNPJ_FETCH_JSON_RETRY_DELAY_SECONDS` | deploy | Ajustam tentativas e espera ao buscar JSON de validação. |
| `OPENCNPJ_VALIDATE_RETRIES` / `OPENCNPJ_VALIDATE_RETRY_DELAY_SECONDS` | deploy | Ajustam tentativas e espera da validação semântica pós-deploy. |
| `OPENCNPJ_CHECK_INTERVAL_SECONDS` | entrypoint Docker | Intervalo do loop de deploy em container. Deve ser inteiro positivo; padrão `3600`. |

Não há variável de ambiente específica para `Rclone.Executable`; configure o executável no `config.json`.

## Layout local

- `downloads/YYYY-MM`: zips baixados da Receita.
- `extracted_data/YYYY-MM`: arquivos extraídos para o mês.
- `parquet_data/YYYY-MM`: Parquets da Receita gerados para o mês.
- `parquet_data/integrations/{dataset}`: Parquets mais recentes das integrações; nos módulos históricos, em `segments/{YYYY|YYYY-MM}/{source_version}`.
- `parquet_data/YYYY-MM/bigquery`, `parquet_data/integrations/{cno,rntrc}/bigquery` e `parquet_data/bigquery`: Parquets para o BigQuery.
- `cnpj_shards/YYYY-MM/releases/{release_id}/shards`: shards locais `*.ndjson` e `*.index.bin` do release atual.

Os artefatos locais não são apagados automaticamente, exceto quando o pipeline é executado com `--cleanup-on-success`. Nesse modo, o cleanup remove downloads e CSVs extraídos, mas preserva Parquets e releases locais para permitir recomposição incremental.

## LGPD

O arquivo `lgpd.json` (raiz do repositório) lista os CNPJs com dados pessoais a anonimizar e os campos de cada um:

```json
{
  "00000000000000": ["razao_social", "nome_fantasia", "endereco", "email", "telefones", "qsa"]
}
```

A anonimização vale para todos os destinos da Receita (API, ZIP e BigQuery). Ela se aplica só ao CNPJ exato listado: filiais precisam de entrada própria.

Todo release novo da base já sai com a lista aplicada. Para aplicá-la ao release que está no ar, sem refazer a base, use `src/scripts/deploy.sh --lgpd`:

- Compara o `lgpd.json` com o release publicado e altera só os CNPJs divergentes; repetir o comando é seguro.
- API: regrava o registro no shard do prefixo, completando com espaços para manter o tamanho. O índice não muda.
- BigQuery: carrega os CNPJs em uma staging e troca as linhas com um `MERGE`.
- ZIP: troca só os shards alterados dentro do `data.zip` e reenvia o arquivo.
- No fim, refaz o deploy do Worker e limpa o cache da Cloudflare, para que nenhuma resposta antiga continue sendo servida.

Ele precisa dos Parquets da competência publicada, então rode na máquina que gerou o release. Com Docker, pare o loop antes (um release em andamento é retomado depois), atualize a imagem com o novo `lgpd.json` e passe o argumento ao entrypoint: `docker compose run --rm <serviço> --lgpd`.

Remover um CNPJ ou campo da lista só tem efeito no próximo release completo.

- `razao_social` / `nome_fantasia` / `email`: ficam vazios.
- `endereco`: `tipo_logradouro`, `logradouro`, `numero`, `complemento`, `bairro`, `cep`, `uf`, `municipio`, `codigo_municipio` e `nome_cidade_exterior` ficam vazios.
- `telefones` / `qsa`: lista vazia. Sem `qsa` na entrada, o quadro societário continua publicado.
- Os registros listados recebem `lgpd_anonimizado: true`.

Independente da lista, o CPF que a Receita publica no fim da razão social de empresário individual (MEI, natureza `2135`) é removido de toda a base. O pipeline falha se o arquivo estiver ausente, se um CNPJ for inválido ou se houver um campo desconhecido.

## Integrações

- Cada integração declara chave, frequência de atualização, versão de schema e de onde vem o arquivo em `src/sources.rs`, e as colunas do CSV e os campos do JSON em `src/datasets.rs`.
- O estado de cada integração é publicado via rclone em `files/integrations/state/{module}/hashes.json`; o arquivo guarda a versão da fonte e os Parquets de cada módulo e, nos módulos segmentados, de cada segmento.
- Integrações geram um ou mais Parquets canônicos com as colunas `cnpj`, `cnpj_prefix`, `payload_json`, `content_hash` e datas de origem/módulo. Datasets grandes podem produzir vários blocos contíguos para o mesmo CNPJ; o índice binário coalesce esses blocos em uma única faixa e o Worker recompõe a coleção.
- Quando publicadas no BigQuery, as integrações com suporte dedicado geram um Parquet columnar separado, sem `payload_json`.
- O JSON final sempre inclui a chave das integrações habilitadas; quando o CNPJ não tiver dado naquela integração, o valor fica `null`.

### Portal da Transparência

Cada conjunto oficial é tratado como um dataset independente:

- Fotografias atuais: `favorecidos_pj`, `ceis`, `cepim`, `cnep`, `acordos_leniencia`, `convenios` e `emendas_parlamentares`.
- Históricos segmentados: `licitacoes`, `contratos`, `renuncias_fiscais`, `notas_fiscais` e `emendas_documentos`.

Nos históricos mensais, anos encerrados são consolidados em um segmento `YYYY`; o ano corrente usa segmentos `YYYY-MM`. Bases anuais usam `YYYY`. Na virada do ano, o segmento anual substitui os segmentos mensais daquele exercício. A API consulta um índice binário de roteamento por CNPJ e busca somente os segmentos nos quais aquele CNPJ aparece, reunindo as coleções na resposta.

Disponibilidade efetiva após o corte de 2013:

- Licitações e contratos: desde 2013.
- Renúncias fiscais: desde 2015.
- Notas fiscais: desde novembro de 2019.
- Documentos de emendas: desde 2014.

O ZIP oficial de licitações de dezembro de 2018 (`201812_Licitacoes.zip`) está truncado na origem em 8 MiB. A esteira exclui esse artefato conhecido, emite um aviso explícito e mantém dezembro de 2018 documentado como lacuna; os demais meses de 2018 continuam no segmento anual.

## Execução

- Dentro de `src/ETL/Processor`:
  - `cargo run --release -- pipeline`
  - `cargo run --release -- pipeline -m YYYY-MM` (opcional, refaz a base desse mês)
  - `cargo run --release -- pipeline --release-id abc123...` (opcional, força o release id remoto; repetir o de uma execução que falhou reaproveita o que ficou pronto)
  - `cargo run --release -- pipeline --cleanup-on-success` (opcional, remove downloads e CSVs após sucesso)
  - `cargo run --release -- --help` para as demais opções

Sem `-m`, o pipeline processa a base do mês corrente, se a Receita já a tiver publicado, e os módulos que mudaram. A Receita envia os arquivos aos poucos, então uma base nova só entra no ciclo seguinte àquele em que apareceu, e se a lista de arquivos não tiver mudado; com `-m`, entra na hora. Se não houver nada novo, termina com o código `10`.

Repetir um release que já está no ar não refaz nada: o comando termina com sucesso, para que o `deploy.sh` conclua o que faltou.

Quando `BigQuery.Enabled=true`, o pipeline carrega 1 tabela por módulo: `receita`, `cno`, `rntrc` e futuras integrações que publiquem um Parquet canônico. `receita`, `cno` e `rntrc` são carregadas a partir de Parquets colunares, sem `payload_json`. A carga acontece após shards/ZIPs serem gerados e antes do `info.json` e do estado de integração serem publicados, para falhar o release antes de marcá-lo como concluído.

Antes de carregar tabelas, o deploy e o ETL executam uma validação via `bq show {ProjectId}:{Dataset}`. O BigQuery pode ser ligado por `OPENCNPJ_BIGQUERY_ENABLED=true`, e o `ProjectId` vem de `OPENCNPJ_BIGQUERY_PROJECT_ID` ou do `config.json`. O projeto é passado explicitamente em todos os comandos BigQuery, então o fluxo não depende do projeto default configurado no `gcloud`. O dataset precisa existir; as tabelas finais podem existir ou não. Cada execução carrega uma tabela staging a partir do Parquet columnar e substitui/cria a tabela final com `bq cp --force`, permitindo atualizar schemas desatualizados, como a tabela `receita`, e criar tabelas novas, como `cno` e `rntrc`.

Para deploy em container com credencial via env, gere o valor com `base64 -w 0 arquivo.json` e configure `OPENCNPJ_GOOGLE_CREDENTIALS_BASE64` como secret. O entrypoint decodifica a credencial em arquivo temporário, ativa `gcloud auth activate-service-account` e remove o arquivo antes de iniciar o deploy.

### Página estática

- Dentro de `src/Page`:
  - `npm install`
  - `npm run dev` para desenvolvimento local
  - `npm run build` para gerar a versão estática em `src/Page/dist`

A página é implementada em React + TypeScript e continua sendo 100% estática no artefato final. O `index.html` de publicação deve ser o gerado em `src/Page/dist`, não o arquivo fonte usado pelo Vite em `src/Page/index.html`.

## Publicação

- Os shards no R2 são publicados em releases versionados, por exemplo `files/shards/releases/{release_id}/{prefix}.ndjson`.
- Cada dataset publicado também gera um ZIP estável por dataset em `files/releases/{dataset}/data.zip` (ex.: `receita`, `cno`, `rntrc`), referenciado no `info.json` com tamanho e MD5.
- Módulos históricos publicam ZIPs imutáveis por segmento em `files/releases/{dataset}/segments/{segmento}/data.zip`, shards em `files/shards/modules/{dataset}/segments/{segmento}/{release_id}` e roteamento em `files/shards/modules/{dataset}/routing/{release_id}`. Uma atualização mensal envia apenas o novo segmento e o novo índice de roteamento completo.
- A API publicada consome os `*.ndjson` e `*.index.bin` do release ativo no R2, onde `prefix` usa os 3 primeiros caracteres do CNPJ normalizado.
- Cada linha do `*.ndjson` representa um CNPJ e o `*.index.bin` guarda `offset` e `length` exatos para leitura direta no Worker.
- O contrato de CNPJ já aceita formato alfanumérico: 12 caracteres alfanuméricos + 2 dígitos finais.
- O arquivo `info.json` continua sendo publicado com metadados do release ativo, `storage_release_id`, ZIP principal da Receita e o mapa `datasets` com metadados de ZIP por base. `datasets.receita.source_snapshot_month` informa a competência (`YYYY-MM`) dos arquivos da Receita usados na publicação, e é `null` enquanto nenhuma base nova tiver sido publicada com o campo.

## Deploy

- Use `src/scripts/deploy.sh` para orquestrar o release:
  - roda o ETL com release versionado
  - ignora BigQuery com aviso quando `BigQuery.Enabled=false`
  - valida `OPENCNPJ_BIGQUERY_ENABLED` ou `BigQuery.Enabled`, `OPENCNPJ_BIGQUERY_PROJECT_ID` ou `BigQuery.ProjectId`, `BigQuery.Dataset`, o comando `bq` configurado e o acesso ao dataset quando BigQuery está habilitado
  - copia `info.json` e `*.index.bin` do release gerado para `src/Worker/assets`
  - executa `npm test` no Worker
  - faz `npx wrangler deploy`
  - valida `/info`, um CNPJ canônico e o mesmo CNPJ mascarado
  - remove o release antigo do bucket só depois da validação
- `--month YYYY-MM` reprocessa a base da Receita dessa competência e mantém os módulos já publicados. O `info.json` publicado é obrigatório, exceto com `--ignore-published-info`, que refaz todos os módulos e serve para o primeiro release em um storage vazio.
- `--lgpd` aplica o `lgpd.json` ao release já publicado, sem refazer a base (veja [LGPD](#lgpd)).

## Contribuição

- Abra issues para discutir mudanças.
- Faça fork, crie uma branch descritiva e envie PR.
- Mantenha commits pequenos e o projeto compilando (`cargo test` em `src/ETL/Processor`).
