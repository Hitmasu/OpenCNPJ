//! Carga das tabelas do BigQuery pelo comando `bq`.
//!
//! Tudo é carregado antes em tabelas temporárias: as definitivas só são trocadas quando todas as cargas deram certo.
use crate::bigquery;
use crate::config::{self, Config};
use crate::integrations::Outcome;
use crate::publish::is_newer;
use crate::sources::sha256;
use anyhow::{Context, Result, bail, ensure};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::thread;
use std::time::Duration;

pub const RECEITA: &str = "receita";
const ATTEMPTS: u32 = 4;
const RETRY_DELAY: Duration = Duration::from_secs(15);

pub struct Table {
    pub name: String,
    pub files: Vec<PathBuf>,
}

/// Prepara os Parquets. `month` é o mês da base, se ela foi refeita neste ciclo.
pub fn tables(cfg: &Config, month: Option<&str>, outcomes: &[Outcome]) -> Result<Vec<Table>> {
    let mut tables = Vec::new();
    if let Some(month) = month {
        tables.push(Table { name: RECEITA.to_owned(), files: bigquery::receita(cfg, &cfg.paths.parquet_dir.join(month))? });
    }
    for outcome in outcomes {
        let key = outcome.module.key;
        let parquets = outcome.state.parquets();
        let files = parquets.into_iter().map(|parquet| prepare(cfg, key, parquet)).collect::<Result<_>>();
        tables.push(Table { name: key.to_owned(), files: files.with_context(|| format!("módulo {key}"))? });
    }
    Ok(tables)
}

/// Um Parquet só, com as colunas da tabela. Reaproveita o da última vez se o módulo não mudou.
fn prepare(cfg: &Config, key: &str, parquet: &Path) -> Result<PathBuf> {
    let columnar = matches!(key, "cno" | "rntrc");
    let target = if columnar {
        parquet.with_file_name("bigquery").join(format!("{key}.parquet"))
    } else if parquet.ends_with("*.parquet") {
        let name = &sha256(&parquet.to_string_lossy())[..16];
        cfg.paths.parquet_dir.join("bigquery/integrations").join(key).join(format!("{name}.parquet"))
    } else {
        return Ok(parquet.to_owned());
    };
    if !is_newer(&target, parquet)? {
        fs::create_dir_all(target.parent().unwrap())?;
        if columnar { bigquery::module(cfg, key, parquet, &target) } else { bigquery::compact(parquet, &target) }?;
    }
    Ok(target)
}

/// Troca as tabelas inteiras ou, com `only`, só as linhas desses CNPJs.
pub fn publish(cfg: &config::BigQuery, release: &str, tables: &[Table], only: Option<&[String]>) -> Result<()> {
    let spec = |table: &str| format!("{}:{}.{table}", cfg.project_id, cfg.dataset);
    let suffix = release.replace(|char: char| !char.is_ascii_alphanumeric(), "_");
    let target = |table: &Table| format!("{}{}", cfg.table_prefix, table.name);
    let staging = |table: &Table| format!("{}__staging_{suffix}", target(table));

    run(cfg, &["show", "--format=none", &format!("{}:{}", cfg.project_id, cfg.dataset)])?;
    for table in tables {
        ensure!(!table.files.is_empty(), "tabela {} sem Parquet", table.name);
        println!("BigQuery: carregando {} ({} arquivos)", table.name, table.files.len());
        for (part, file) in table.files.iter().enumerate() {
            let mut args = vec!["load"];
            // A primeira parte apaga o que uma execução interrompida tiver deixado; as outras acrescentam.
            args.extend((part == 0).then_some("--replace"));
            let (staging, file) = (spec(&staging(table)), file.to_string_lossy());
            args.extend(["--source_format=PARQUET", &staging, &file]);
            run(cfg, &args)?;
        }
    }
    for table in tables {
        println!("BigQuery: publicando {}", table.name);
        match only {
            // A linha é trocada inteira, e não coluna a coluna, para não repetir aqui a lista de campos da LGPD.
            // O MERGE é atômico: nenhuma consulta vê o CNPJ ausente ou duplicado.
            Some(cnpjs) => {
                let name = |table: String| format!("`{}.{}.{table}`", cfg.project_id, cfg.dataset);
                let sql = format!(
                    "MERGE {} AS destino USING {} AS origem ON FALSE WHEN NOT MATCHED BY TARGET THEN INSERT ROW \
                        WHEN NOT MATCHED BY SOURCE AND destino.cnpj IN ('{}') THEN DELETE",
                    name(target(table)),
                    name(staging(table)),
                    cnpjs.join("', '")
                );
                run(cfg, &[&format!("--project_id={}", cfg.project_id), "query", "--use_legacy_sql=false", &sql])?;
            }
            None => run(cfg, &["cp", "--force", &spec(&staging(table)), &spec(&target(table))])?,
        }
    }
    for table in tables {
        run(cfg, &["rm", "--force", "--table", &spec(&staging(table))])?;
    }
    Ok(())
}

fn run(cfg: &config::BigQuery, args: &[&str]) -> Result<()> {
    let mut command = Command::new(&cfg.bq_executable);
    if !cfg.location.is_empty() {
        command.arg(format!("--location={}", cfg.location));
    }
    command.args(args);
    for attempt in 1.. {
        let output = command.output().with_context(|| format!("não foi possível executar {}", cfg.bq_executable))?;
        if output.status.success() {
            break;
        }
        let text = [output.stdout, output.stderr].map(|bytes| String::from_utf8_lossy(&bytes).trim().to_owned()).join("\n");
        // Só repete a falha do gcloud ao renovar a credencial, em que nada foi enviado. Repetir uma carga que caiu no meio
        // poderia duplicar linhas.
        if attempt == ATTEMPTS || !text.contains("Error retrieving auth credentials") {
            bail!("bq {} falhou ({}): {text}", args[0], output.status);
        }
        eprintln!("BigQuery: falha ao obter a credencial do gcloud (tentativa {attempt}/{ATTEMPTS})");
        thread::sleep(RETRY_DELAY * attempt);
    }
    Ok(())
}
