//! ETL do OpenCNPJ: baixa as bases oficiais, gera os shards da API e publica no storage e no BigQuery.
mod archive;
mod bigquery;
mod bq;
mod config;
mod convert;
mod csv;
mod datasets;
mod dates;
#[cfg(test)]
mod golden;
mod http;
mod info;
mod integrations;
mod lgpd;
mod module;
mod payloads;
mod pipeline;
mod publish;
mod rclone;
mod receita;
mod routing;
mod shard_writer;
mod shards;
mod sources;
mod spill;
mod table;

use anyhow::{Context, Result, bail, ensure};
use config::Config;
use pipeline::Options;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::{env, fs};

const USAGE: &str = "Uso, na pasta do config.json:
  opencnpj-etl pipeline [opções]  Publica a base do mês corrente, se ela for nova, e os módulos que mudaram.
  opencnpj-etl lgpd               Aplica o lgpd.json ao release já publicado, sem refazer a base.

Opções do pipeline:
  -m, --month AAAA-MM        Refaz a base deste mês, mesmo que já esteja publicada.
  --release-id ID            Identificador do release. Repetir o de uma execução que falhou reaproveita o que ficou pronto.
  --skip-zip                 Não gera os ZIPs.
  --ignore-published-info    Publica tudo de novo, sem consultar o info.json do storage.
  --cleanup-on-success       Apaga os downloads e os CSVs no fim.

Termina com o código 10 se não havia nada novo para publicar.";
const NOTHING_NEW: u8 = 10;

fn main() -> Result<ExitCode> {
    let args: Vec<String> = env::args().skip(1).collect();
    if args.iter().any(|arg| arg == "--help" || arg == "-h") {
        println!("{USAGE}");
        return Ok(ExitCode::SUCCESS);
    }
    match args.split_first() {
        Some((command, args)) if command == "pipeline" => {
            let options = parse(args)?;
            let published = pipeline::run(&Config::load()?, &options)?;
            Ok(if published { ExitCode::SUCCESS } else { NOTHING_NEW.into() })
        }
        Some((command, [])) if command == "lgpd" => lgpd::run(&Config::load()?).map(|()| ExitCode::SUCCESS),
        _ => bail!("{USAGE}"),
    }
}

fn parse(args: &[String]) -> Result<Options> {
    let mut options = Options::default();
    let mut args = args.iter();
    while let Some(arg) = args.next() {
        let mut value = || args.next().cloned().with_context(|| format!("{arg} exige um valor"));
        match arg.as_str() {
            "--month" | "-m" => options.month = Some(value()?),
            "--release-id" => options.release = Some(value()?),
            "--skip-zip" => options.skip_zip = true,
            "--ignore-published-info" => options.ignore_published = true,
            "--cleanup-on-success" => options.cleanup = true,
            _ => bail!("Argumento desconhecido: {arg}\n{USAGE}"),
        }
    }
    ensure!(options.month.as_deref().is_none_or(dates::is_month), "O mês deve ter o formato AAAA-MM.");
    Ok(options)
}

/// `source` pode ser um arquivo ou `diretório/*.parquet`.
fn parquet_files(source: &Path) -> Result<Vec<PathBuf>> {
    if source.ends_with("*.parquet") { list_files(source.parent().unwrap(), ".parquet") } else { Ok(vec![source.to_owned()]) }
}

/// Arquivos de um diretório (sem recursão) com o sufixo, em ordem de nome.
fn list_files(dir: &Path, suffix: &str) -> Result<Vec<PathBuf>> {
    let mut files = Vec::new();
    for entry in fs::read_dir(dir)? {
        let path = entry?.path();
        if path.to_string_lossy().ends_with(suffix) {
            files.push(path);
        }
    }
    files.sort();
    Ok(files)
}

fn remove_dir(dir: &Path) -> Result<()> {
    match fs::remove_dir_all(dir) {
        Err(error) if error.kind() != std::io::ErrorKind::NotFound => Err(error.into()),
        _ => Ok(()),
    }
}

/// Espera o que foi gravado chegar ao disco. Vem antes de um arquivo ou marcador que significa "pronto": sem isso, depois
/// de uma queda de energia o nome final pode existir com o conteúdo vazio.
fn sync(path: &Path) {
    // Sem o comando `sync -f` (macOS), só se perde essa garantia.
    let _ = std::process::Command::new("sync").arg("-f").arg(path).stderr(std::process::Stdio::null()).status();
}

/// Dá o nome final a um arquivo ou pasta que ficou pronto.
fn commit(partial: &Path, target: &Path) -> Result<()> {
    sync(partial);
    Ok(fs::rename(partial, target)?)
}

/// `caminho` + `.sufixo`, sem trocar a extensão que já existe.
fn suffixed(path: &Path, suffix: &str) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(suffix);
    name.into()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_the_options() {
        let parse = |args: &str| parse(&args.split_whitespace().map(str::to_owned).collect::<Vec<_>>());
        let options = parse("--release-id abc -m 2026-11 --skip-zip").unwrap();
        assert_eq!((options.release.as_deref(), options.month.as_deref()), (Some("abc"), Some("2026-11")));
        assert!(options.skip_zip && !options.ignore_published && !options.cleanup);
        for args in ["--month", "--month novembro", "--outra"] {
            assert!(parse(args).is_err(), "{args}");
        }
    }

    /// Diretório novo e vazio para um teste.
    pub fn temp_dir(name: &str) -> PathBuf {
        let dir = env::temp_dir().join(format!("opencnpj-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        dir
    }
}
