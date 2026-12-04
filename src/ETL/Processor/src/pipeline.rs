//! Um ciclo completo: baixa o que mudou, gera, publica e só no fim troca o info.json.
use crate::config::Config;
use crate::info::Info;
use crate::publish::{self, Publisher};
use crate::rclone::Remote;
use crate::{bq, convert, dates, http, integrations, receita, remove_dir, sources};
use anyhow::{Context, Result, ensure};
use jiff::Timestamp;
use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

#[derive(Default)]
pub struct Options {
    pub month: Option<String>,
    pub release: Option<String>,
    pub skip_zip: bool,
    pub ignore_published: bool,
    pub cleanup: bool,
}

/// Lê o info.json publicado.
pub fn published_info(remote: &Remote) -> Result<Info> {
    let content = remote.read("info.json")?.context("Nenhum info.json publicado no storage.")?;
    serde_json::from_slice(&content).context("info.json publicado inválido")
}

/// Devolve false se não havia nada novo para publicar.
pub fn run(cfg: &Config, options: &Options) -> Result<bool> {
    let (agent, remote) = (http::agent(), Remote(&cfg.rclone));
    let modules = sources::enabled(cfg)?;
    let release = match &options.release {
        Some(release) => release.clone(),
        None => sha256_id(),
    };
    ensure!(
        !release.is_empty() && release.bytes().all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_')),
        "O release deve ter só letras, números, - e _."
    );
    let published = published_info(&remote);
    if let Ok(info) = &published
        && info.uses(&release)
    {
        // Refazer por cima trocaria os shards sob os índices que o Worker já tem.
        println!("O release {release} já está publicado; falta só o deploy do Worker.");
        write_info(info, &publish::release_dir(cfg, &local_month(info), &release))?;
        return Ok(true);
    }
    let published = if options.ignore_published { None } else { Some(published?) };

    let mut month = new_month(cfg, &agent, options, published.as_ref())?;
    ensure!(month.is_some() || published.is_some(), "Publicar só os módulos exige uma base já publicada.");
    if let Some(new) = &month {
        println!("Receita: nova base de {new}");
        let wait = options.month.is_none() && published.is_some();
        if !receita::fetch(cfg, &agent, new, &release, wait)? {
            month = None;
        }
    }

    let nothing = BTreeMap::new();
    let published_modules = published.as_ref().map_or(&nothing, |info| &info.datasets.modules);
    let outcomes = integrations::run(cfg, &agent, &remote, modules, published_modules)?;
    if month.is_none() && !outcomes.iter().any(|outcome| outcome.changed) {
        println!("Nada novo para publicar.");
        return Ok(false);
    }

    println!("Release {release}");
    let publisher = Publisher { cfg, remote: &remote, release: &release, skip_zip: options.skip_zip };
    let mut base = None;
    if let Some(month) = &month {
        convert::run(cfg, &cfg.paths.data_dir.join(month), &cfg.paths.parquet_dir.join(month))?;
        println!("Receita: gerando e enviando os shards");
        base = Some(publisher.base(month)?);
    }
    let modules = publisher.modules(&outcomes, published_modules)?;
    // A pasta local de um release só de módulos fica no mês da base publicada.
    let local_month = month.clone().unwrap_or_else(|| local_month(published.as_ref().unwrap()));
    let release_dir = publish::release_dir(cfg, &local_month, &release);
    if base.as_ref().is_some_and(|base| base.datasets.receita.zip.zip_available) {
        println!("Receita: enviando o ZIP");
        publisher.upload_zip("receita", &release_dir.join("data.zip"))?;
    }
    if cfg.big_query.enabled {
        bq::publish(&cfg.big_query, &release, &bq::tables(cfg, month.as_deref(), &outcomes)?, None)?;
    }

    let mut info = base.or(published).unwrap();
    info.set_modules(modules);
    write_info(&info, &release_dir)?;
    remote.upload(&release_dir.join("info.json"), "info.json", true)?;
    integrations::save(cfg, &remote, &outcomes)?;

    if options.cleanup {
        for dir in [
            cfg.paths.download_dir.join(&local_month),
            cfg.paths.data_dir.join(&local_month),
            cfg.paths.data_dir.join("integrations"),
        ] {
            remove_dir(&dir)?;
        }
    }
    println!("Release {release} publicado");
    Ok(true)
}

fn local_month(published: &Info) -> String {
    published.month().map_or_else(dates::current_month, str::to_owned)
}

/// O deploy.sh lê este arquivo para montar o Worker.
fn write_info(info: &Info, release_dir: &Path) -> Result<()> {
    fs::create_dir_all(release_dir)?;
    Ok(fs::write(release_dir.join("info.json"), serde_json::to_vec(info)?)?)
}

/// Mês da Receita a processar, ou None se a base publicada continua valendo.
fn new_month(cfg: &Config, agent: &ureq::Agent, options: &Options, published: Option<&Info>) -> Result<Option<String>> {
    if let Some(month) = &options.month {
        ensure!(
            receita::months(cfg, agent)?.contains(month),
            "Mês {month} não encontrado no compartilhamento público da Receita."
        );
        return Ok(Some(month.clone()));
    }
    let current = dates::current_month();
    if published.and_then(Info::month) == Some(&current) {
        return Ok(None);
    }
    Ok(receita::months(cfg, agent)?.contains(&current).then_some(current))
}

fn sha256_id() -> String {
    sources::sha256(&format!("{}|{}", Timestamp::now(), std::process::id()))[..16].to_owned()
}
