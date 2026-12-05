//! Meses da base da Receita no compartilhamento público.
use crate::config::Config;
use crate::dates;
use crate::http::{self, Entry};
use crate::publish;
use crate::remove_dir;
use crate::spill::parallel;
use anyhow::{Result, ensure};
use std::fs;
use ureq::Agent;

pub fn months(cfg: &Config, agent: &Agent) -> Result<Vec<String>> {
    let entries = http::list(agent, &cfg.downloader.public_share_root)?;
    let months: Vec<_> =
        entries.into_iter().filter(|entry| entry.is_dir && dates::is_month(&entry.name)).map(|entry| entry.name).collect();
    ensure!(!months.is_empty(), "Nenhuma pasta mensal no compartilhamento público da Receita.");
    Ok(months)
}

/// Baixa e extrai o que faltar do mês. Com `wait`, devolve false se a lista de arquivos mudou desde o ciclo anterior: a
/// Receita envia os arquivos um a um, e uma base incompleta valeria pelo mês inteiro.
pub fn fetch(cfg: &Config, agent: &Agent, month: &str, release: &str, wait: bool) -> Result<bool> {
    let root = cfg.downloader.public_share_root.trim_end_matches('/');
    let mut entries = http::list(agent, &format!("{root}/{month}"))?;
    entries.retain(|entry| !entry.is_dir && entry.name.to_lowercase().ends_with(".zip"));
    entries.sort_by(|a, b| a.name.cmp(&b.name));
    ensure!(!entries.is_empty(), "Nenhum ZIP da Receita em {month}.");

    let (downloads, extracted) = (cfg.paths.download_dir.join(month), cfg.paths.data_dir.join(month));
    let parquets = cfg.paths.parquet_dir.join(month);
    let source = parquets.join("origem.txt");
    let line = |entry: &Entry| format!("{} {:?} {:?}\n", entry.name, entry.length, entry.modified);
    let listing: String = entries.iter().map(line).collect();
    let saved = fs::read_to_string(&source).unwrap_or_default();
    if saved != listing {
        // O que já foi gerado para o mês saiu de outros arquivos.
        for entry in entries.iter().filter(|entry| !saved.contains(&line(entry))) {
            http::remove_if_exists(&downloads.join(&entry.name))?;
        }
        for dir in [&parquets, &extracted, &publish::release_dir(cfg, month, release)] {
            remove_dir(dir)?;
        }
        fs::create_dir_all(&parquets)?;
        fs::write(source, listing)?;
        if wait {
            println!("Receita: a lista de arquivos de {month} é nova; a base entra no próximo ciclo, se ela não mudar");
            return Ok(false);
        }
    }

    let zips = parallel(cfg.downloader.parallel_downloads.max(1), entries.len(), |index| {
        let entry = &entries[index];
        let target = downloads.join(&entry.name);
        let ready = fs::metadata(&target).is_ok_and(|file| entry.length.is_none_or(|length| length == file.len()));
        if !ready {
            println!("Receita: baixando {}", entry.name);
            http::download(agent, &entry.url, &target, entry.length)?;
        }
        Ok(target)
    })?;
    println!("Receita: extraindo {} arquivos", zips.len());
    http::extract(&zips, &extracted, &[])?;
    Ok(true)
}
