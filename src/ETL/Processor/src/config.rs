//! config.json do diretório atual. Campo obrigatório ausente é erro: um padrão silencioso poderia desligar uma
//! integração ou publicar no lugar errado.
use anyhow::{Context, Result, bail, ensure};
use serde::Deserialize;
use std::env;
use std::path::PathBuf;

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct Config {
    pub paths: Paths,
    pub rclone: Rclone,
    pub shards: Shards,
    pub downloader: Downloader,
    pub cno_integration: Cno,
    pub rntrc_integration: Rntrc,
    pub portal_transparencia_integration: Portal,
    pub big_query: BigQuery,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct Paths {
    pub data_dir: PathBuf,
    pub parquet_dir: PathBuf,
    pub output_dir: PathBuf,
    pub download_dir: PathBuf,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct Rclone {
    #[serde(default)]
    pub executable: String,
    pub remote_base: String,
    pub transfers: usize,
    pub upload_verification_retries: u32,
    pub upload_verification_delay_seconds: u64,
    pub command_timeout_seconds: u64,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct Shards {
    pub prefix_length: usize,
    pub max_parallel_processing: usize,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct Downloader {
    pub parallel_downloads: usize,
    pub public_share_root: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct Cno {
    pub enabled: bool,
    pub public_share_root: String,
    pub zip_file_name: String,
    pub refresh_hours: i64,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct Rntrc {
    pub enabled: bool,
    pub package_show_url: String,
    pub refresh_hours: i64,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct Portal {
    pub enabled: bool,
    pub catalog_base_url: String,
    #[serde(default)]
    pub enabled_datasets: Vec<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct BigQuery {
    pub enabled: bool,
    #[serde(default)]
    pub project_id: String,
    #[serde(default)]
    pub dataset: String,
    #[serde(default)]
    pub table_prefix: String,
    #[serde(default)]
    pub location: String,
    #[serde(default)]
    pub bq_executable: String,
}

impl Config {
    pub fn load() -> Result<Self> {
        let raw = std::fs::read_to_string("config.json").context("config.json")?;
        Self::parse(&raw, |name| env::var(name).ok().filter(|value| !value.trim().is_empty()))
    }

    fn parse(raw: &str, variable: impl Fn(&str) -> Option<String>) -> Result<Self> {
        let mut config: Self = serde_json::from_str(raw.trim_start_matches('\u{feff}')).context("config.json inválido")?;
        if let Some(remote) = variable("RCLONE_REMOTE") {
            config.rclone.remote_base = remote;
        }
        if let Some(enabled) = variable("OPENCNPJ_BIGQUERY_ENABLED") {
            config.big_query.enabled = match enabled.trim().to_lowercase().as_str() {
                "true" => true,
                "false" => false,
                _ => bail!("OPENCNPJ_BIGQUERY_ENABLED deve ser true ou false."),
            };
        }
        if let Some(project) = variable("OPENCNPJ_BIGQUERY_PROJECT_ID") {
            config.big_query.project_id = project;
        }
        let trim = |value: &mut String, default: &str| {
            let trimmed = value.trim();
            *value = if trimmed.is_empty() { default } else { trimmed }.to_owned();
        };
        trim(&mut config.rclone.executable, "rclone");
        trim(&mut config.big_query.bq_executable, "bq");
        for value in [
            &mut config.big_query.project_id, &mut config.big_query.dataset, &mut config.big_query.table_prefix,
            &mut config.big_query.location,
        ] {
            trim(value, "");
        }
        ensure!(config.rclone.command_timeout_seconds > 0, "Rclone.CommandTimeoutSeconds deve ser maior que zero.");
        ensure!((1..=12).contains(&config.shards.prefix_length), "Shards.PrefixLength deve ficar entre 1 e 12.");
        let bigquery = &config.big_query;
        let identifier = |name: &str| {
            !name.starts_with(|char: char| char.is_ascii_digit())
                && name.chars().all(|char| char.is_ascii_alphanumeric() || char == '_')
        };
        if bigquery.enabled {
            ensure!(!bigquery.project_id.is_empty(), "BigQuery.ProjectId é obrigatório quando BigQuery.Enabled=true.");
            ensure!(!bigquery.dataset.is_empty() && identifier(&bigquery.dataset), "BigQuery.Dataset deve ser um identificador.");
            ensure!(identifier(&bigquery.table_prefix), "BigQuery.TablePrefix deve ser vazio ou um identificador.");
        }
        Ok(config)
    }

    pub fn workers(&self) -> usize {
        self.shards.max_parallel_processing.max(1)
    }
}

#[cfg(test)]
pub mod tests {
    use super::*;

    /// O config.json versionado, com as variáveis informadas.
    pub fn with(variables: &[(&str, &str)]) -> Result<Config> {
        Config::parse(include_str!("../config.json"), |name| {
            variables.iter().find(|(key, _)| *key == name).map(|(_, value)| value.to_string())
        })
    }

    #[test]
    fn environment_overrides_the_file() {
        let config = with(&[]).unwrap();
        assert!(!config.big_query.enabled && config.rclone.executable == "rclone");

        let config = with(&[
            ("RCLONE_REMOTE", "outro:base"),
            ("OPENCNPJ_BIGQUERY_ENABLED", " True "),
            ("OPENCNPJ_BIGQUERY_PROJECT_ID", " projeto "),
        ])
        .unwrap();
        assert_eq!(config.rclone.remote_base, "outro:base");
        assert!(config.big_query.enabled && config.big_query.project_id == "projeto");
        assert!(with(&[("OPENCNPJ_BIGQUERY_ENABLED", "sim")]).is_err());
        assert!(with(&[("OPENCNPJ_BIGQUERY_ENABLED", "true")]).is_err(), "falta o projeto");
    }

    #[test]
    fn invalid_files_are_refused() {
        assert!(Config::parse("{}", |_| None).is_err());
        let raw = include_str!("../config.json").replace("21600", "0");
        assert!(Config::parse(&raw, |_| None).is_err());
    }
}
