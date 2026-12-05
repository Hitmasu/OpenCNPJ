//! Fontes oficiais dos módulos: o que está publicado, com que versão, e o download dos CSVs.
//!
//! A versão diz se o módulo precisa ser refeito. O cálculo dela é o mesmo do ETL que publicou os dados atuais: mudá-lo
//! republica todos os módulos.
use crate::config::Config;
use crate::datasets::DATASETS;
use crate::dates;
use crate::http;
use anyhow::{Context, Result, bail, ensure};
use jiff::{SignedDuration, Timestamp};
use serde::Deserialize;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::ptr;
use ureq::Agent;

pub struct Module {
    pub key: &'static str,
    /// Muda quando o JSON do módulo muda de formato, para refazer tudo o que já foi publicado.
    pub schema: &'static str,
    /// Não consulta a fonte se a publicação for mais recente que isso.
    pub refresh: SignedDuration,
    /// Nome da lista no JSON dos módulos publicados em segmentos (um por ano e, no ano corrente, um por mês).
    pub collection: Option<&'static str>,
    origin: Origin,
}

enum Origin {
    Cno,
    Rntrc,
    Portal { slug: &'static str, archive: &'static str, period: Period },
}

#[derive(PartialEq)]
enum Period {
    Monthly,
    Annual,
    Single,
}
use Period::{Annual, Monthly, Single};

/// Conjuntos do Portal da Transparência: módulo, endereço no catálogo, nome do arquivo, horas, periodicidade e lista.
const PORTAL: [(&str, &str, &str, i64, Period, Option<&str>); 12] = [
    ("favorecidos_pj", "favorecidos-pj", "FavorecidosPJ", 24, Monthly, None),
    ("ceis", "ceis", "CEIS", 4, Monthly, None),
    ("cepim", "cepim", "CEPIM", 24, Monthly, None),
    ("cnep", "cnep", "CNEP", 4, Monthly, None),
    ("acordos_leniencia", "acordos-leniencia", "AcordosLeniencia", 4, Monthly, None),
    ("licitacoes", "licitacoes", "Licitacoes", 24, Monthly, Some("licitacoes")),
    ("contratos", "compras", "Compras", 24, Monthly, Some("contratos")),
    ("renuncias_fiscais", "renuncias", "RenunciasFiscais", 24, Annual, Some("renuncias")),
    ("notas_fiscais", "notas-fiscais", "NFe", 24, Monthly, Some("notas_fiscais")),
    ("convenios", "convenios", "Convenios", 24, Monthly, None),
    ("emendas_parlamentares", "emendas-parlamentares", "EmendasParlamentares", 24, Single, None),
    (
        "emendas_documentos",
        "emendas-parlamentares-documentos",
        "EmendasParlamentaresPorDocumento",
        24,
        Annual,
        Some("documentos"),
    ),
];

const FIRST_YEAR: i16 = 2013;
/// Arquivos corrompidos na origem (módulo, data): o segmento sai sem eles.
const UNAVAILABLE: [(&str, &str); 1] = [("licitacoes", "201812")];

/// Módulos ligados no config.json.
pub fn enabled(cfg: &Config) -> Result<Vec<Module>> {
    let mut modules = Vec::new();
    let (cno, rntrc, portal) = (&cfg.cno_integration, &cfg.rntrc_integration, &cfg.portal_transparencia_integration);
    for (enabled, key, schema, hours, origin) in [
        (cno.enabled, "cno", "2", cno.refresh_hours, Origin::Cno),
        (rntrc.enabled, "rntrc", "1", rntrc.refresh_hours, Origin::Rntrc),
    ] {
        if enabled {
            modules.push(Module { key, schema, refresh: SignedDuration::from_hours(hours.max(1)), collection: None, origin });
        }
    }
    let is = |name: &str, key: &str, slug: &str| [key, slug].iter().any(|known| known.eq_ignore_ascii_case(name.trim()));
    for name in &portal.enabled_datasets {
        ensure!(
            PORTAL.iter().any(|(key, slug, ..)| is(name, key, slug)),
            "Dataset do Portal da Transparência desconhecido: {name}."
        );
    }
    for (key, slug, archive, hours, period, collection) in PORTAL {
        let names = &portal.enabled_datasets;
        if portal.enabled && (names.is_empty() || names.iter().any(|name| is(name, key, slug))) {
            let origin = Origin::Portal { slug, archive, period };
            modules.push(Module { key, schema: "1", refresh: SignedDuration::from_hours(hours), collection, origin });
        }
    }
    Ok(modules)
}

pub struct Source {
    pub version: String,
    pub modified: Option<Timestamp>,
    /// O último é o mais recente. Só os módulos em segmentos usam os anteriores.
    artifacts: Vec<Artifact>,
}

pub struct Artifact {
    url: String,
    file: String,
    /// Só a do mais recente é conhecida.
    length: Option<u64>,
    /// `AAAAMMDD`, `AAAAMM` ou `AAAA` no Portal.
    date: String,
}

impl Source {
    pub fn latest(&self) -> &Artifact {
        self.artifacts.last().unwrap()
    }
}

pub struct Segment<'a> {
    pub id: String,
    pub version: String,
    /// Segmentos mensais que um ano encerrado substitui.
    pub replaces: Vec<String>,
    pub artifacts: Vec<&'a Artifact>,
    /// Inclui o arquivo mais recente; os demais não mudam mais.
    pub is_head: bool,
}

impl Module {
    pub fn find_source(&self, cfg: &Config, agent: &Agent) -> Result<Source> {
        match &self.origin {
            Origin::Cno => cno(agent, &cfg.cno_integration.public_share_root, &cfg.cno_integration.zip_file_name),
            Origin::Rntrc => rntrc(&agent.get(&cfg.rntrc_integration.package_show_url).call()?.into_string()?),
            Origin::Portal { slug, archive, period } => {
                let base = cfg.portal_transparencia_integration.catalog_base_url.trim_end_matches('/');
                self.portal(agent, &format!("{base}/{slug}"), archive, period)
            }
        }
    }

    fn portal(&self, agent: &Agent, catalog: &str, archive: &str, period: &Period) -> Result<Source> {
        let artifact = |date: String, file: String| Artifact { url: format!("{catalog}/{date}"), file, length: None, date };
        let (mut artifacts, names): (Vec<Artifact>, Vec<String>) = if *period == Single {
            (vec![artifact("UNICO".to_owned(), format!("{archive}.zip"))], vec![format!("UNICO:{archive}")])
        } else {
            let html = agent.get(catalog).call()?.into_string()?;
            parse_catalog(&html, archive, *period == Monthly)
                .into_iter()
                .map(|(date, archive)| (artifact(date.clone(), format!("{date}_{archive}.zip")), format!("{date}:{archive}")))
                .unzip()
        };
        let head = artifacts.last_mut().with_context(|| format!("Nenhum arquivo de {} em {catalog}", self.key))?;
        let response = match agent.head(&head.url).call() {
            Err(ureq::Error::Status(405 | 501, _)) => agent.get(&head.url).call()?,
            response => response?,
        };
        head.length = http::length(&response);
        let modified = dates::http(response.header("Last-Modified"));
        let etag = response.header("ETag").map(|etag| etag.trim_start_matches("W/"));
        let version = sha256(&format!(
            "{}|{}:{}|{}|{}|{}",
            self.key,
            head.date,
            sha256(&names.join("|")),
            etag.unwrap_or("unknown"),
            or_unknown(head.length),
            or_unknown(modified.map(dates::iso)),
        ));
        Ok(Source { version, modified, artifacts })
    }

    pub fn segments<'a>(&self, source: &'a Source, current_year: i16) -> Vec<Segment<'a>> {
        let monthly = matches!(self.origin, Origin::Portal { period: Monthly, .. });
        let mut segments: BTreeMap<String, Vec<&Artifact>> = BTreeMap::new();
        for artifact in &source.artifacts {
            let year: i16 = artifact.date[..4].parse().unwrap();
            if UNAVAILABLE.contains(&(self.key, &artifact.date)) {
                println!("{}: {} está corrompido na origem e fica de fora", self.key, artifact.file);
            } else if (FIRST_YEAR..=current_year).contains(&year) {
                let id =
                    if monthly && year == current_year { format!("{year}-{}", &artifact.date[4..6]) } else { year.to_string() };
                segments.entry(id).or_default().push(artifact);
            }
        }
        let segment = |(id, artifacts): (String, Vec<&'a Artifact>)| {
            let is_head = ptr::eq(*artifacts.last().unwrap(), source.latest());
            let dates: Vec<&str> = artifacts.iter().map(|artifact| artifact.date.as_str()).collect();
            let state = if is_head { &source.version } else { "closed" };
            let version = sha256(&format!("{}|{id}|{}|{state}", self.key, dates.join(",")));
            let closed_year = monthly && id.len() == 4;
            let replaces = (1..=12).filter(|_| closed_year).map(|month| format!("{id}-{month:02}")).collect();
            Segment { id, version, replaces, artifacts, is_head }
        };
        segments.into_iter().map(segment).collect()
    }

    /// Baixa o arquivo em `dir` e devolve os CSVs. `dir` deve ser de uma versão só: o que já estiver nele é reutilizado.
    pub fn fetch(&self, agent: &Agent, artifact: &Artifact, dir: &Path) -> Result<Vec<PathBuf>> {
        let file = dir.join(&artifact.file);
        if !file.exists() {
            println!("{}: baixando {}", self.key, artifact.file);
            http::download(agent, &artifact.url, &file, artifact.length)?;
        }
        if matches!(self.origin, Origin::Rntrc) {
            return Ok(vec![file]);
        }
        let dataset = DATASETS.iter().find(|dataset| dataset.key == self.key).unwrap();
        let suffixes: Vec<&str> = dataset.tables.iter().map(|(suffix, _)| *suffix).collect();
        http::extract(&[&file], &file.with_extension(""), &suffixes)
    }
}

fn cno(agent: &Agent, root: &str, file: &str) -> Result<Source> {
    let entry = http::list(agent, root)?
        .into_iter()
        .find(|entry| !entry.is_dir && entry.name.eq_ignore_ascii_case(file))
        .with_context(|| format!("Arquivo {file} não encontrado na pasta do CNO"))?;
    let seed = match entry.etag.as_deref().map(|etag| etag.trim_matches('"')).filter(|etag| !etag.is_empty()) {
        Some(etag) => etag.to_owned(),
        None => format!(
            "{}/|{}|{}|{}",
            root.trim_end_matches('/'),
            entry.name,
            or_unknown(entry.modified.map(dates::iso)),
            or_unknown(entry.length)
        ),
    };
    let hash = matches!(seed.len(), 32 | 40 | 64) && seed.bytes().all(|byte| byte.is_ascii_hexdigit());
    let version = if hash { seed.to_lowercase() } else { sha256(&seed) };
    Ok(Source { version, modified: entry.modified, artifacts: vec![Artifact::new(entry.url, entry.name, entry.length)] })
}

/// O CSV mais recente do pacote CKAN.
fn rntrc(package: &str) -> Result<Source> {
    let package: Value = serde_json::from_str(package)?;
    ensure!(package["success"] == true, "A resposta CKAN do RNTRC não indica sucesso.");
    let resources = package["result"]["resources"].as_array().context("A resposta CKAN do RNTRC não tem resources.")?;
    let number = |value: &Value| value.as_i64().or_else(|| value.as_str()?.parse().ok());
    let modified = |resource: &Value| dates::parse(resource["last_modified"].as_str()?).ok();
    let latest = resources
        .iter()
        .filter(|resource| resource["format"].as_str().is_some_and(|format| format.eq_ignore_ascii_case("csv")))
        .filter(|resource| resource["url"].as_str().is_some_and(|url| url.starts_with("http")))
        .max_by_key(|resource| (number(&resource["position"]), modified(resource)))
        .context("Nenhum CSV no pacote CKAN do RNTRC.")?;
    let (url, modified) = (latest["url"].as_str().unwrap(), modified(latest));
    let length = number(&latest["size"]).and_then(|size| u64::try_from(size).ok());
    let version = sha256(&format!("{url}|{}|{}", or_unknown(modified.map(dates::iso)), or_unknown(length)));
    let file = url.split(['?', '#']).next().unwrap().rsplit('/').next().unwrap();
    if !file.to_lowercase().ends_with(".csv") {
        bail!("Nome de arquivo inesperado no RNTRC: {url}");
    }
    Ok(Source { version, modified, artifacts: vec![Artifact::new(url.to_owned(), file.to_owned(), length)] })
}

impl Artifact {
    fn new(url: String, file: String, length: Option<u64>) -> Self {
        Self { url, file, length, date: String::new() }
    }
}

/// Data e nome dos arquivos que a página do catálogo lista em chamadas `arquivos.push({...})`, em ordem de data.
/// Só os conjuntos anuais podem vir sem o mês.
fn parse_catalog(html: &str, archive: &str, monthly: bool) -> Vec<(String, String)> {
    #[derive(Deserialize)]
    struct Item {
        ano: String,
        mes: String,
        dia: String,
        origem: String,
    }
    let mut files: Vec<_> = html
        .split("arquivos.push(")
        .skip(1)
        .filter_map(|call| serde_json::from_str::<Item>(&call[..=call.find('}')?]).ok())
        .filter(|item| item.origem.eq_ignore_ascii_case(archive))
        .map(|item| (item.ano.len(), item.mes.len(), item.ano + &item.mes + &item.dia, item.origem))
        .filter(|(year, month, date, _)| {
            *year == 4 && (*month == 2 || *month == 0 && !monthly) && date.bytes().all(|byte| byte.is_ascii_digit())
        })
        .map(|(_, _, date, archive)| (date, archive))
        .collect();
    files.sort();
    files
}

fn or_unknown(value: Option<impl ToString>) -> String {
    value.map_or_else(|| "unknown".to_owned(), |value| value.to_string())
}

pub fn sha256(text: &str) -> String {
    format!("{:x}", Sha256::digest(text))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config;

    fn module(key: &str) -> Module {
        enabled(&config::tests::with(&[]).unwrap()).unwrap().into_iter().find(|module| module.key == key).unwrap()
    }

    fn source(dates: &[&str]) -> Source {
        let artifact = |date: &&str| Artifact { date: date.to_string(), ..Artifact::new(String::new(), String::new(), None) };
        Source { version: "v".to_owned(), modified: None, artifacts: dates.iter().map(artifact).collect() }
    }

    #[test]
    fn config_selects_the_modules() {
        let mut cfg = config::tests::with(&[]).unwrap();
        assert_eq!(enabled(&cfg).unwrap().len(), DATASETS.len());
        for module in enabled(&cfg).unwrap() {
            assert!(DATASETS.iter().any(|dataset| dataset.key == module.key), "{}", module.key);
        }
        cfg.cno_integration.enabled = false;
        cfg.portal_transparencia_integration.enabled_datasets = vec![" NOTAS-fiscais".to_owned(), "ceis".to_owned()];
        assert_eq!(
            enabled(&cfg).unwrap().iter().map(|module| module.key).collect::<Vec<_>>(),
            ["rntrc", "ceis", "notas_fiscais"]
        );
        cfg.portal_transparencia_integration.enabled_datasets.push("outro".to_owned());
        assert!(enabled(&cfg).is_err());
    }

    #[test]
    fn reads_the_portal_catalog() {
        let html = r#"<script>
            arquivos.push({"ano" : "2026", "mes" : "11", "dia" : "28", "origem" : "CEIS"});
            arquivos.push({"ano" : "2026", "mes" : "10", "dia" : "", "origem" : "ceis"});
            arquivos.push({"ano" : "2026", "mes" : "12", "dia" : "01", "origem" : "CNEP"});
            arquivos.push({"ano" : "2025", "mes" : "", "dia" : "", "origem" : "CNEP"});
            arquivos.push({"ano" : "../x", "mes" : "12", "dia" : "01", "origem" : "CEIS"});
            arquivos.push({"#;
        let files = parse_catalog(html, "CEIS", true);
        assert_eq!(files, [("202610".to_owned(), "ceis".to_owned()), ("20261128".to_owned(), "CEIS".to_owned())]);
        assert_eq!(parse_catalog(html, "CNEP", true).len(), 1);
        assert_eq!(parse_catalog(html, "CNEP", false).len(), 2);
    }

    #[test]
    fn groups_files_into_segments() {
        let module = module("licitacoes");
        let source = source(&["201212", "201811", "201812", "202511", "202512", "202601", "202602"]);
        let segments = module.segments(&source, 2026);
        let ids: Vec<_> =
            segments.iter().map(|segment| (segment.id.as_str(), segment.artifacts.len(), segment.is_head)).collect();
        assert_eq!(ids, [("2018", 1, false), ("2025", 2, false), ("2026-01", 1, false), ("2026-02", 1, true)]);
        assert_eq!(segments[1].replaces.len(), 12);
        assert_eq!((segments[1].replaces[0].as_str(), segments[3].replaces.len()), ("2025-01", 0));
        assert_eq!(segments[1].version, sha256("licitacoes|2025|202511,202512|closed"));
        assert_eq!(segments[3].version, sha256("licitacoes|2026-02|202602|v"));
    }

    #[test]
    fn annual_files_are_one_segment_per_year() {
        let module = module("renuncias_fiscais");
        let source = source(&["2025", "2026"]);
        let segments = module.segments(&source, 2026);
        assert_eq!(segments.iter().map(|segment| segment.id.as_str()).collect::<Vec<_>>(), ["2025", "2026"]);
        assert!(segments.iter().all(|segment| segment.replaces.is_empty()));
    }

    #[test]
    fn picks_the_latest_rntrc_file() {
        let package = r#"{"success":true,"result":{"resources":[
            {"format":"CSV","url":"https://host/a/novo.csv","position":"2","size":"10","last_modified":"2026-11-10T09:09:43.649438"},
            {"format":"CSV","url":"https://host/a/antigo.csv","position":1,"size":5,"last_modified":"2026-12-01T00:00:00"},
            {"format":"PDF","url":"https://host/a/dicionario.pdf","position":3}]}}"#;
        let source = rntrc(package).unwrap();
        assert_eq!((source.latest().file.as_str(), source.latest().length), ("novo.csv", Some(10)));
        assert_eq!(source.version, sha256("https://host/a/novo.csv|2026-11-10T09:09:43.6494380+00:00|10"));
        assert!(rntrc(r#"{"success":false}"#).is_err());
    }
}
