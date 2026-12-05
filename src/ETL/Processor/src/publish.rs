//! Publicação dos shards, dos ZIPs e do roteamento de um release.
//!
//! Cada release tem a própria pasta no storage. Só o info.json, enviado no fim, faz a API passar a usá-la.
use crate::archive::{self, Archive};
use crate::config::Config;
use crate::info::{self, Zip};
use crate::integrations::Outcome;
use crate::module;
use crate::rclone::Remote;
use crate::routing;
use crate::shard_writer::read_index;
use crate::shards;
use crate::spill::parallel;
use anyhow::{Context, Result, ensure};
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

pub const DATA: &str = ".ndjson";
pub const INDEX: &str = ".index.bin";

pub struct Publisher<'a> {
    pub cfg: &'a Config,
    pub remote: &'a Remote<'a>,
    pub release: &'a str,
    pub skip_zip: bool,
}

/// Pasta local do release da base.
pub fn release_dir(cfg: &Config, month: &str, release: &str) -> PathBuf {
    cfg.paths.output_dir.join(month).join("releases").join(release)
}

/// Pasta dos shards da base no storage.
pub fn base_path(release: &str) -> String {
    format!("shards/releases/{release}")
}

/// ZIP público de `receita`, `{módulo}` ou `{módulo}/segments/{segmento}`.
pub fn zip_path(dataset: &str) -> String {
    format!("releases/{dataset}/data.zip")
}

impl Publisher<'_> {
    /// Gera e envia os shards da base. O ZIP fica para depois dos módulos: ele não tem pasta por release, e o MD5 publicado
    /// só muda com o info.json.
    pub fn base(&self, month: &str) -> Result<info::Info> {
        let dir = release_dir(self.cfg, month, self.release);
        let (shard_dir, zip) = (dir.join("shards"), dir.join("data.zip"));
        let zip =
            shards::export(self.cfg, &self.cfg.paths.parquet_dir.join(month), &shard_dir, (!self.skip_zip).then_some(&zip))?;
        let indexes = crate::list_files(&shard_dir, INDEX)?;
        self.remote.upload_files(&shard_dir, &base_path(self.release), &shard_names(&shard_dir)?)?;
        let mut total = 0;
        for index in &indexes {
            total += read_index(index)?.len() as u64;
        }
        let zip = zip_info("receita", zip);
        Ok(info::Info::new(self.release, month, total, indexes.len(), self.cfg.shards.prefix_length, zip))
    }

    pub fn upload_zip(&self, dataset: &str, local: &Path) -> Result<()> {
        self.remote.upload(local, &zip_path(dataset), false)
    }

    /// Módulos publicados depois deste release: os que mudaram, e os demais como estavam.
    pub fn modules(
        &self,
        outcomes: &[Outcome],
        published: &BTreeMap<String, info::Module>,
    ) -> Result<BTreeMap<String, info::Module>> {
        let mut modules = published.clone();
        for outcome in outcomes.iter().filter(|outcome| outcome.changed) {
            let key = outcome.module.key;
            println!("{key}: publicando");
            let published = self.module(outcome, published.get(key)).with_context(|| format!("módulo {key}"))?;
            modules.insert(key.to_owned(), published);
        }
        Ok(modules)
    }

    fn module(&self, outcome: &Outcome, previous: Option<&info::Module>) -> Result<info::Module> {
        let (key, state) = (outcome.module.key, &outcome.state);
        let mut module = info::Module {
            json_property_name: key.to_owned(),
            storage_release_id: self.release.to_owned(),
            schema_version: state.schema_version.clone(),
            source_version: state.source_version.clone(),
            updated_at: state.updated_at,
            record_count: outcome.rebuilt.context("módulo alterado sem Parquet novo")?,
            zip: Zip::default(),
            routing_release_id: None,
            segment_collection_property: outcome.module.collection.map(str::to_owned),
            segments: None,
        };
        if outcome.module.collection.is_some() {
            let (segments, routing) = self.segments(outcome, previous)?;
            module.record_count = segments.iter().map(|segment| segment.record_count).sum();
            module.storage_release_id = routing.clone();
            module.routing_release_id = Some(routing);
            module.segments = Some(segments);
        } else {
            (_, module.zip) = self.shards(key, state.parquet_glob.as_deref().context("módulo sem Parquet")?)?;
        }
        Ok(module)
    }

    /// Publica os segmentos que mudaram e devolve todos, com o release do roteamento.
    fn segments(&self, outcome: &Outcome, previous: Option<&info::Module>) -> Result<(Vec<info::Segment>, String)> {
        let (key, state) = (outcome.module.key, &outcome.state);
        let sources = state.segments.as_deref().unwrap_or_default();
        let published = previous.and_then(|module| module.segments.as_deref()).unwrap_or_default();
        let mut segments: BTreeMap<&str, info::Segment> =
            published.iter().map(|segment| (segment.id.as_str(), segment.clone())).collect();
        let mut removed = Vec::new();
        for id in sources.iter().flat_map(|source| &source.replaces_segment_ids) {
            if segments.remove(id.as_str()).is_some() {
                removed.push(id.clone());
            }
        }
        if previous.is_some_and(|module| module.schema_version != state.schema_version) {
            let missing: Vec<_> = segments.keys().filter(|id| !sources.iter().any(|source| source.id == **id)).collect();
            ensure!(missing.is_empty(), "a mudança de formato exige refazer todos os segmentos; faltam {missing:?}");
            segments.clear();
        }

        let mut changed = BTreeMap::new();
        for source in sources {
            if segments.get(source.id.as_str()).is_some_and(|segment| segment.source_version == source.source_version) {
                continue;
            }
            println!("{key}/{}: publicando {} CNPJs", source.id, source.record_count);
            let (dir, zip) = self.shards(&format!("{key}/segments/{}", source.id), &source.parquet_glob)?;
            changed.insert(source.id.clone(), dir);
            let segment = info::Segment {
                id: source.id.clone(),
                source_version: source.source_version.clone(),
                updated_at: source.updated_at,
                record_count: source.record_count,
                storage_release_id: self.release.to_owned(),
                zip,
            };
            segments.insert(&source.id, segment);
        }

        let previous = previous.and_then(|module| module.routing_release_id.as_deref());
        let routing = match previous.filter(|_| changed.is_empty() && removed.is_empty()) {
            Some(release) => release.to_owned(),
            None => {
                self.routing(key, previous, &removed, &changed)?;
                self.release.to_owned()
            }
        };
        Ok((segments.into_values().collect(), routing))
    }

    fn routing(&self, key: &str, previous: Option<&str>, removed: &[String], changed: &BTreeMap<String, PathBuf>) -> Result<()> {
        let releases = self.cfg.paths.output_dir.join("shards/modules").join(key).join("routing/releases");
        let path = |release: &str| format!("shards/modules/{key}/routing/{release}");
        let previous = previous.map(|release| (release, releases.join(release)));
        if let Some((release, dir)) = &previous
            && !crate::list_files(dir, routing::SUFFIX).is_ok_and(|files| !files.is_empty())
        {
            self.remote.download_dir(&path(release), dir)?;
        }
        let dir = releases.join(self.release);
        self.discard(&dir, &path(self.release))?;
        let files = routing::build(previous.as_ref().map(|(_, dir)| dir.as_path()), removed, changed, &dir)?;
        ensure!(!files.is_empty(), "o roteamento ficou vazio");
        self.remote.upload_files(&dir, &path(self.release), &files)
    }

    /// Gera e envia os shards e o ZIP de um Parquet. `dataset` é `{módulo}` ou `{módulo}/segments/{segmento}`.
    fn shards(&self, dataset: &str, parquet: &Path) -> Result<(PathBuf, Zip)> {
        let dir = self.cfg.paths.output_dir.join("shards/modules").join(dataset).join("releases").join(self.release);
        let path = format!("shards/modules/{dataset}/{}", self.release);
        let archive = dir.join("data.zip");
        // O ZIP é o último a ficar pronto: se ele já existe e os dados não mudaram, uma execução anterior parou no envio.
        let mut zip = None;
        if is_newer(&archive, parquet)? {
            zip = Some(archive::checksum(&archive)?);
        } else {
            self.discard(&dir, &path)?;
            module::export(parquet, &dir)?;
            if !self.skip_zip {
                zip = Some(self.zip(&crate::list_files(&dir, DATA)?, &archive)?);
            }
        }
        self.remote.upload_files(&dir, &path, &shard_names(&dir)?)?;
        if zip.is_some() {
            self.upload_zip(dataset, &archive)?;
        }
        Ok((dir, zip_info(dataset, zip)))
    }

    /// Apaga o que uma tentativa anterior deste release gerou e enviou: a fonte pode ter mudado desde então, e os prefixos
    /// que ela não tem mais continuariam na API.
    fn discard(&self, dir: &Path, path: &str) -> Result<()> {
        if dir.exists() {
            self.remote.purge(path)?;
        }
        crate::remove_dir(dir)
    }

    fn zip(&self, shards: &[PathBuf], target: &Path) -> Result<(u64, String)> {
        let mut archive = Archive::create(target)?;
        // Um lote por vez, porque cada shard comprimido fica em memória até ser gravado.
        for chunk in shards.chunks(2 * self.cfg.workers()) {
            for entry in
                parallel(self.cfg.workers(), chunk.len(), |index| Ok(archive::entry_from_file(&chunk[index])?.finish()?))?
            {
                archive.append(entry.into_inner())?;
            }
        }
        archive.finish()
    }
}

fn shard_names(dir: &Path) -> Result<Vec<String>> {
    let mut names = Vec::new();
    for suffix in [DATA, INDEX] {
        names.extend(crate::list_files(dir, suffix)?.iter().map(|path| path.file_name().unwrap().to_string_lossy().into_owned()));
    }
    ensure!(!names.is_empty(), "nenhum shard em {}", dir.display());
    Ok(names)
}

fn zip_info(dataset: &str, zip: Option<(u64, String)>) -> Zip {
    let Some((zip_size, zip_md5checksum)) = zip else { return Zip::default() };
    Zip { zip_available: true, zip_size, zip_url: format!("https://file.opencnpj.org/{}", zip_path(dataset)), zip_md5checksum }
}

/// O arquivo existe e foi gravado depois de todos os Parquets da origem.
pub fn is_newer(file: &Path, parquet: &Path) -> Result<bool> {
    let Ok(metadata) = fs::metadata(file) else { return Ok(false) };
    let mut newest = None;
    for source in crate::parquet_files(parquet)? {
        newest = newest.max(Some(fs::metadata(source)?.modified()?));
    }
    Ok(newest.is_some_and(|newest| metadata.modified().is_ok_and(|modified| modified >= newest)))
}
