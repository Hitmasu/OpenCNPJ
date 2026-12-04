//! Decide quais módulos mudaram desde a última publicação e refaz os Parquets deles.
use crate::config::Config;
use crate::datasets::{DATASETS, Output};
use crate::dates;
use crate::info;
use crate::payloads;
use crate::rclone::Remote;
use crate::remove_dir;
use crate::sources::{Module, Source};
use anyhow::{Context, Result, ensure};
use jiff::{Timestamp, tz::TimeZone};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use ureq::Agent;

/// O que foi publicado por último e onde estão os Parquets. Fica no storage, junto da publicação.
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct State {
    pub source_version: String,
    #[serde(with = "dates")]
    pub updated_at: Timestamp,
    /// Um arquivo ou `pasta/*.parquet`; None nos módulos em segmentos.
    pub parquet_glob: Option<PathBuf>,
    pub schema_version: String,
    pub segments: Option<Vec<Segment>>,
}

#[derive(Serialize, Deserialize, Clone)]
#[serde(rename_all = "camelCase")]
pub struct Segment {
    pub id: String,
    pub source_version: String,
    #[serde(with = "dates")]
    pub updated_at: Timestamp,
    pub parquet_glob: PathBuf,
    pub record_count: u64,
    #[serde(default)]
    pub replaces_segment_ids: Vec<String>,
}

impl State {
    /// Parquets do módulo, um por segmento.
    pub fn parquets(&self) -> Vec<&Path> {
        match &self.segments {
            Some(segments) => segments.iter().map(|segment| segment.parquet_glob.as_path()).collect(),
            None => self.parquet_glob.as_deref().into_iter().collect(),
        }
    }

    fn files_exist(&self) -> bool {
        let parquets = self.parquets();
        !parquets.is_empty() && parquets.into_iter().all(exists)
    }
}

fn exists(parquet: &Path) -> bool {
    crate::parquet_files(parquet).is_ok_and(|files| files.first().is_some_and(|file| file.exists()))
}

pub struct Outcome {
    pub module: Module,
    pub state: State,
    /// Quantos CNPJs tem o Parquet, se ele foi refeito neste ciclo.
    pub rebuilt: Option<u64>,
    /// É diferente do que está publicado.
    pub changed: bool,
}

pub fn run(
    cfg: &Config,
    agent: &Agent,
    remote: &Remote,
    modules: Vec<Module>,
    published: &BTreeMap<String, info::Module>,
) -> Result<Vec<Outcome>> {
    let mut outcomes = Vec::new();
    for module in modules {
        let key = module.key;
        outcomes.push(update(cfg, agent, remote, module, published.get(key)).with_context(|| format!("módulo {key}"))?);
    }
    Ok(outcomes)
}

fn update(cfg: &Config, agent: &Agent, remote: &Remote, module: Module, published: Option<&info::Module>) -> Result<Outcome> {
    let cached = remote.read(&state_path(&module))?.and_then(|content| match serde_json::from_slice::<State>(&content) {
        Ok(state) => Some(state),
        Err(error) => {
            eprintln!("{}: estado ilegível, o módulo será refeito ({error})", module.key);
            None
        }
    });
    // Os Parquets locais só servem de ponto de partida se forem os que estão publicados.
    let previous = cached.zip(published).filter(|(state, published)| {
        state.schema_version == published.schema_version && state.source_version == published.source_version
    });
    let usable = previous.as_ref().filter(|(state, _)| state.schema_version == module.schema && state.files_exist());

    let rebuild = || -> Result<Option<(State, u64)>> {
        let now = Timestamp::now();
        if usable.is_some_and(|(_, published)| now.duration_since(published.updated_at) < module.refresh) {
            return Ok(None);
        }
        let source = module.find_source(cfg, agent)?;
        let same = |state: &State| {
            state.source_version == source.version || source.modified.is_some_and(|date| date <= state.updated_at)
        };
        if usable.is_some_and(|(state, _)| same(state)) {
            return Ok(None);
        }
        if published.is_some_and(|published| published.schema_version != module.schema) {
            // Segmentos prontos de outro formato não podem ser reaproveitados.
            remove_dir(&parquet_dir(cfg, &module))?;
        }
        build(cfg, agent, &module, &source, usable.map(|(state, _)| state), now).map(Some)
    };
    let rebuilt = match rebuild() {
        // Uma fonte fora do ar ou um arquivo truncado na origem não travam os demais módulos.
        Err(error) if usable.is_some() => {
            eprintln!("{}: {error:#}; mantendo o que está publicado", module.key);
            None
        }
        result => result?,
    };
    Ok(match (rebuilt, previous) {
        (Some((state, count)), previous) => {
            let same = |state: &State, other: &State| {
                state.source_version == other.source_version && state.schema_version == other.schema_version
            };
            let changed = previous.is_none_or(|(previous, _)| !same(&previous, &state));
            Outcome { module, state, rebuilt: Some(count), changed }
        }
        (None, Some((state, _))) => Outcome { module, state, rebuilt: None, changed: false },
        (None, None) => unreachable!("sem estado anterior o módulo é sempre refeito"),
    })
}

/// Chamado só depois do info.json: um ciclo que falhe antes disso recomeça do que está publicado.
pub fn save(cfg: &Config, remote: &Remote, outcomes: &[Outcome]) -> Result<()> {
    for outcome in outcomes.iter().filter(|outcome| outcome.rebuilt.is_some()) {
        let local = work_dir(cfg, &outcome.module).with_extension("state.json");
        fs::create_dir_all(local.parent().unwrap())?;
        fs::write(&local, serde_json::to_vec(&outcome.state)?)?;
        remote.upload(&local, &state_path(&outcome.module), true)?;
    }
    Ok(())
}

fn state_path(module: &Module) -> String {
    format!("integrations/state/{}/hashes.json", module.key)
}

fn work_dir(cfg: &Config, module: &Module) -> PathBuf {
    cfg.paths.data_dir.join("integrations").join(module.key)
}

fn parquet_dir(cfg: &Config, module: &Module) -> PathBuf {
    cfg.paths.parquet_dir.join("integrations").join(module.key)
}

/// Devolve o estado novo e a quantidade de CNPJs.
fn build(
    cfg: &Config,
    agent: &Agent,
    module: &Module,
    source: &Source,
    previous: Option<&State>,
    now: Timestamp,
) -> Result<(State, u64)> {
    let (work, parquet) = (work_dir(cfg, module), parquet_dir(cfg, module));
    fs::create_dir_all(&parquet)?;
    let updated_at = source.modified.unwrap_or(now);
    let mut state = State {
        source_version: source.version.clone(),
        updated_at,
        parquet_glob: None,
        schema_version: module.schema.to_owned(),
        segments: None,
    };
    if module.collection.is_some() {
        let previous = previous.and_then(|state| state.segments.as_deref()).unwrap_or_default();
        let segments = build_segments(cfg, agent, module, source, previous, now)?;
        let count = segments.iter().map(|segment| segment.record_count).sum();
        state.segments = Some(segments);
        return Ok((state, count));
    }

    let dataset = DATASETS.iter().find(|dataset| dataset.key == module.key).unwrap();
    let csvs = module.fetch(agent, source.latest(), &version_dir(&work, &source.version)?)?;
    println!("{}: gerando Parquet", module.key);
    let count = if matches!(dataset.output, Output::Parts(_)) {
        // Monta ao lado e troca no fim: uma falha não deixa o módulo publicado sem os arquivos.
        let (target, partial) = (parquet.join(format!("{}-parts", module.key)), parquet.join("partial"));
        remove_dir(&partial)?;
        let count = payloads::build(cfg, module.key, &dates::iso(updated_at), &partial, &csvs)?;
        ensure!(count > 0, payloads::EMPTY);
        remove_dir(&target)?;
        fs::rename(&partial, &target)?;
        state.parquet_glob = Some(target.join("*.parquet"));
        count
    } else {
        let target = parquet.join(format!("{}.parquet", module.key));
        let count = payloads::build(cfg, module.key, &dates::iso(updated_at), &target, &csvs)?;
        state.parquet_glob = Some(target);
        count
    };
    Ok((state, count as u64))
}

fn build_segments(
    cfg: &Config,
    agent: &Agent,
    module: &Module,
    source: &Source,
    previous: &[Segment],
    now: Timestamp,
) -> Result<Vec<Segment>> {
    let current_year = now.to_zoned(TimeZone::UTC).year();
    let mut segments = Vec::new();
    for segment in module.segments(source, current_year) {
        let unchanged = previous.iter().find(|previous| previous.id == segment.id && previous.source_version == segment.version);
        if let Some(previous) = unchanged.filter(|previous| exists(&previous.parquet_glob)) {
            segments.push(previous.clone());
            continue;
        }
        let dir = parquet_dir(cfg, module).join("segments").join(&segment.id).join(&segment.version);
        let (record_count, updated_at) = match completed(&dir) {
            Some(completed) => completed,
            None => {
                remove_dir(&dir)?;
                fs::create_dir_all(dir.parent().unwrap())?;
                let root = work_dir(cfg, module).join(&segment.id);
                let work = version_dir(&root, &segment.version)?;
                let mut csvs = Vec::new();
                for artifact in &segment.artifacts {
                    csvs.extend(module.fetch(agent, artifact, &work)?);
                }
                println!("{}/{}: gerando Parquet", module.key, segment.id);
                let updated_at = source.modified.filter(|_| segment.is_head).unwrap_or(now);
                let count = payloads::build(cfg, module.key, &dates::iso(updated_at), &dir, &csvs)?;
                // São até 13 anos de CSV: não dá para guardar tudo até o fim.
                remove_dir(&root)?;
                (count as u64, updated_at)
            }
        };
        if record_count > 0 {
            segments.push(Segment {
                id: segment.id,
                source_version: segment.version,
                updated_at,
                parquet_glob: dir.join("*.parquet"),
                record_count,
                replaces_segment_ids: segment.replaces,
            });
        }
    }
    ensure!(!segments.is_empty(), "nenhum segmento tem registros");
    Ok(segments)
}

/// CNPJs e data de um segmento que já ficou pronto em outra execução.
fn completed(dir: &Path) -> Option<(u64, Timestamp)> {
    let marker = fs::read_to_string(dir.join(".complete")).ok()?;
    let (count, updated_at) = marker.split_once('|')?;
    let count = count.parse().ok()?;
    (count == 0 || exists(&dir.join("*.parquet"))).then_some((count, dates::parse(updated_at).ok()?))
}

/// Pasta de trabalho desta versão da fonte. Apaga o que sobrou das outras.
fn version_dir(root: &Path, version: &str) -> Result<PathBuf> {
    let dir = root.join(&version[..16]);
    fs::create_dir_all(&dir)?;
    for entry in fs::read_dir(root)? {
        let path = entry?.path();
        if path.is_dir() && path != dir {
            fs::remove_dir_all(path)?;
        } else if !path.is_dir() {
            fs::remove_file(path)?;
        }
    }
    Ok(dir)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_the_state_of_the_previous_etl() {
        let single = r#"{"sourceVersion":"f2","updatedAt":"2026-12-02T13:12:59+00:00","parquetGlob":"./parquet_data/a/*.parquet",
            "schemaVersion":"1","segments":null,"hashes":{"12345678000199":"x"}}"#;
        let state: State = serde_json::from_str(single).unwrap();
        assert_eq!(state.parquets(), [Path::new("./parquet_data/a/*.parquet")]);

        let segmented = r#"{"sourceVersion":"72","updatedAt":"2026-11-25T01:52:28+00:00","parquetGlob":null,"schemaVersion":"1",
            "segments":[{"id":"2013","sourceVersion":"9d","updatedAt":"2026-08-10T02:42:16.5580375+00:00","parquetGlob":"./p/*.parquet",
            "recordCount":18796,"replacesSegmentIds":["2013-01"],"effectiveReplacesSegmentIds":["2013-01"]}],"hashes":{}}"#;
        let state: State = serde_json::from_str(segmented).unwrap();
        assert_eq!(state.parquets(), [Path::new("./p/*.parquet")]);
        let saved = serde_json::to_string(&state).unwrap();
        assert!(saved.contains(r#""updatedAt":"2026-08-10T02:42:16.5580375+00:00","parquetGlob":"./p/*.parquet""#), "{saved}");
    }
}
