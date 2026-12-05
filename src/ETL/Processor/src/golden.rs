//! Casos inventados em `tests/golden`, um por base: CSVs na codificação da fonte e os registros que o ETL em .NET, usado até
//! dezembro de 2026, publicava para eles (`esperado.ndjson`, em ordem). Só a ordem das obras do CNO e dos sócios é a daqui (a
//! do arquivo da fonte), porque o SQL dele não a definia.
use crate::config::{self, Config};
use crate::{convert, module, payloads, shards, tests::temp_dir};
use std::fs;
use std::path::{Path, PathBuf};

const UPDATED_AT: &str = "2026-12-03T10:20:30.1234567-03:00";

#[test]
fn publishes_the_same_records_as_the_previous_etl() {
    let cfg = config::tests::with(&[]).unwrap();
    let mut keys: Vec<_> =
        fs::read_dir("tests/golden").unwrap().map(|entry| entry.unwrap().file_name().into_string().unwrap()).collect();
    keys.sort();
    assert_eq!(keys.len(), crate::datasets::DATASETS.len() + 1);
    for key in keys {
        let case = Path::new("tests/golden").join(&key);
        let dir = temp_dir(&format!("golden-{key}"));
        run(&cfg, &key, &case, &dir);
        let shards = crate::list_files(&dir.join("shards"), ".ndjson").unwrap();
        let shards: Vec<_> = shards.iter().map(|path| fs::read_to_string(path).unwrap()).collect();
        let expected = fs::read_to_string(case.join("esperado.ndjson")).unwrap();
        // O .NET escrevia os acentos dos módulos como \\u00E7: compara o conteúdo, e não o texto.
        let parse = |lines: Vec<&str>| {
            let mut records: Vec<String> =
                lines.into_iter().map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap().to_string()).collect();
            records.sort_unstable();
            records
        };
        assert_eq!(parse(shards.iter().flat_map(|shard| shard.lines()).collect()), parse(expected.lines().collect()), "{key}");
        fs::remove_dir_all(dir).unwrap();
    }
}

fn run(cfg: &Config, key: &str, case: &Path, dir: &Path) {
    let shard_dir = dir.join("shards");
    if key == "receita" {
        convert::run(cfg, case, &dir.join("parquet")).unwrap();
        shards::export(cfg, &dir.join("parquet"), &shard_dir, None).unwrap();
        return;
    }
    let output = dir.join("parquet");
    let csvs: Vec<PathBuf> = crate::list_files(case, ".csv").unwrap();
    payloads::build(cfg, key, UPDATED_AT, &output, &csvs).unwrap();
    module::export(&if output.is_dir() { output.join("*.parquet") } else { output }, &shard_dir).unwrap();
}
