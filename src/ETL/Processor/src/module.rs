//! Shards de um módulo (cno, rntrc, portal...) a partir do Parquet com cnpj_prefix, cnpj e payload_json.
use crate::shard_writer::ShardWriter;
use crate::table;
use anyhow::{Context, Result};
use std::collections::HashMap;
use std::fs;
use std::io::Write;
use std::path::Path;

const COLUMNS: [&str; 3] = ["cnpj_prefix", "cnpj", "payload_json"];

/// `parquet` pode ser um arquivo ou `diretório/*.parquet`.
pub fn export(parquet: &Path, shard_dir: &Path) -> Result<()> {
    fs::create_dir_all(shard_dir)?;
    let files = crate::parquet_files(parquet)?;

    let mut writers: HashMap<String, ShardWriter> = HashMap::new();
    let mut current = String::new();
    for file in files {
        for batch in table::read(&file, &COLUMNS, 1024)? {
            let batch = batch?;
            let [prefixes, cnpjs, payloads] = COLUMNS.map(|name| table::column(&batch, name));
            let (prefixes, cnpjs, payloads) = (prefixes?, cnpjs?, payloads?);
            for row in 0..batch.num_rows() {
                let (Some(prefix), Some(cnpj), Some(payload)) = (
                    table::optional(prefixes, row).filter(|prefix| !prefix.is_empty()),
                    table::optional(cnpjs, row),
                    table::optional(payloads, row),
                ) else {
                    continue;
                };

                if !writers.contains_key(prefix) {
                    writers.insert(prefix.to_owned(), ShardWriter::create(shard_dir, prefix, None)?);
                }
                // Cada Parquet está em ordem de CNPJ: quando o prefixo muda, o anterior não volta neste arquivo.
                if current != prefix {
                    writers.get_mut(&current).map_or(Ok(()), ShardWriter::flush)?;
                    current = prefix.to_owned();
                }
                writers
                    .get_mut(prefix)
                    .unwrap()
                    .record(cnpj, |output| with_cnpj(cnpj, payload, output))
                    .with_context(|| format!("payload do CNPJ {cnpj}"))?;
            }
        }
    }

    for writer in writers.into_values() {
        writer.finish()?;
    }
    Ok(())
}

/// Acrescenta `cnpj` ao fim do objeto JSON.
fn with_cnpj(cnpj: &str, payload: &str, output: &mut Vec<u8>) -> Result<()> {
    let fields = payload.strip_suffix('}').filter(|fields| fields.len() > 1 && fields.starts_with('{'));
    Ok(write!(output, "{},\"cnpj\":\"{cnpj}\"}}", fields.context("payload não é um objeto JSON")?)?)
}
