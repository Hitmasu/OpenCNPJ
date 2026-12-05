//! CSVs de um módulo -> Parquet com um JSON por CNPJ, conforme a declaração em `datasets.rs`.
//!
//! 1. Cada registro vira JSON e vai para um arquivo temporário escolhido pelo CNPJ, sem juntar nada em memória.
//! 2. Cada arquivo é ordenado em memória e gravado, agrupando os registros do CNPJ.
use crate::config::Config;
use crate::csv::{CsvReader, Record};
use crate::datasets::{DATASETS, Dataset, Event, Links, Output, Rows};
use crate::shards::escape;
use crate::spill::{Cursor, Spill, parallel, push_field};
use crate::table;
use anyhow::{Context, Result, ensure};
use arrow_array::{ArrayRef, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use md5::{Digest, Md5};
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_writer::ArrowWriterOptions;
use parquet::schema::parser::parse_message_type;
use parquet::schema::types::SchemaDescriptor;
use std::collections::{HashMap, HashSet};
use std::fs::{self, File};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::path::{Path, PathBuf};
use std::sync::Arc;

type Cnpj = [u8; 14];

/// Divisão da saída `Output::Parts`, igual à do .NET: um arquivo por (balde do CNPJ, balde do registro).
const CNPJ_PARTS: usize = 64;
const RECORD_PARTS: usize = 32;
/// Na saída em um Parquet só, os baldes seguem a ordem do CNPJ.
const ORDERED_BUCKETS: usize = 100;
const BATCH_ROWS: usize = 100_000;
const BATCH_BYTES: usize = 64 << 20;
pub const EMPTY: &str = "a fonte não tem nenhum CNPJ";

/// `updated_at` entra no JSON como veio. Devolve quantos CNPJs foram gravados.
pub fn build(cfg: &Config, key: &str, updated_at: &str, output: &Path, csvs: &[PathBuf]) -> Result<usize> {
    let dataset = DATASETS.iter().find(|dataset| dataset.key == key).with_context(|| format!("Módulo desconhecido: {key}"))?;
    let batches = split_batches(dataset, csvs)?;
    let staging = PathBuf::from(format!("{}.staging", output.display()));
    let _ = fs::remove_dir_all(&staging);
    let parts = matches!(dataset.output, Output::Parts(_));
    let spill = Spill::create(&staging, if parts { CNPJ_PARTS } else { ORDERED_BUCKETS })?;

    let outer = cfg.workers().min(batches.len());
    parallel(outer, batches.len(), |batch| {
        let files = &batches[batch];
        let links = dataset.links.as_ref().map(|links| load_links(dataset, links, files)).transpose()?.unwrap_or_default();
        let lookups = load_lookups(dataset, files)?;
        parallel((cfg.workers() / outer).max(1), dataset.events.len(), |index| {
            let event = &dataset.events[index];
            let tag = batch * dataset.events.len() + index;
            write_events(dataset, event, &files[event.table], &links, &lookups, &spill, tag)
                .with_context(|| files[event.table].display().to_string())
        })
    })?;

    let target = Target { updated_at, prefix_length: cfg.shards.prefix_length };
    let count = if parts {
        fs::create_dir(output).with_context(|| output.display().to_string())?;
        let counts = parallel(cfg.workers(), CNPJ_PARTS, |bucket| write_parts(dataset, &target, &spill, bucket, output))?;
        let count = counts.into_iter().sum();
        crate::sync(output);
        fs::write(output.join(".complete"), format!("{count}|{updated_at}"))?;
        count
    } else {
        let partial = staging.join("output");
        let count = write_single(cfg, dataset, &target, &spill, &partial)?;
        // Antes da troca: o Parquet atual continua valendo se a fonte vier vazia.
        ensure!(count > 0, EMPTY);
        crate::commit(&partial, output)?;
        count
    };
    fs::remove_dir_all(staging)?;
    Ok(count)
}

/// Um lote por conjunto de arquivos do mesmo diretório: o i-ésimo de cada sufixo. Os vínculos só valem dentro do lote.
fn split_batches(dataset: &Dataset, csvs: &[PathBuf]) -> Result<Vec<Vec<PathBuf>>> {
    let mut csvs = csvs.to_vec();
    csvs.sort();
    let mut batches = Vec::new();
    for files in csvs.chunk_by(|a, b| a.parent() == b.parent()) {
        let tables: Vec<Vec<&PathBuf>> = dataset
            .tables
            .iter()
            .map(|(suffix, _)| {
                let suffix = suffix.to_lowercase();
                files.iter().filter(|file| file.to_string_lossy().to_lowercase().ends_with(&suffix)).collect()
            })
            .collect();
        ensure!(
            !tables[0].is_empty() && tables.iter().all(|files| files.len() == tables[0].len()),
            "{}: faltam CSVs obrigatórios em {:?}",
            dataset.key,
            files[0].parent()
        );
        batches.extend((0..tables[0].len()).map(|index| tables.iter().map(|files| files[index].clone()).collect()));
    }
    ensure!(!batches.is_empty(), "{}: nenhum CSV informado", dataset.key);
    Ok(batches)
}

// ---------- leitura ----------

struct Table {
    reader: CsvReader<File>,
    columns: Vec<&'static str>,
    optional: bool,
}

impl Table {
    fn open(dataset: &Dataset, table: usize, path: &Path) -> Result<Self> {
        let declared = dataset.tables[table].1;
        let mut columns: Vec<&str> = declared.split_whitespace().map(|name| name.trim_start_matches('?')).collect();
        let mut reader = CsvReader::new(File::open(path)?, dataset.format, columns.len());
        let header = reader.skip_header()?;
        let missing = declared.split_whitespace().position(|name| name.starts_with('?'));
        if let (Some(index), true) = (missing, header + 1 == columns.len()) {
            columns.remove(index);
        }
        ensure!(header == columns.len(), "{}: {header} colunas, esperadas {}", path.display(), columns.len());
        reader.columns = columns.len();
        Ok(Self { reader, columns, optional: missing.is_some() })
    }

    fn column(&self, name: &str) -> Option<usize> {
        let column = self.columns.iter().position(|column| *column == name);
        assert!(column.is_some() || self.optional, "coluna {name} não declarada");
        column
    }
}

/// Só letras e números, em maiúsculas. None se não for um CNPJ de 14 posições.
fn clean_cnpj(value: &str) -> Option<Cnpj> {
    let (mut cnpj, mut length) = ([0; 14], 0);
    for byte in value.bytes().filter(u8::is_ascii_alphanumeric) {
        *cnpj.get_mut(length)? = byte.to_ascii_uppercase();
        length += 1;
    }
    (length == 14 && cnpj[12..].iter().all(u8::is_ascii_digit)).then_some(cnpj)
}

// ---------- vínculos ----------

/// Chave, CNPJ e papel, em ordem de chave. A chave fica como hash de 64 bits para caber em memória: com 3 milhões de
/// chaves de cada lado, a chance de duas diferentes coincidirem em uma execução é de 1 em 2 milhões.
type Link = (u64, Cnpj, &'static str);

/// Chave com alguma coluna vazia não casa com nada.
fn link_key(row: &Record, columns: &[usize]) -> Option<u64> {
    let mut hasher = DefaultHasher::new();
    columns.iter().try_for_each(|&column| row.get(column).map(|value| value.hash(&mut hasher)))?;
    Some(hasher.finish())
}

fn key_columns(table: &Table, links: &Links) -> Vec<usize> {
    links.key.split_whitespace().filter_map(|name| table.column(name)).collect()
}

fn load_links(dataset: &Dataset, links: &Links, files: &[PathBuf]) -> Result<Vec<Link>> {
    let mut found: Vec<Link> = Vec::new();
    for owners in links.owners.chunk_by(|a, b| a.0 == b.0) {
        let mut table = Table::open(dataset, owners[0].0, &files[owners[0].0])?;
        let key = key_columns(&table, links);
        let owners: Vec<_> = owners.iter().filter_map(|(_, name, role)| Some((table.column(name)?, *role))).collect();
        while let Some(row) = table.reader.next()? {
            let Some(key) = link_key(&row, &key) else { continue };
            found.extend(owners.iter().filter_map(|&(column, role)| Some((key, clean_cnpj(&row.get(column)?)?, role))));
        }
    }
    found.sort_unstable();
    if links.distinct {
        found.dedup();
    }
    Ok(found)
}

// ---------- tabelas auxiliares ----------

/// Linhas de cada código, já na ordem de saída.
struct LookupTable {
    columns: Vec<&'static str>,
    rows: HashMap<String, Vec<Vec<String>>>,
}

fn load_lookups(dataset: &Dataset, files: &[PathBuf]) -> Result<HashMap<&'static str, LookupTable>> {
    let mut lookups = HashMap::new();
    for lookup in dataset.lookups {
        let mut rows: HashMap<String, Vec<(String, Vec<String>)>> = HashMap::new();
        let columns = match lookup.rows {
            Rows::Codes(codes) => {
                rows.extend(codes.iter().map(|(code, text)| (code.to_string(), vec![(String::new(), vec![text.to_string()])])));
                vec!["descricao"]
            }
            Rows::Csv { table, key, order } => {
                let mut table = Table::open(dataset, table, &files[table])?;
                let (key, order) = (table.column(key).unwrap(), SortKey::parse(&table, order));
                while let Some(row) = table.reader.next()? {
                    let Some(code) = row.get(key) else { continue };
                    let mut sort = String::new();
                    order.write(&row, "", false, &mut sort);
                    let values = (0..table.columns.len()).map(|column| row.get(column).unwrap_or_default().into_owned());
                    rows.entry(code.into_owned()).or_default().push((sort, values.collect()));
                }
                table.columns
            }
        };
        rows.values_mut().for_each(|rows| rows.sort());
        let rows = rows.into_iter().map(|(code, rows)| (code, rows.into_iter().map(|(_, row)| row).collect())).collect();
        lookups.insert(lookup.name, LookupTable { columns, rows });
    }
    Ok(lookups)
}

// ---------- registro -> JSON ----------

enum Value<'a> {
    Text(String),
    Column(usize),
    Role,
    Flag(usize),
    Lookup(usize, &'a LookupTable, usize),
    List(usize, &'a LookupTable, Vec<usize>),
}

/// `fields` compilado para um arquivo: trechos fixos do JSON intercalados com os valores.
struct Template<'a>(Vec<Value<'a>>);

impl<'a> Template<'a> {
    fn parse(table: &Table, lookups: &'a HashMap<&'static str, LookupTable>, spec: &str) -> Self {
        let (mut values, mut text, mut first) = (Vec::new(), String::from("{"), true);
        for token in spec.split_whitespace() {
            if token == "}" {
                text.push('}');
                first = false;
                continue;
            }
            let (name, source) = token.split_once('=').unwrap_or((token, token));
            let (column, rest) = source.trim_start_matches(['?', '[']).split_once('>').unwrap_or((source, ""));
            let column = match source {
                "{" | "@" => None,
                _ if source.starts_with('\'') => None,
                _ => match table.column(column.trim_start_matches('?')) {
                    None => continue,
                    column => column,
                },
            };
            let lookup = || {
                let (name, fields) = rest.trim_end_matches(']').split_once('.').expect("tabela.campo");
                let lookup = &lookups[name];
                let index = |field| lookup.columns.iter().position(|column| *column == field).expect("campo da tabela auxiliar");
                (lookup, fields.split(',').map(index).collect::<Vec<_>>())
            };
            if !first {
                text.push(',');
            }
            first = source == "{";
            text += &format!("\"{name}\":");
            let (quoted, value) = match (source.as_bytes()[0], column) {
                (b'{', _) => {
                    text.push('{');
                    continue;
                }
                (b'\'', _) => {
                    text += &source.replace('\'', "\"");
                    continue;
                }
                (b'@', _) => (true, Value::Role),
                (b'?', Some(column)) => (false, Value::Flag(column)),
                (b'[', Some(column)) => {
                    let (lookup, fields) = lookup();
                    (false, Value::List(column, lookup, fields))
                }
                (_, Some(column)) if !rest.is_empty() => {
                    let (lookup, fields) = lookup();
                    (true, Value::Lookup(column, lookup, fields[0]))
                }
                (_, Some(column)) => (true, Value::Column(column)),
                _ => unreachable!(),
            };
            let quote = if quoted { "\"" } else { "" };
            values.push(Value::Text(std::mem::take(&mut text) + quote));
            values.push(value);
            text += quote;
        }
        values.push(Value::Text(text + "}"));
        Self(values)
    }

    fn write(&self, row: &Record, role: &str, json: &mut Vec<u8>) {
        for value in &self.0 {
            match value {
                Value::Text(text) => json.extend_from_slice(text.as_bytes()),
                Value::Column(column) => escape(json, &row.get(*column).unwrap_or_default()),
                Value::Role => json.extend_from_slice(role.as_bytes()),
                Value::Flag(column) => {
                    let value = row.get(*column).unwrap_or_default().to_lowercase();
                    let flag = matches!(value.as_str(), "sim" | "s" | "true" | "1");
                    json.extend_from_slice(if flag { b"true" } else { b"false" });
                }
                Value::Lookup(column, lookup, field) => {
                    let rows = row.get(*column).and_then(|code| lookup.rows.get(&*code));
                    escape(json, rows.map_or("", |rows| &rows[0][*field]));
                }
                Value::List(column, lookup, fields) => {
                    json.push(b'[');
                    for (index, item) in
                        row.get(*column).and_then(|code| lookup.rows.get(&*code)).into_iter().flatten().enumerate()
                    {
                        for (position, &field) in fields.iter().enumerate() {
                            let before = match (index, position) {
                                (0, 0) => "{",
                                (_, 0) => ",{",
                                _ => ",",
                            };
                            json.extend_from_slice(format!("{before}\"{}\":\"", lookup.columns[field]).as_bytes());
                            escape(json, &item[field]);
                            json.push(b'"');
                        }
                        json.push(b'}');
                    }
                    json.push(b']');
                }
            }
        }
    }
}

enum SortPart {
    Text(String),
    Column(usize),
    Role,
}

struct SortKey(Vec<SortPart>);

impl SortKey {
    fn parse(table: &Table, spec: &str) -> Self {
        let part = |token: &str| match token {
            "@" => SortPart::Role,
            _ if token.starts_with('\'') => SortPart::Text(token.trim_matches('\'').to_owned()),
            _ => SortPart::Column(table.column(token).expect("coluna de ordenação")),
        };
        Self(spec.split_whitespace().map(part).collect())
    }

    /// Com `joined`, o texto que o .NET usa para ordenar e dividir (`0|chave|papel`, vazio para NULL).
    /// Sem, colunas em sequência com os NULL por último.
    fn write(&self, row: &Record, role: &str, joined: bool, output: &mut String) {
        let (separator, null) = if joined { ("|", "") } else { ("\0", "\u{10FFFF}") };
        for (index, part) in self.0.iter().enumerate() {
            if index > 0 {
                output.push_str(separator);
            }
            match part {
                SortPart::Text(text) => output.push_str(text),
                SortPart::Column(column) => output.push_str(&row.get(*column).unwrap_or(null.into())),
                SortPart::Role => output.push_str(role),
            }
        }
    }
}

fn write_events(
    dataset: &Dataset,
    event: &Event,
    path: &Path,
    links: &[Link],
    lookups: &HashMap<&'static str, LookupTable>,
    spill: &Spill,
    tag: usize,
) -> Result<()> {
    let mut table = Table::open(dataset, event.table, path)?;
    let template = Template::parse(&table, lookups, event.fields);
    let sort_key = SortKey::parse(&table, event.sort);
    let direct: Vec<_> = event.owners.iter().filter_map(|(name, role)| Some((table.column(name)?, *role))).collect();
    let key = dataset.links.as_ref().filter(|_| direct.is_empty()).map(|links| key_columns(&table, links));
    let parts = matches!(dataset.output, Output::Parts(_));
    // Em partes, a etiqueta é o balde do registro e a ordem final é total. Nos demais, ela preserva a ordem da origem.
    let mut writer = if parts { spill.writer(0, RECORD_PARTS) } else { spill.writer(tag, 1) };

    let (mut owners, mut record, mut json, mut sort) = (Vec::new(), Vec::new(), Vec::new(), String::new());
    while let Some(row) = table.reader.next()? {
        owners.clear();
        owners.extend(direct.iter().filter_map(|&(column, role)| Some((clean_cnpj(&row.get(column)?)?, role))));
        if let Some(key) = key.as_ref().and_then(|columns| link_key(&row, columns)) {
            let start = links.partition_point(|link| link.0 < key);
            owners.extend(links[start..].iter().take_while(|link| link.0 == key).map(|&(_, cnpj, role)| (cnpj, role)));
        }
        for &(cnpj, role) in &owners {
            json.clear();
            sort.clear();
            record.clear();
            template.write(&row, role, &mut json);
            sort_key.write(&row, role, parts, &mut sort);
            push_field(&mut record, &cnpj);
            push_field(&mut record, sort.as_bytes());
            push_field(&mut record, &json);
            if parts {
                let bucket = duckdb_hash(&cnpj) % CNPJ_PARTS as u64;
                let part = combine_hash(duckdb_hash(sort.as_bytes()), duckdb_hash(&json)) % RECORD_PARTS as u64;
                writer.push(bucket as usize, part as usize, &record)?;
            } else {
                writer.push(ordered_bucket(&cnpj), 0, &record)?;
            }
        }
    }
    writer.finish()
}

/// Cresce junto com o CNPJ. Letras vêm depois dos números e caem no último balde da sua posição.
fn ordered_bucket(cnpj: &Cnpj) -> usize {
    let digit = |byte: u8| usize::from(byte - b'0').min(9);
    if cnpj[0] > b'9' { ORDERED_BUCKETS - 1 } else { digit(cnpj[0]) * 10 + digit(cnpj[1]) }
}

// ---------- hash() do DuckDB 1.3 ----------

const HASH_FACTOR: u64 = 0xd6e8feb86659fd93;

/// `hash(texto)`. Decide em que arquivo cada registro de `Output::Parts` fica, e precisa continuar igual ao que já foi
/// publicado: um segmento refeito com outra divisão mudaria de arquivo todos os registros.
fn duckdb_hash(text: &[u8]) -> u64 {
    let mut hash = 0xe17a1465 ^ (text.len() as u64).wrapping_mul(0xc6a4a7935bd1e995);
    for block in text.chunks(8) {
        let mut bytes = [0; 8];
        bytes[..block.len()].copy_from_slice(block);
        hash = (hash ^ u64::from_le_bytes(bytes)).wrapping_mul(HASH_FACTOR);
    }
    for _ in 0..2 {
        hash = (hash ^ (hash >> 32)).wrapping_mul(HASH_FACTOR);
    }
    hash ^ (hash >> 32)
}

/// `hash(a, b)` a partir de `hash(a)` e `hash(b)`.
fn combine_hash(first: u64, second: u64) -> u64 {
    (first ^ (first >> 32)).wrapping_mul(HASH_FACTOR) ^ second
}

// ---------- baldes -> Parquet ----------

struct Target<'a> {
    updated_at: &'a str,
    prefix_length: usize,
}

/// Uma linha por CNPJ, em ordem de CNPJ e, dentro dele, de `sort`.
fn payloads(dataset: &Dataset, target: &Target, records: &[u8]) -> Result<Vec<(Cnpj, String)>> {
    let mut rows = Vec::new();
    let mut cursor = Cursor { records, position: 0 };
    while cursor.position < records.len() {
        rows.push((cursor.field(), cursor.field(), cursor.field()));
    }
    match dataset.output {
        Output::Parts(_) => rows.sort_unstable(),
        _ => rows.sort_by_key(|&(cnpj, sort, _)| (cnpj, sort)),
    }
    rows.chunk_by(|a, b| a.0 == b.0)
        .map(|rows| {
            let mut json = format!("{{\"updated_at\":\"{}\",", target.updated_at);
            match dataset.output {
                Output::Parts(collection) | Output::List(collection) => {
                    json.reserve(rows.iter().map(|row| row.2.len() + 1).sum::<usize>() + collection.len() + 8);
                    json += &format!("\"{collection}\":[");
                    for (index, row) in rows.iter().enumerate() {
                        json += if index > 0 { "," } else { "" };
                        json += row.2;
                    }
                    json += "]}";
                }
                Output::Single { unique } => {
                    ensure!(!unique || rows.len() == 1, "{}: CNPJ {} em mais de uma linha", dataset.key, rows[0].0);
                    json += &rows[0].2[1..];
                }
            }
            Ok((rows[0].0.as_bytes().try_into()?, json))
        })
        .collect()
}

fn write_parts(dataset: &Dataset, target: &Target, spill: &Spill, bucket: usize, output: &Path) -> Result<usize> {
    let blocks = spill.take(bucket)?;
    let mut cnpjs = HashSet::new();
    for (part, ranges) in &blocks.tags {
        let rows = payloads(dataset, target, &blocks.records(ranges)?)?;
        cnpjs.extend(rows.iter().map(|(cnpj, _)| *cnpj));
        let mut writer = PayloadWriter::create(&output.join(format!("part-{bucket:03}-{part:02}.parquet")))?;
        writer.write(&batches(target, rows)?)?;
        writer.close()?;
    }
    Ok(cnpjs.len())
}

fn write_single(cfg: &Config, dataset: &Dataset, target: &Target, spill: &Spill, output: &Path) -> Result<usize> {
    let mut writer = PayloadWriter::create(output)?;
    let mut count = 0;
    for start in (0..ORDERED_BUCKETS).step_by(cfg.workers()) {
        let buckets = cfg.workers().min(ORDERED_BUCKETS - start);
        let batches = parallel(buckets, buckets, |index| {
            let blocks = spill.take(start + index)?;
            let records = blocks.records(blocks.tags.values().flatten())?;
            drop(blocks);
            batches(target, payloads(dataset, target, &records)?)
        })?;
        for batches in batches {
            count += batches.iter().map(RecordBatch::num_rows).sum::<usize>();
            writer.write(&batches)?;
        }
    }
    writer.close()?;
    Ok(count)
}

const COLUMNS: [&str; 6] = ["cnpj", "cnpj_prefix", "payload_json", "content_hash", "source_updated_at", "module_updated_at"];

fn schema() -> Arc<Schema> {
    Arc::new(Schema::new(COLUMNS.map(|name| Field::new(name, DataType::Utf8, true)).to_vec()))
}

fn batches(target: &Target, rows: Vec<(Cnpj, String)>) -> Result<Vec<RecordBatch>> {
    let schema = schema();
    let mut batches = Vec::new();
    let mut rows = rows.into_iter().peekable();
    while rows.peek().is_some() {
        let (mut cnpjs, mut payloads, mut bytes) = (Vec::new(), Vec::new(), 0);
        while let Some((cnpj, payload)) = rows.next_if(|_| bytes < BATCH_BYTES && cnpjs.len() < BATCH_ROWS) {
            bytes += payload.len();
            cnpjs.push(String::from_utf8(cnpj.to_vec())?);
            payloads.push(payload);
        }
        let hashes = payloads.iter().map(|payload| Some(format!("{:x}", Md5::digest(payload))));
        let updated_at: ArrayRef = Arc::new(StringArray::from_iter_values(cnpjs.iter().map(|_| target.updated_at)));
        batches.push(RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from_iter_values(&cnpjs)),
                Arc::new(StringArray::from_iter_values(cnpjs.iter().map(|cnpj| &cnpj[..target.prefix_length]))),
                Arc::new(StringArray::from_iter_values(&payloads)),
                Arc::new(hashes.collect::<StringArray>()),
                updated_at.clone(),
                updated_at,
            ],
        )?);
    }
    Ok(batches)
}

struct PayloadWriter(ArrowWriter<File>);

impl PayloadWriter {
    /// `payload_json` sai com o tipo lógico JSON: é ele que faz o BigQuery criar a coluna como JSON.
    fn create(path: &Path) -> Result<Self> {
        let columns =
            COLUMNS.map(|name| format!("OPTIONAL BYTE_ARRAY {name} ({});", if name == "payload_json" { "JSON" } else { "UTF8" }));
        let message = parse_message_type(&format!("message schema {{ {} }}", columns.concat()))?;
        let options = ArrowWriterOptions::new()
            .with_properties(table::writer_properties()?)
            .with_skip_arrow_metadata(true)
            .with_parquet_schema(SchemaDescriptor::new(Arc::new(message)));
        Ok(Self(ArrowWriter::try_new_with_options(File::create(path)?, schema(), options)?))
    }

    fn write(&mut self, batches: &[RecordBatch]) -> Result<()> {
        for batch in batches {
            self.0.write(batch)?;
            if self.0.in_progress_size() >= BATCH_BYTES {
                self.0.flush()?;
            }
        }
        Ok(())
    }

    fn close(self) -> Result<()> {
        self.0.close()?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn build_one(key: &str, csvs: &[(&str, &str)]) -> Result<Vec<String>> {
        let dir = crate::tests::temp_dir(&format!("payloads-{key}"));
        let files: Vec<PathBuf> = csvs.iter().map(|(name, _)| dir.join(name)).collect();
        for (file, (_, text)) in files.iter().zip(csvs) {
            fs::write(file, text.replace('|', ";"))?;
        }
        let output = dir.join("out");
        let cfg = crate::config::tests::with(&[])?;
        build(&cfg, key, "T", &output, &files)?;
        let parquets = if output.is_dir() { crate::list_files(&output, ".parquet")? } else { vec![output] };
        let mut payloads = Vec::new();
        for parquet in parquets {
            for batch in crate::table::read(&parquet, &["cnpj", "payload_json"], 0)? {
                let batch = batch?;
                let [cnpj, payload] = ["cnpj", "payload_json"].map(|name| crate::table::column(&batch, name).unwrap());
                payloads.extend((0..batch.num_rows()).map(|row| format!("{} {}", cnpj.value(row), payload.value(row))));
            }
        }
        fs::remove_dir_all(dir)?;
        payloads.sort();
        Ok(payloads)
    }

    #[test]
    fn hashes_like_duckdb() {
        let abc = duckdb_hash(b"abc");
        for (text, hash, with_abc) in [
            ("", 5104928228550385088, 14575178448854194571),
            ("a", 12561829011207016135, 968935843042401815),
            ("abcdefgh", 10586210142991718607, 13439991509656915246),
            ("12345678000199", 13899343076426415494, 12118671962898501360),
            ("ação é longa demais para caber", 9192172911518587657, 14278038862157010798),
        ] {
            assert_eq!(duckdb_hash(text.as_bytes()), hash, "{text}");
            assert_eq!(combine_hash(hash, abc), with_abc, "{text}");
        }
    }

    #[test]
    fn links_by_key_ignoring_nulls_and_repeated_owners() {
        let rows = build_one(
            "convenios",
            &[
                ("1_Convenios.csv", &format!("{}\n", ["h"; 27].join("|"))),
                ("1_Convenios_OrdensBancarias.csv", "h|h|h|h|h\n1|o|d|b2|9\n1|o|d|b1|9\n|o|d|b3|9\n2|o|d|b4|9\n"),
            ],
        );
        assert!(rows.unwrap().is_empty());

        let convenio = |number: &str, cnpj: &str| {
            let mut row = [""; 27];
            (row[0], row[14]) = (number, cnpj);
            row.join("|") + "\n"
        };
        let convenios = [
            ["h"; 27].join("|") + "\n",
            convenio("1", "12.abc.678/0001-99"),
            convenio("1", "12ABC678000199"),
            convenio("", "12ABC678000199"),
        ];
        let rows = build_one(
            "convenios",
            &[
                ("1_Convenios.csv", &convenios.concat()),
                ("1_Convenios_OrdensBancarias.csv", "h|h|h|h|h\n1|o|d|b2|9\n|o|d|b3|9\n2|o|d|b4|9\n"),
            ],
        );
        let text = rows.unwrap().concat();
        assert_eq!(text.matches("\"tipo_registro\":\"convenio\"").count(), 3);
        assert_eq!(text.matches("\"tipo_registro\":\"ordem_bancaria\"").count(), 1);
        assert!(text.contains("\"numero_ordem_bancaria\":\"b2\""));
    }

    #[test]
    fn nests_child_rows_and_sorts_nulls_last() {
        let rows = build_one(
            "acordos_leniencia",
            &[
                (
                    "1_Acordos.csv",
                    "h|h|h|h|h|h|h|h|h|h|h\n|12345678000199|A|||||||\"x \"\"y\"\"\"|\n7|12345678000199|B||||||||\n",
                ),
                ("1_Efeitos.csv", "h|h|h\n7|b|\n7|a|2\n7||z\n"),
            ],
        );
        let rows = rows.unwrap();
        assert_eq!(rows.len(), 1);
        let (first, second) = rows[0].split_once("},{\"id\":\"\"").unwrap();
        assert!(
            first.starts_with("12345678000199 {\"updated_at\":\"T\",\"acordos\":[{\"id\":\"7\",\"razao_social_receita\":\"B\""),
            "{first}"
        );
        assert!(first.ends_with(
            "\"efeitos\":[{\"efeito\":\"a\",\"complemento\":\"2\"},{\"efeito\":\"b\",\"complemento\":\"\"},{\"efeito\":\"\",\"complemento\":\"z\"}]"
        ), "{first}");
        assert!(second.contains("\"termos\":\"x \\\"y\\\"\"") && second.ends_with("\"efeitos\":[]}]}"), "{second}");
    }

    #[test]
    fn refuses_malformed_portal_csv() {
        assert!(build_one("cepim", &[("1_CEPIM.csv", "h|h|h|h|h\n12345678000199|a\n")]).is_err());
    }
}
