//! CSVs da Receita -> Parquet por tabela e prefixo de CNPJ.
//!
//! Uma passada no CSV espalha os registros em baldes temporários (LZ4, gravação sequencial); depois cada balde
//! vira os Parquets definitivos dos seus prefixos. A memória depende do tamanho do balde, não do da base.
use crate::config::Config;
use crate::csv::{self, CsvReader, RECEITA};
use crate::spill::{Cursor, Spill, parallel, push_field};
use anyhow::{Context, Result, ensure};
use arrow_array::RecordBatch;
use arrow_array::builder::StringBuilder;
use arrow_schema::{DataType, Field, Schema};
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::WriterProperties;
use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

const BUCKETS: usize = 512;
const ROW_GROUP_SIZE: usize = 122_880;
/// Trecho de CSV lido por vez. Os arquivos da Receita são desiguais: um deles tem 42% dos estabelecimentos.
const CHUNK: u64 = 256 << 20;

pub struct Table {
    pub name: &'static str,
    pattern: &'static str,
    columns: &'static [&'static str],
}

impl Table {
    const fn is_partitioned(&self) -> bool {
        self.columns.len() > 2
    }
}

pub const TABLES: [Table; 10] = [
    Table {
        name: "empresa",
        pattern: "EMPRECSV",
        columns: &[
            "cnpj_basico", "razao_social", "natureza_juridica", "qualificacao_responsavel", "capital_social", "porte_empresa",
            "ente_federativo",
        ],
    },
    Table {
        name: "estabelecimento",
        pattern: "ESTABELE",
        columns: &[
            "cnpj_basico", "cnpj_ordem", "cnpj_dv", "identificador_matriz_filial", "nome_fantasia", "situacao_cadastral",
            "data_situacao_cadastral", "motivo_situacao_cadastral", "nome_cidade_exterior", "codigo_pais",
            "data_inicio_atividade", "cnae_principal", "cnaes_secundarios", "tipo_logradouro", "logradouro", "numero",
            "complemento", "bairro", "cep", "uf", "codigo_municipio", "ddd1", "telefone1", "ddd2", "telefone2", "ddd_fax", "fax",
            "correio_eletronico", "situacao_especial", "data_situacao_especial",
        ],
    },
    Table {
        name: "socio",
        pattern: "SOCIOCSV",
        columns: &[
            "cnpj_basico", "identificador_socio", "nome_socio", "cnpj_cpf_socio", "qualificacao_socio", "data_entrada_sociedade",
            "codigo_pais", "representante_legal", "nome_representante", "qualificacao_representante", "faixa_etaria",
        ],
    },
    Table {
        name: "simples",
        pattern: "SIMPLES",
        columns: &[
            "cnpj_basico", "opcao_simples", "data_opcao_simples", "data_exclusao_simples", "opcao_mei", "data_opcao_mei",
            "data_exclusao_mei",
        ],
    },
    Table { name: "cnae", pattern: "CNAECSV", columns: &["codigo", "descricao"] },
    Table { name: "motivo", pattern: "MOTICSV", columns: &["codigo", "descricao"] },
    Table { name: "municipio", pattern: "MUNICCSV", columns: &["codigo", "descricao"] },
    Table { name: "natureza", pattern: "NATJUCSV", columns: &["codigo", "descricao"] },
    Table { name: "pais", pattern: "PAISCSV", columns: &["codigo", "descricao"] },
    Table { name: "qualificacao", pattern: "QUALSCSV", columns: &["codigo", "descricao"] },
];

pub fn run(cfg: &Config, data_dir: &Path, parquet_dir: &Path) -> Result<()> {
    fs::create_dir_all(parquet_dir)?;
    let inputs = crate::list_files(data_dir, "")?;
    for table in &TABLES {
        let files: Vec<_> =
            inputs.iter().filter(|path| path.file_name().unwrap().to_string_lossy().contains(table.pattern)).collect();
        ensure!(!files.is_empty(), "A Receita não publicou nenhum arquivo *{}*", table.pattern);
        // O nome final só aparece com a tabela completa, então existir significa estar pronta.
        let target = if table.is_partitioned() {
            parquet_dir.join(table.name)
        } else {
            parquet_dir.join(format!("{}.parquet", table.name))
        };
        if target.exists() {
            continue;
        }
        let temp = parquet_dir.join(format!(".{}-tmp", table.name));
        let _ = fs::remove_dir_all(&temp);
        fs::create_dir_all(&temp)?;
        let output = temp.join("output");
        let (start, mut read_time) = (Instant::now(), Default::default());
        let (rows, skipped) = if table.is_partitioned() {
            let mut spill = Spill::create(&temp, BUCKETS)?;
            let counts = match partition(cfg, table, &files, &spill, CHUNK)? {
                Some(counts) => counts,
                None => {
                    // Um corte caiu dentro de um campo: refaz lendo cada arquivo inteiro.
                    spill = Spill::create(&temp, BUCKETS)?;
                    partition(cfg, table, &files, &spill, u64::MAX)?.context("arquivo inteiro não tem corte")?
                }
            };
            read_time = start.elapsed();
            fs::create_dir(&output)?;
            write_partitions(cfg, table, &spill, &output)?;
            counts
        } else {
            write_lookup(table, &files, &output)?
        };
        crate::commit(&output, &target)?;
        fs::remove_dir_all(&temp)?;
        println!(
            "{}: {rows} registros, {skipped} linhas malformadas ignoradas, {:.0?} ({read_time:.0?} lendo o CSV)",
            table.name,
            start.elapsed()
        );
    }
    Ok(())
}

// ---------- CSV -> baldes ----------

fn bucket_of(prefix: &str) -> usize {
    prefix.bytes().fold(0usize, |hash, byte| hash * 37 + usize::from(byte)) % BUCKETS
}

/// Cada trecho tem a sua etiqueta, então a ordem dentro do balde é a da origem mesmo lendo vários ao mesmo tempo.
/// Devolve (registros, linhas malformadas), ou None se um corte caiu no meio de um registro.
fn partition(cfg: &Config, table: &Table, files: &[&PathBuf], spill: &Spill, chunk: u64) -> Result<Option<(u64, u64)>> {
    let mut chunks = Vec::new();
    for path in files {
        let mut file = File::open(path)?;
        let length = file.metadata()?.len();
        chunks.extend(csv::split(&mut file, chunk)?.into_iter().map(|range| (path, length, range)));
    }
    let counts = parallel(cfg.workers(), chunks.len(), |index| {
        let (path, length, range) = &chunks[index];
        let mut file = File::open(path)?;
        file.seek(SeekFrom::Start(range.start))?;
        let mut writer = spill.writer(index, 1);
        let mut reader = CsvReader::new(file.take(range.end - range.start), RECEITA, table.columns.len());
        let (mut rows, mut skipped, mut record) = (0, 0, Vec::new());
        while let Some(row) = reader.next()? {
            record.clear();
            let mut bucket = None;
            for (index, column) in table.columns.iter().enumerate() {
                let mut value = row.get(index).unwrap_or_default();
                let is_key = index == 0 || *column == "cnpj_ordem";
                if is_key && !value.bytes().all(|byte| byte.is_ascii_digit()) {
                    value = value.to_uppercase().into();
                }
                if index == 0 {
                    bucket = value.get(..cfg.shards.prefix_length).map(bucket_of);
                }
                push_field(&mut record, value.as_bytes());
            }
            match bucket {
                Some(bucket) => {
                    writer.push(bucket, 0, &record)?;
                    rows += 1;
                }
                None => skipped += 1,
            }
        }
        writer.finish()?;
        Ok((!reader.truncated || range.end == *length).then_some((rows, skipped + reader.skipped)))
    })?;
    Ok(counts.into_iter().try_fold((0, 0), |total, count| count.map(|count| (total.0 + count.0, total.1 + count.1))))
}

// ---------- baldes -> Parquet ----------

fn write_partitions(cfg: &Config, table: &Table, spill: &Spill, output: &Path) -> Result<()> {
    parallel(cfg.workers(), BUCKETS, |bucket| {
        let blocks = spill.take(bucket)?;
        let records = blocks.records(blocks.tags.values().flatten())?;
        drop(blocks);
        write_bucket(cfg, table, &records, output).with_context(|| format!("{} balde {bucket}", table.name))
    })?;
    Ok(())
}

fn write_bucket(cfg: &Config, table: &Table, records: &[u8], output: &Path) -> Result<()> {
    // Deslocamento de cada registro, por prefixo, na ordem da origem.
    let mut prefixes: BTreeMap<&str, Vec<usize>> = BTreeMap::new();
    let mut position = 0;
    while position < records.len() {
        let start = position;
        let mut cursor = Cursor { records, position };
        let prefix = &cursor.field()[..cfg.shards.prefix_length];
        (1..table.columns.len()).for_each(|_| _ = cursor.field());
        position = cursor.position;
        prefixes.entry(prefix).or_default().push(start);
    }

    for (prefix, rows) in prefixes {
        let dir = output.join(format!("cnpj_prefix={prefix}"));
        fs::create_dir(&dir)?;
        let mut writer = parquet_writer(table, &dir.join("data.parquet"))?;
        for rows in rows.chunks(ROW_GROUP_SIZE) {
            let mut columns: Vec<StringBuilder> = table.columns.iter().map(|_| StringBuilder::new()).collect();
            for &position in rows {
                let mut cursor = Cursor { records, position };
                for column in &mut columns {
                    column.append_option(Some(cursor.field()).filter(|value| !value.is_empty()));
                }
            }
            writer.write(&batch(table, columns)?)?;
            writer.flush()?;
        }
        writer.close()?;
    }
    Ok(())
}

fn write_lookup(table: &Table, files: &[&PathBuf], output: &Path) -> Result<(u64, u64)> {
    let mut columns: Vec<StringBuilder> = table.columns.iter().map(|_| StringBuilder::new()).collect();
    let (mut rows, mut skipped) = (0, 0);
    for path in files {
        let mut reader = CsvReader::new(File::open(path)?, RECEITA, table.columns.len());
        while let Some(row) = reader.next()? {
            columns.iter_mut().enumerate().for_each(|(index, column)| column.append_option(row.get(index)));
            rows += 1;
        }
        skipped += reader.skipped;
    }
    let mut writer = parquet_writer(table, output)?;
    writer.write(&batch(table, columns)?)?;
    writer.close()?;
    Ok((rows, skipped))
}

fn parquet_writer(table: &Table, path: &Path) -> Result<ArrowWriter<File>> {
    let properties = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::try_new(3)?))
        .set_max_row_group_size(ROW_GROUP_SIZE)
        .build();
    Ok(ArrowWriter::try_new(File::create(path)?, schema(table), Some(properties))?)
}

fn schema(table: &Table) -> Arc<Schema> {
    let fields: Vec<Field> = table.columns.iter().map(|name| Field::new(*name, DataType::Utf8, true)).collect();
    Arc::new(Schema::new(fields))
}

fn batch(table: &Table, columns: Vec<StringBuilder>) -> Result<RecordBatch> {
    let columns = columns.into_iter().map(|mut column| Arc::new(column.finish()) as _).collect();
    Ok(RecordBatch::try_new(schema(table), columns)?)
}
