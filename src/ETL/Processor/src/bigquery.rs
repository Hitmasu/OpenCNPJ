//! Parquets colunares do BigQuery. Os campos saem do mesmo JSON que é publicado na Web, convertidos para o tipo da tabela.
use crate::config::Config;
use crate::shards::Exporter;
use crate::spill::parallel;
use crate::table;
use anyhow::{Context, Result, ensure};
use arrow_array::builder::{ArrayBuilder, BooleanBuilder, Date32Builder, Decimal128Builder, StringBuilder};
use arrow_array::cast::AsArray;
use arrow_array::types::{Date32Type, Decimal128Type};
use arrow_array::{ArrayRef, ListArray, RecordBatch, RecordBatchReader, StringArray, StructArray};
use arrow_buffer::{NullBufferBuilder, OffsetBuffer};
use arrow_cast::parse::{Parser, parse_decimal};
use arrow_schema::{DataType, Field, FieldRef, Fields, Schema};
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::arrow_writer::ArrowWriterOptions;
use serde::de::{DeserializeSeed, Deserializer, IgnoredAny, MapAccess, SeqAccess, Visitor};
use std::collections::BTreeMap;
use std::fmt;
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// Colunas depois de `cnpj` e `cnpj_prefix`, com os nomes do JSON. Sem tipo é texto; em `filled`, o null do JSON
/// vira texto vazio.
const RECEITA: &str = "razao_social nome_fantasia situacao_cadastral:filled data_situacao_cadastral:date matriz_filial:filled \
    data_inicio_atividade:date cnae_principal cnaes_secundarios:[] cnaes:[ codigo descricao is_principal:bool ] \
    codigo_natureza_juridica natureza_juridica tipo_logradouro logradouro numero complemento bairro cep uf municipio \
    codigo_municipio email telefones:[ ddd numero is_fax:bool ] capital_social:decimal \
    qualificacao_responsavel:{ codigo descricao } ente_federativo porte_empresa opcao_simples:bool \
    data_opcao_simples:date data_exclusao_simples:date opcao_mei:bool data_opcao_mei:date data_exclusao_mei:date \
    motivo_situacao_cadastral:{ codigo descricao } nome_cidade_exterior codigo_pais pais:{ codigo descricao } \
    situacao_especial data_situacao_especial:date QSA:[ nome_socio cnpj_cpf_socio qualificacao_socio \
    data_entrada_sociedade:date identificador_socio codigo_pais pais:{ codigo descricao } representante_legal \
    nome_representante qualificacao_representante:{ codigo descricao } faixa_etaria ] lgpd_anonimizado:bool";
const CNO: &str = "updated_at obras:[ cno nome nome_empresarial situacao:{ codigo descricao } data_inicio \
    data_inicio_responsabilidade data_registro data_situacao cep uf codigo_municipio municipio tipo_logradouro \
    logradouro numero bairro complemento unidade_medida area_total cno_vinculado codigo_pais pais \
    qualificacao_responsavel:{ codigo descricao } codigo_localizacao ]";
const RNTRC: &str = "updated_at numero_rntrc nome categoria situacao data_primeiro_cadastro data_situacao cep municipio \
    uf equiparado:bool";

const DECIMAL: (u8, i8) = (18, 2);

const PREFIXES_PER_PART: usize = 10;
const BATCH_ROWS: usize = 4096;
const ROW_GROUP_BYTES: usize = 64 << 20;

pub fn receita(cfg: &Config, parquet_dir: &Path) -> Result<Vec<PathBuf>> {
    let dir = parquet_dir.join("bigquery/receita");
    crate::remove_dir(&dir)?;
    fs::create_dir_all(&dir)?;
    let exporter = Exporter::new(parquet_dir)?;
    let prefixes = exporter.prefixes()?;
    let parts: Vec<_> = prefixes.chunks(PREFIXES_PER_PART).collect();
    parallel(cfg.workers(), parts.len(), |part| {
        let mut output = Columnar::create(&dir.join(format!("part-{part:05}.parquet")), RECEITA, cfg.shards.prefix_length)?;
        let mut json = Vec::new();
        for prefix in parts[part] {
            exporter.each_record(prefix, |cnpj, write| {
                json.clear();
                write(&mut json);
                output.push(cnpj, std::str::from_utf8(&json)?)
            })?;
        }
        output.finish()
    })?;
    crate::list_files(&dir, ".parquet")
}

/// Só os registros informados da Receita.
pub fn records(cfg: &Config, records: &BTreeMap<String, String>, target: &Path) -> Result<()> {
    let mut output = Columnar::create(target, RECEITA, cfg.shards.prefix_length)?;
    for (cnpj, json) in records {
        output.push(cnpj, json)?;
    }
    output.finish()
}

pub fn module(cfg: &Config, key: &str, source: &Path, target: &Path) -> Result<()> {
    let columns = match key {
        "cno" => CNO,
        "rntrc" => RNTRC,
        _ => anyhow::bail!("{key} não tem tabela colunar no BigQuery"),
    };
    let partial = crate::suffixed(target, ".tmp");
    let mut output = Columnar::create(&partial, columns, cfg.shards.prefix_length)?;
    for batch in table::read(source, &["cnpj", "payload_json"], 1024)? {
        let batch = batch?;
        let (cnpjs, payloads) = (table::column(&batch, "cnpj")?, table::column(&batch, "payload_json")?);
        for row in 0..batch.num_rows() {
            output.push(cnpjs.value(row), payloads.value(row)).with_context(|| cnpjs.value(row).to_owned())?;
        }
    }
    output.finish()?;
    crate::commit(&partial, target)
}

/// Junta os Parquets em um só, com o mesmo schema.
pub fn compact(source: &Path, target: &Path) -> Result<()> {
    let files = crate::parquet_files(source)?;
    ensure!(!files.is_empty(), "Nenhum Parquet encontrado em {}", source.display());
    let first = ParquetRecordBatchReaderBuilder::try_new(File::open(&files[0])?)?;
    let options = ArrowWriterOptions::new()
        .with_properties(table::writer_properties()?)
        .with_skip_arrow_metadata(true)
        .with_parquet_schema(first.parquet_schema().clone());
    let columns: Vec<String> = first.schema().fields().iter().map(|field| field.name().clone()).collect();
    let columns: Vec<&str> = columns.iter().map(String::as_str).collect();

    let partial = crate::suffixed(target, ".tmp");
    let schema = table::read(&files[0], &columns, 1)?;
    let mut writer = ArrowWriter::try_new_with_options(File::create(&partial)?, schema.schema(), options)?;
    for file in files {
        for batch in table::read(&file, &columns, BATCH_ROWS)? {
            writer.write(&batch?).with_context(|| file.display().to_string())?;
            flush_if_full(&mut writer)?;
        }
    }
    writer.close()?;
    crate::commit(&partial, target)
}

fn flush_if_full(writer: &mut ArrowWriter<File>) -> Result<()> {
    if writer.in_progress_size() >= ROW_GROUP_BYTES {
        writer.flush()?;
    }
    Ok(())
}

/// Registros JSON -> Parquet.
struct Columnar {
    record: Column,
    schema: Arc<Schema>,
    prefix_length: usize,
    cnpjs: Vec<String>,
    writer: ArrowWriter<File>,
}

impl Columnar {
    fn create(path: &Path, columns: &str, prefix_length: usize) -> Result<Self> {
        let (fields, record) = parse_columns(&mut columns.split_whitespace());
        let keys = ["cnpj", "cnpj_prefix"].map(|name| Arc::new(Field::new(name, DataType::Utf8, true)));
        let schema = Arc::new(Schema::new(keys.into_iter().chain(fields.iter().cloned()).collect::<Fields>()));
        let options = ArrowWriterOptions::new().with_properties(table::writer_properties()?).with_skip_arrow_metadata(true);
        let writer = ArrowWriter::try_new_with_options(File::create(path)?, schema.clone(), options)?;
        Ok(Self { record, schema, prefix_length, cnpjs: Vec::new(), writer })
    }

    fn push(&mut self, cnpj: &str, json: &str) -> Result<()> {
        let mut json = serde_json::Deserializer::from_str(json);
        self.record.deserialize(&mut json)?;
        json.end()?;
        self.cnpjs.push(cnpj.to_owned());
        if self.cnpjs.len() == BATCH_ROWS { self.flush() } else { Ok(()) }
    }

    fn flush(&mut self) -> Result<()> {
        let prefixes = self.cnpjs.iter().map(|cnpj| &cnpj[..self.prefix_length]);
        let mut columns: Vec<ArrayRef> =
            vec![Arc::new(StringArray::from_iter_values(&self.cnpjs)), Arc::new(StringArray::from_iter_values(prefixes))];
        columns.extend(self.record.finish().as_struct().columns().iter().cloned());
        self.cnpjs.clear();
        self.writer.write(&RecordBatch::try_new(self.schema.clone(), columns)?)?;
        flush_if_full(&mut self.writer)
    }

    fn finish(mut self) -> Result<()> {
        self.flush()?;
        self.writer.close()?;
        Ok(())
    }
}

/// Coluna em construção. Lê o próximo valor do JSON direto para o tipo da tabela; o que não cabe no tipo vira NULL.
enum Column {
    Text {
        values: StringBuilder,
        null_as_empty: bool,
    },
    /// true ou false, ou S ou N.
    Bool(BooleanBuilder),
    Date(Date32Builder),
    Decimal(Decimal128Builder),
    List {
        field: FieldRef,
        offsets: Vec<i32>,
        nulls: NullBufferBuilder,
        item: Box<Column>,
    },
    Struct {
        fields: Fields,
        nulls: NullBufferBuilder,
        columns: Vec<Column>,
    },
}

impl Column {
    fn len(&self) -> usize {
        match self {
            Self::Text { values, .. } => values.len(),
            Self::Bool(values) => values.len(),
            Self::Date(values) => values.len(),
            Self::Decimal(values) => values.len(),
            Self::List { nulls, .. } | Self::Struct { nulls, .. } => nulls.len(),
        }
    }

    fn append_null(&mut self) {
        match self {
            Self::Text { values, null_as_empty } => values.append_option(null_as_empty.then_some("")),
            Self::Bool(values) => values.append_null(),
            Self::Date(values) => values.append_null(),
            Self::Decimal(values) => values.append_null(),
            Self::List { offsets, nulls, item, .. } => {
                offsets.push(item.len() as i32);
                nulls.append_null();
            }
            Self::Struct { nulls, columns, .. } => {
                columns.iter_mut().for_each(Self::append_null);
                nulls.append_null();
            }
        }
    }

    fn append_text(&mut self, text: &str) {
        match self {
            Self::Text { values, .. } => values.append_value(text),
            Self::Bool(values) => values.append_option(match text {
                "S" | "s" => Some(true),
                "N" | "n" => Some(false),
                _ => None,
            }),
            Self::Date(values) => values.append_option(Date32Type::parse(text)),
            Self::Decimal(values) if text.is_empty() => values.append_null(),
            Self::Decimal(values) => {
                values.append_option(parse_decimal::<Decimal128Type>(&text.replace(',', "."), DECIMAL.0, DECIMAL.1).ok());
            }
            Self::List { .. } | Self::Struct { .. } => self.append_null(),
        }
    }

    fn finish(&mut self) -> ArrayRef {
        match self {
            Self::Text { values, .. } => Arc::new(values.finish()),
            Self::Bool(values) => Arc::new(values.finish()),
            Self::Date(values) => Arc::new(values.finish()),
            Self::Decimal(values) => Arc::new(values.finish()),
            Self::List { field, offsets, nulls, item } => {
                let offsets = OffsetBuffer::new(std::mem::replace(offsets, vec![0]).into());
                Arc::new(ListArray::new(field.clone(), offsets, item.finish(), nulls.finish()))
            }
            Self::Struct { fields, nulls, columns } => {
                Arc::new(StructArray::new(fields.clone(), columns.iter_mut().map(Self::finish).collect(), nulls.finish()))
            }
        }
    }
}

impl<'de> DeserializeSeed<'de> for &mut Column {
    type Value = ();

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for &mut Column {
    type Value = ();

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str("um valor do tipo da coluna")
    }

    fn visit_str<E>(self, text: &str) -> Result<(), E> {
        self.append_text(text);
        Ok(())
    }

    fn visit_bool<E: serde::de::Error>(self, value: bool) -> Result<(), E> {
        match self {
            Column::Bool(values) => values.append_value(value),
            _ => return Err(E::custom("booleano em coluna de outro tipo")),
        }
        Ok(())
    }

    fn visit_unit<E>(self) -> Result<(), E> {
        self.append_null();
        Ok(())
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut sequence: A) -> Result<(), A::Error> {
        let Column::List { offsets, nulls, item, .. } = self else {
            return Err(serde::de::Error::custom("lista em coluna de outro tipo"));
        };
        while sequence.next_element_seed(&mut **item)?.is_some() {}
        offsets.push(item.len() as i32);
        nulls.append_non_null();
        Ok(())
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
        let Column::Struct { fields, nulls, columns } = self else {
            return Err(serde::de::Error::custom("objeto em coluna de outro tipo"));
        };
        let mut expected = 0;
        while let Some(name) = map.next_key::<&str>()? {
            // O JSON costuma vir na ordem da declaração.
            let in_order = fields.get(expected).is_some_and(|field| field.name() == name);
            match if in_order { Some(expected) } else { fields.iter().position(|field| field.name() == name) } {
                Some(index) => {
                    map.next_value_seed(&mut columns[index])?;
                    expected = index + 1;
                }
                None => _ = map.next_value::<IgnoredAny>()?,
            }
        }
        nulls.append_non_null();
        for column in columns {
            if column.len() < nulls.len() {
                column.append_null();
            }
        }
        Ok(())
    }
}

/// Lê a declaração até o fim do objeto em que está.
fn parse_columns<'a>(tokens: &mut impl Iterator<Item = &'a str>) -> (Fields, Column) {
    let (mut fields, mut columns) = (Vec::new(), Vec::new());
    while let Some(token) = tokens.next().filter(|token| !matches!(*token, "]" | "}")) {
        let (name, kind) = token.split_once(':').unwrap_or((token, "text"));
        let text = |null_as_empty| (DataType::Utf8, Column::Text { values: StringBuilder::new(), null_as_empty });
        let list = |data_type, item| {
            let field = Arc::new(Field::new("element", data_type, true));
            let item = Box::new(item);
            let column = Column::List { field: field.clone(), offsets: vec![0], nulls: NullBufferBuilder::new(0), item };
            (DataType::List(field), column)
        };
        let (data_type, column) = match kind {
            "text" => text(false),
            "filled" => text(true),
            "bool" => (DataType::Boolean, Column::Bool(BooleanBuilder::new())),
            "date" => (DataType::Date32, Column::Date(Date32Builder::new())),
            "decimal" => {
                let data_type = DataType::Decimal128(DECIMAL.0, DECIMAL.1);
                (data_type.clone(), Column::Decimal(Decimal128Builder::new().with_data_type(data_type)))
            }
            "[]" => {
                let (data_type, item) = text(false);
                list(data_type, item)
            }
            "[" | "{" => {
                let (fields, column) = parse_columns(tokens);
                let data_type = DataType::Struct(fields);
                if kind == "[" { list(data_type, column) } else { (data_type, column) }
            }
            _ => unreachable!("tipo desconhecido: {token}"),
        };
        fields.push(Field::new(name, data_type, true));
        columns.push(column);
    }
    let fields = Fields::from(fields);
    (fields.clone(), Column::Struct { fields, nulls: NullBufferBuilder::new(0), columns })
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::Array;

    #[test]
    fn converts_receita_json_to_table_types() {
        let path = crate::tests::temp_dir("bigquery").join("receita.parquet");
        let mut output = Columnar::create(&path, RECEITA, 3).unwrap();
        output
            .push(
                "12345678000199",
                r#"{"cnpj":"12345678000199","situacao_cadastral":null,"data_inicio_atividade":"2020-02-29","data_opcao_mei":"0000-00-00","capital_social":"1234,50","opcao_simples":"S","opcao_mei":"","cnaes_secundarios":[],"QSA":[{"nome_socio":"A","data_entrada_sociedade":"1970-01-02","pais":{"codigo":"105","descricao":""}}],"lgpd_anonimizado":false}"#,
            )
            .unwrap();
        output.push("12345678000270", r#"{"capital_social":"x"}"#).unwrap();
        output.push("12345678000350", r#"{"capital_social":"","QSA":[]}"#).unwrap();
        output.finish().unwrap();

        let batch = ParquetRecordBatchReaderBuilder::try_new(File::open(&path).unwrap())
            .unwrap()
            .build()
            .unwrap()
            .next()
            .unwrap()
            .unwrap();
        let column = |name: &str| batch.column_by_name(name).unwrap();
        assert_eq!(batch.num_rows(), 3);
        assert_eq!(column("cnpj_prefix").as_string::<i32>().value(0), "123");
        assert_eq!(column("situacao_cadastral").as_string::<i32>().value(0), "");
        assert_eq!(column("data_inicio_atividade").as_primitive::<Date32Type>().value(0), 18321);
        assert!(column("data_opcao_mei").is_null(0));
        assert_eq!(column("capital_social").as_primitive::<Decimal128Type>().value(0), 123450);
        assert!(column("capital_social").is_null(1) && column("capital_social").is_null(2));
        assert!(column("opcao_simples").as_boolean().value(0) && column("opcao_mei").is_null(0));
        let partners = column("QSA").as_list::<i32>().value(0);
        assert_eq!(
            partners.as_struct().column_by_name("data_entrada_sociedade").unwrap().as_primitive::<Date32Type>().value(0),
            1
        );
    }
}
