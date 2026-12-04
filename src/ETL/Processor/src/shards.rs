//! Shards JSON da base da Receita a partir dos Parquets por prefixo, com o data.zip gerado na mesma passada.
//!
//! Cada prefixo é um JOIN em memória entre estabelecimento, empresa, simples e sócios. O JSON sai byte a byte igual
//! ao do to_json do DuckDB usado pelo ETL em .NET.
use crate::archive::{self, Archive, Entry};
use crate::config::Config;
use crate::shard_writer::{ShardWriter, is_complete};
use crate::spill::parallel;
use crate::table;
use anyhow::{Context, Result, bail, ensure};
use arrow_array::{Array, RecordBatch, StringViewArray};
use arrow_schema::{DataType, Field, Schema};
use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

const LGPD: &str = include_str!("../../../../lgpd.json");
const LGPD_FIELDS: [&str; 6] = ["razao_social", "nome_fantasia", "endereco", "email", "telefones", "qsa"];

/// Gera os shards que faltam em `shard_dir` e, se `zip_path` for informado, o data.zip com todos (tamanho e MD5).
pub fn export(cfg: &Config, parquet_dir: &Path, shard_dir: &Path, zip_path: Option<&Path>) -> Result<Option<(u64, String)>> {
    fs::create_dir_all(shard_dir)?;
    let exporter = Exporter::new(parquet_dir)?;
    let prefixes = exporter.prefixes()?;

    let mut archive = zip_path.map(Archive::create).transpose()?;
    // Um lote por vez, porque cada shard comprimido fica em memória até ser gravado, em ordem de nome.
    for chunk in prefixes.chunks(2 * cfg.workers()) {
        let entries = parallel(cfg.workers(), chunk.len(), |index| {
            let entry = exporter.export_prefix(&chunk[index], shard_dir, zip_path.is_some());
            entry.and_then(|entry| Ok(entry.map(Entry::finish).transpose()?)).with_context(|| format!("shard {}", chunk[index]))
        })?;
        for entry in entries.into_iter().flatten() {
            archive.as_mut().unwrap().append(entry.into_inner())?;
        }
    }
    archive.map(Archive::finish).transpose()
}

pub struct Exporter<'a> {
    parquet_dir: &'a Path,
    lookups: Lookups,
    /// Campos que não são publicados, por CNPJ.
    pub lgpd: HashMap<String, Vec<String>>,
}

/// Colunas de uma tabela como campos de mesmo nome.
macro_rules! columns {
    ($name:ident { $($column:ident)* }) => {
        struct $name<'a> { $($column: &'a StringViewArray),* }

        impl<'a> $name<'a> {
            const COLUMNS: &'static [&'static str] = &[$(stringify!($column)),*];

            fn new(batch: &'a RecordBatch) -> Result<Self> {
                Ok(Self { $($column: table::column(batch, stringify!($column))?),* })
            }
        }
    };
}

columns!(Estabelecimento {
    cnpj_basico cnpj_ordem cnpj_dv identificador_matriz_filial nome_fantasia situacao_cadastral
    data_situacao_cadastral motivo_situacao_cadastral nome_cidade_exterior codigo_pais data_inicio_atividade
    cnae_principal cnaes_secundarios tipo_logradouro logradouro numero complemento bairro cep uf codigo_municipio
    ddd1 telefone1 ddd2 telefone2 ddd_fax fax correio_eletronico situacao_especial data_situacao_especial
});
columns!(Empresa {
    cnpj_basico razao_social natureza_juridica qualificacao_responsavel capital_social porte_empresa ente_federativo
});
columns!(Simples {
    cnpj_basico opcao_simples data_opcao_simples data_exclusao_simples opcao_mei data_opcao_mei data_exclusao_mei
});
columns!(Socio {
    cnpj_basico identificador_socio nome_socio cnpj_cpf_socio qualificacao_socio data_entrada_sociedade codigo_pais
    representante_legal nome_representante qualificacao_representante faixa_etaria
});

/// Texto da coluna, com NULL (ou linha sem par no LEFT JOIN) como vazio.
fn text(column: &StringViewArray, row: impl Into<Option<usize>>) -> &str {
    row.into().and_then(|row| table::optional(column, row)).unwrap_or("")
}

/// Linhas de uma tabela por cnpj_basico, na ordem da origem. A Receita publica uma empresa com a chave repetida,
/// e o LEFT JOIN do ETL em .NET gera um registro por repetição.
struct Index<'a> {
    first: HashMap<&'a str, usize>,
    repeated: HashMap<&'a str, Vec<usize>>,
}

impl<'a> Index<'a> {
    fn new(keys: &'a StringViewArray) -> Self {
        let mut index = Self { first: HashMap::with_capacity(keys.len()), repeated: HashMap::new() };
        for row in 0..keys.len() {
            let key = text(keys, row);
            if index.first.contains_key(key) {
                index.repeated.entry(key).or_default().push(row);
            } else {
                index.first.insert(key, row);
            }
        }
        index
    }

    /// Sempre ao menos um item: None quando não há par.
    fn rows(&self, key: &str) -> impl Iterator<Item = Option<usize>> + Clone {
        let repeated = if self.repeated.is_empty() { None } else { self.repeated.get(key) };
        std::iter::once(self.first.get(key).copied()).chain(repeated.into_iter().flatten().copied().map(Some))
    }
}

impl<'a> Exporter<'a> {
    pub fn new(parquet_dir: &'a Path) -> Result<Self> {
        Ok(Self { parquet_dir, lookups: Lookups::load(parquet_dir)?, lgpd: load_lgpd()? })
    }

    pub fn prefixes(&self) -> Result<Vec<String>> {
        let mut prefixes = Vec::new();
        for entry in fs::read_dir(self.parquet_dir.join("estabelecimento"))? {
            if let Some(prefix) = entry?.file_name().to_string_lossy().strip_prefix("cnpj_prefix=") {
                prefixes.push(prefix.to_owned());
            }
        }
        prefixes.sort();
        Ok(prefixes)
    }

    fn export_prefix(&self, prefix: &str, shard_dir: &Path, zip: bool) -> Result<Option<Entry>> {
        let data_path = shard_dir.join(format!("{prefix}.ndjson"));
        // Um release retomado pode ter shards gerados com um lgpd.json anterior; esses prefixos são refeitos.
        if is_complete(&data_path, &shard_dir.join(format!("{prefix}.index.bin")))
            && !self.lgpd.keys().any(|cnpj| cnpj.starts_with(prefix))
        {
            return zip.then(|| archive::entry_from_file(&data_path)).transpose();
        }

        let mut writer = ShardWriter::create(shard_dir, prefix, zip.then(|| archive::entry(prefix)).transpose()?)?;
        self.each_record(prefix, |cnpj, write| {
            writer.record(cnpj, |json| {
                write(json);
                Ok(())
            })
        })?;
        writer.finish()
    }

    /// Entrega cada registro do prefixo, em ordem de CNPJ, com a função que acrescenta o JSON dele a um buffer.
    pub fn each_record(&self, prefix: &str, mut visit: impl FnMut(&str, &dyn Fn(&mut Vec<u8>)) -> Result<()>) -> Result<()> {
        let estabelecimentos = self.load("estabelecimento", prefix, Estabelecimento::COLUMNS)?;
        let empresas = self.load("empresa", prefix, Empresa::COLUMNS)?;
        let simples = self.load("simples", prefix, Simples::COLUMNS)?;
        let socios = self.load("socio", prefix, Socio::COLUMNS)?;
        let (e, emp) = (Estabelecimento::new(&estabelecimentos)?, Empresa::new(&empresas)?);
        let (s, soc) = (Simples::new(&simples)?, Socio::new(&socios)?);
        let (empresa_rows, simples_rows) = (Index::new(emp.cnpj_basico), Index::new(s.cnpj_basico));
        let mut socio_rows: HashMap<&str, Vec<u32>> = HashMap::new();
        for row in 0..socios.num_rows() {
            socio_rows.entry(text(soc.cnpj_basico, row)).or_default().push(row as u32);
        }

        let mut cnpj = String::with_capacity(14);
        // Em ordem de CNPJ, as filiais ficam juntas e o shard comprime melhor.
        let mut rows: Vec<usize> = (0..estabelecimentos.num_rows()).collect();
        rows.sort_by_key(|&row| [text(e.cnpj_basico, row), text(e.cnpj_ordem, row), text(e.cnpj_dv, row)]);
        for row in rows {
            let basico = text(e.cnpj_basico, row);
            cnpj.clear();
            cnpj.extend([basico, text(e.cnpj_ordem, row), text(e.cnpj_dv, row)]);
            cnpj.make_ascii_uppercase();
            let hidden = self.lgpd.get(&cnpj);
            let socio_rows = socio_rows.get(basico).map_or(&[][..], Vec::as_slice);
            for empresa_row in empresa_rows.rows(basico) {
                for simples_row in simples_rows.rows(basico) {
                    visit(&cnpj, &|json| {
                        self.write_record(
                            json,
                            &cnpj,
                            (&e, row),
                            (&emp, empresa_row),
                            (&s, simples_row),
                            (&soc, socio_rows),
                            hidden,
                        );
                    })?;
                }
            }
        }
        Ok(())
    }

    /// Linhas do prefixo; tabela sem a partição equivale a nenhuma linha.
    fn load(&self, table: &str, prefix: &str, columns: &[&str]) -> Result<RecordBatch> {
        let dir = self.parquet_dir.join(table).join(format!("cnpj_prefix={prefix}"));
        if !dir.exists() && matches!(table, "simples" | "socio") {
            let fields: Vec<Field> = columns.iter().map(|name| Field::new(*name, DataType::Utf8View, true)).collect();
            return Ok(RecordBatch::new_empty(Arc::new(Schema::new(fields))));
        }
        let files = crate::list_files(&dir, ".parquet").with_context(|| format!("{table}: partição ausente"))?;
        ensure!(files.len() == 1, "{}: esperado um Parquet, encontrados {}", dir.display(), files.len());
        Ok(table::read(&files[0], columns, 0)?.next().context("Parquet vazio")??)
    }

    #[allow(clippy::too_many_arguments)]
    fn write_record(
        &self,
        json: &mut Vec<u8>,
        cnpj: &str,
        (e, row): (&Estabelecimento, usize),
        (emp, empresa): (&Empresa, Option<usize>),
        (s, simples): (&Simples, Option<usize>),
        (soc, socios): (&Socio, &[u32]),
        hidden: Option<&Vec<String>>,
    ) {
        let lookups = &self.lookups;
        let hides = |field: &str| hidden.is_some_and(|fields| fields.iter().any(|hidden| hidden == field));
        let address = |column| if hides("endereco") { "" } else { text(column, row) };
        let natureza = text(emp.natureza_juridica, empresa);

        field(json, "{\"cnpj\":\"", cnpj);
        let razao_social = match text(emp.razao_social, empresa) {
            _ if hides("razao_social") => "",
            // MEI: a Receita publica o CPF do titular no fim da razão social.
            name if natureza == "2135" => strip_trailing_cpf(name),
            name => name,
        };
        field(json, "\",\"razao_social\":\"", razao_social);
        field(json, "\",\"nome_fantasia\":\"", if hides("nome_fantasia") { "" } else { text(e.nome_fantasia, row) });

        let situacao = table::optional(e.situacao_cadastral, row).map(|code| match code {
            "1" | "01" => "Nula",
            "2" | "02" => "Ativa",
            "3" | "03" => "Suspensa",
            "4" | "04" => "Inapta",
            "8" | "08" => "Baixada",
            _ => code,
        });
        nullable(json, "\",\"situacao_cadastral\":", situacao);
        date(json, ",\"data_situacao_cadastral\":\"", text(e.data_situacao_cadastral, row));
        let matriz_filial = table::optional(e.identificador_matriz_filial, row).map(|code| match code {
            "1" => "Matriz",
            "2" => "Filial",
            _ => code,
        });
        nullable(json, "\",\"matriz_filial\":", matriz_filial);
        date(json, ",\"data_inicio_atividade\":\"", text(e.data_inicio_atividade, row));

        let cnae = text(e.cnae_principal, row);
        let secondary = text(e.cnaes_secundarios, row);
        let secondary = || secondary.split(',').filter(|_| !secondary.is_empty());
        field(json, "\",\"cnae_principal\":\"", cnae);
        list(json, "\",\"cnaes_secundarios\":[", secondary(), |json, code| {
            field(json, "\"", code);
            json.push(b'"');
        });
        let all = std::iter::once(cnae).chain(secondary()).filter(|code| !code.is_empty());
        list(json, ",\"cnaes\":[", all, |json, code| {
            coded(json, "{\"codigo\":\"", code, &lookups.cnae);
            json.extend_from_slice(if code == cnae { b",\"is_principal\":true}" } else { b",\"is_principal\":false}" });
        });

        field(json, ",\"codigo_natureza_juridica\":\"", natureza);
        described(json, "\",\"natureza_juridica\":\"", natureza, &lookups.natureza);
        field(json, "\",\"tipo_logradouro\":\"", address(e.tipo_logradouro));
        field(json, "\",\"logradouro\":\"", address(e.logradouro));
        field(json, "\",\"numero\":\"", address(e.numero));
        field(json, "\",\"complemento\":\"", address(e.complemento));
        field(json, "\",\"bairro\":\"", address(e.bairro));
        field(json, "\",\"cep\":\"", address(e.cep));
        field(json, "\",\"uf\":\"", address(e.uf));
        described(json, "\",\"municipio\":\"", address(e.codigo_municipio), &lookups.municipio);
        field(json, "\",\"codigo_municipio\":\"", address(e.codigo_municipio));
        field(json, "\",\"email\":\"", if hides("email") { "" } else { text(e.correio_eletronico, row) });

        let phones = [(e.ddd1, e.telefone1, false), (e.ddd2, e.telefone2, false), (e.ddd_fax, e.fax, true)];
        let phones =
            phones.into_iter().filter(|(ddd, number, _)| !hides("telefones") && !(ddd.is_null(row) && number.is_null(row)));
        list(json, "\",\"telefones\":[", phones, |json, (ddd, number, is_fax)| {
            field(json, "{\"ddd\":\"", text(ddd, row));
            field(json, "\",\"numero\":\"", text(number, row));
            json.extend_from_slice(if is_fax { b"\",\"is_fax\":true}" } else { b"\",\"is_fax\":false}" });
        });

        field(json, ",\"capital_social\":\"", text(emp.capital_social, empresa));
        let qualificacao = text(emp.qualificacao_responsavel, empresa);
        coded(json, "\",\"qualificacao_responsavel\":{\"codigo\":\"", qualificacao, &lookups.qualificacao);
        field(json, "},\"ente_federativo\":\"", text(emp.ente_federativo, empresa));
        let porte = match text(emp.porte_empresa, empresa) {
            "00" => "Não informado",
            "01" => "Microempresa (ME)",
            "03" => "Empresa de Pequeno Porte (EPP)",
            "05" => "Demais",
            code => code,
        };
        field(json, "\",\"porte_empresa\":\"", porte);
        field(json, "\",\"opcao_simples\":\"", text(s.opcao_simples, simples));
        date(json, "\",\"data_opcao_simples\":\"", text(s.data_opcao_simples, simples));
        date(json, "\",\"data_exclusao_simples\":\"", text(s.data_exclusao_simples, simples));
        field(json, "\",\"opcao_mei\":\"", text(s.opcao_mei, simples));
        date(json, "\",\"data_opcao_mei\":\"", text(s.data_opcao_mei, simples));
        date(json, "\",\"data_exclusao_mei\":\"", text(s.data_exclusao_mei, simples));
        let motivo = text(e.motivo_situacao_cadastral, row);
        coded(json, "\",\"motivo_situacao_cadastral\":{\"codigo\":\"", motivo, &lookups.motivo);
        field(json, "},\"nome_cidade_exterior\":\"", address(e.nome_cidade_exterior));
        let pais = text(e.codigo_pais, row);
        field(json, "\",\"codigo_pais\":\"", pais);
        coded(json, "\",\"pais\":{\"codigo\":\"", pais, &lookups.pais);
        field(json, "},\"situacao_especial\":\"", text(e.situacao_especial, row));
        date(json, "\",\"data_situacao_especial\":\"", text(e.data_situacao_especial, row));

        let socios = if hides("qsa") { &[] } else { socios };
        list(json, "\",\"QSA\":[", socios.iter().map(|&row| row as usize), |json, row| {
            self.write_socio(json, soc, row);
        });
        json.extend_from_slice(if hidden.is_some() { b",\"lgpd_anonimizado\":true}" } else { b",\"lgpd_anonimizado\":false}" });
    }

    fn write_socio(&self, json: &mut Vec<u8>, soc: &Socio, row: usize) {
        let lookups = &self.lookups;
        field(json, "{\"nome_socio\":\"", text(soc.nome_socio, row));
        field(json, "\",\"cnpj_cpf_socio\":\"", text(soc.cnpj_cpf_socio, row));
        described(json, "\",\"qualificacao_socio\":\"", text(soc.qualificacao_socio, row), &lookups.qualificacao);
        date(json, "\",\"data_entrada_sociedade\":\"", text(soc.data_entrada_sociedade, row));
        let identificador = match text(soc.identificador_socio, row) {
            "1" => "Pessoa Jurídica",
            "2" => "Pessoa Física",
            "3" => "Estrangeiro",
            code => code,
        };
        field(json, "\",\"identificador_socio\":\"", identificador);
        let pais = text(soc.codigo_pais, row);
        field(json, "\",\"codigo_pais\":\"", pais);
        coded(json, "\",\"pais\":{\"codigo\":\"", pais, &lookups.pais);
        field(json, "},\"representante_legal\":\"", text(soc.representante_legal, row));
        field(json, "\",\"nome_representante\":\"", text(soc.nome_representante, row));
        let representante = text(soc.qualificacao_representante, row);
        coded(json, "\",\"qualificacao_representante\":{\"codigo\":\"", representante, &lookups.qualificacao);
        let faixa_etaria = match text(soc.faixa_etaria, row) {
            "0" => "Não se aplica",
            "1" => "0 a 12 anos",
            "2" => "13 a 20 anos",
            "3" => "21 a 30 anos",
            "4" => "31 a 40 anos",
            "5" => "41 a 50 anos",
            "6" => "51 a 60 anos",
            "7" => "61 a 70 anos",
            "8" => "71 a 80 anos",
            "9" => "Mais de 80 anos",
            code => code,
        };
        field(json, "},\"faixa_etaria\":\"", faixa_etaria);
        json.extend_from_slice(b"\"}");
    }
}

// ---------- JSON ----------

/// `before` já inclui as aspas de abertura; as de fechamento ficam com o próximo trecho.
fn field(json: &mut Vec<u8>, before: &str, value: &str) {
    json.extend_from_slice(before.as_bytes());
    escape(json, value);
}

fn nullable(json: &mut Vec<u8>, before: &str, value: Option<&str>) {
    json.extend_from_slice(before.as_bytes());
    match value {
        Some(value) => {
            field(json, "\"", value);
            json.push(b'"');
        }
        None => json.extend_from_slice(b"null"),
    }
}

fn date(json: &mut Vec<u8>, before: &str, value: &str) {
    if value.len() == 8 && value.bytes().all(|byte| byte.is_ascii_digit()) {
        json.extend_from_slice(before.as_bytes());
        for part in [&value[..4], "-", &value[4..6], "-", &value[6..]] {
            json.extend_from_slice(part.as_bytes());
        }
    } else {
        field(json, before, value);
    }
}

/// Descrição do código, já escapada na carga da tabela auxiliar.
fn described(json: &mut Vec<u8>, before: &str, code: &str, lookup: &Lookup) {
    json.extend_from_slice(before.as_bytes());
    json.extend_from_slice(lookup.get(code).map_or(&[], Vec::as_slice));
}

/// `"codigo":"X","descricao":"Y"`, sem fechar o objeto.
fn coded(json: &mut Vec<u8>, before: &str, code: &str, lookup: &Lookup) {
    field(json, before, code);
    described(json, "\",\"descricao\":\"", code, lookup);
    json.push(b'"');
}

fn list<T>(json: &mut Vec<u8>, before: &str, items: impl Iterator<Item = T>, mut write: impl FnMut(&mut Vec<u8>, T)) {
    json.extend_from_slice(before.as_bytes());
    for (index, item) in items.enumerate() {
        if index > 0 {
            json.push(b',');
        }
        write(json, item);
    }
    json.push(b']');
}

pub fn escape(json: &mut Vec<u8>, value: &str) {
    let mut bytes = value.as_bytes();
    while let Some(position) = bytes.iter().position(|&byte| byte < 0x20 || byte == b'"' || byte == b'\\') {
        json.extend_from_slice(&bytes[..position]);
        match bytes[position] {
            byte @ (b'"' | b'\\') => json.extend_from_slice(&[b'\\', byte]),
            8 => json.extend_from_slice(b"\\b"),
            9 => json.extend_from_slice(b"\\t"),
            10 => json.extend_from_slice(b"\\n"),
            12 => json.extend_from_slice(b"\\f"),
            13 => json.extend_from_slice(b"\\r"),
            byte => json.extend_from_slice(format!("\\u{byte:04X}").as_bytes()),
        }
        bytes = &bytes[position + 1..];
    }
    json.extend_from_slice(bytes);
}

/// Equivale a regexp_replace(nome, '\s*[0-9]{11}\s*$', '').
fn strip_trailing_cpf(name: &str) -> &str {
    let space = |char| matches!(char, ' ' | '\t' | '\n' | '\r' | '\u{c}');
    let trimmed = name.trim_end_matches(space);
    let digits = trimmed.bytes().rev().take_while(u8::is_ascii_digit).take(11).count();
    if digits < 11 { name } else { trimmed[..trimmed.len() - 11].trim_end_matches(space) }
}

// ---------- tabelas auxiliares e LGPD ----------

type Lookup = HashMap<String, Vec<u8>>;

struct Lookups {
    cnae: Lookup,
    natureza: Lookup,
    municipio: Lookup,
    motivo: Lookup,
    pais: Lookup,
    qualificacao: Lookup,
}

impl Lookups {
    fn load(parquet_dir: &Path) -> Result<Self> {
        let load = |name: &str| -> Result<Lookup> {
            let path: PathBuf = parquet_dir.join(format!("{name}.parquet"));
            let mut lookup = Lookup::new();
            for batch in table::read(&path, &["codigo", "descricao"], 0)? {
                let batch = batch?;
                let (codes, descriptions) = (table::column(&batch, "codigo")?, table::column(&batch, "descricao")?);
                for row in 0..batch.num_rows() {
                    let mut description = Vec::new();
                    escape(&mut description, text(descriptions, row));
                    let code = text(codes, row);
                    ensure!(lookup.insert(code.into(), description).is_none(), "{name}: código repetido {code}");
                }
            }
            // No JOIN do SQL, código vazio (NULL) nunca encontra par.
            lookup.remove("");
            Ok(lookup)
        };
        Ok(Self {
            cnae: load("cnae")?,
            natureza: load("natureza")?,
            municipio: load("municipio")?,
            motivo: load("motivo")?,
            pais: load("pais")?,
            qualificacao: load("qualificacao")?,
        })
    }
}

/// CNPJs do lgpd.json e os campos a ocultar. Lista inválida é erro: publicar sem ela exporia os dados.
fn load_lgpd() -> Result<HashMap<String, Vec<String>>> {
    let raw: HashMap<String, Vec<String>> = serde_json::from_str(LGPD).context("lgpd.json inválido")?;
    let mut entries = HashMap::new();
    for (cnpj, fields) in raw {
        let normalized: String = cnpj.to_uppercase().chars().filter(char::is_ascii_alphanumeric).collect();
        ensure!(
            normalized.len() == 14 && normalized[12..].bytes().all(|byte| byte.is_ascii_digit()),
            "lgpd.json: CNPJ inválido '{cnpj}'."
        );
        if let Some(unknown) = fields.iter().find(|field| !LGPD_FIELDS.contains(&field.as_str())) {
            bail!("lgpd.json: campo '{unknown}' não suportado para {cnpj}.");
        }
        ensure!(entries.insert(normalized, fields).is_none(), "lgpd.json: CNPJ duplicado '{cnpj}'.");
    }
    Ok(entries)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strips_cpf_like_the_sql_regex() {
        for (name, expected) in [
            ("JOAO DA SILVA 12345678901", "JOAO DA SILVA"),
            ("JOAO  12345678901 \t", "JOAO"),
            ("JOAO 123456789012", "JOAO 1"),
            ("12345678901", ""),
            ("JOAO 1234567890 ", "JOAO 1234567890 "),
            ("12345678901 JOAO", "12345678901 JOAO"),
            ("", ""),
        ] {
            assert_eq!(strip_trailing_cpf(name), expected, "{name:?}");
        }
    }

    #[test]
    fn escapes_json_text() {
        let mut json = Vec::new();
        escape(&mut json, "a\"b\\c\n\u{1}é/\u{7f}");
        assert_eq!(String::from_utf8(json).unwrap(), format!("a{0}\"b{0}{0}c{0}n{0}u0001é/\u{7f}", '\\'));
    }

    #[test]
    fn bundled_lgpd_list_is_valid() {
        assert!(!load_lgpd().unwrap().is_empty());
    }
}
