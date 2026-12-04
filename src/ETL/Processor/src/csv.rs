//! Leitor dos CSVs oficiais: aspas duplas com "" como escape, delimitador e codificação conforme a origem.
//! Segue o read_csv(ignore_errors = true) do DuckDB: linha malformada é descartada e campo vazio é NULL.
//!
//! Duas diferenças deliberadas, as duas para não perder registro: o ETL em .NET lê sem `escape` e descarta toda linha
//! com aspas no texto ("VILA ""A"" CENTRO ODONTOLOGICO LTDA"), e o DuckDB descarta linha com byte sem caractere no CP1252.
use anyhow::{Result, bail, ensure};
use memchr::{memchr, memchr3, memmem};
use std::borrow::Cow;
use std::io::{Read, Seek, SeekFrom};
use std::ops::Range;

const MAX_LINE: usize = 10_000_000;

// 0x80..=0x9F do CP1252; acima disso o código é o mesmo do Unicode. Posições sem caractere viram o controle C1.
const CP1252: [char; 32] = [
    '€', '\u{81}', '‚', 'ƒ', '„', '…', '†', '‡', 'ˆ', '‰', 'Š', '‹', 'Œ', '\u{8d}', 'Ž', '\u{8f}', '\u{90}', '‘', '’', '“', '”',
    '•', '–', '—', '˜', '™', 'š', '›', 'œ', '\u{9d}', 'ž', 'Ÿ',
];

#[derive(Clone, Copy)]
pub enum Encoding {
    Cp1252,
    Latin1,
    Utf8,
}

#[derive(Clone, Copy)]
pub struct Format {
    pub delimiter: u8,
    pub encoding: Encoding,
    /// Linha malformada é erro, em vez de descartada.
    pub strict: bool,
}

pub const RECEITA: Format = Format { delimiter: b';', encoding: Encoding::Cp1252, strict: false };

/// Registro lido. Cada campo só é decodificado quando pedido.
pub struct Record<'a> {
    data: &'a [u8],
    fields: &'a [Field],
    encoding: Encoding,
}

impl<'a> Record<'a> {
    /// Texto em UTF-8; None quando vazio.
    pub fn get(&self, column: usize) -> Option<Cow<'a, str>> {
        let field = self.fields[column];
        let bytes = &self.data[field.start..field.end];
        if bytes.is_empty() {
            return None;
        }
        Some(match std::str::from_utf8(bytes) {
            Ok(text) if !field.escaped && text.is_ascii() => Cow::Borrowed(text),
            _ => {
                let mut text = String::with_capacity(bytes.len() * 2);
                decode(bytes, self.encoding, field.escaped, &mut text);
                Cow::Owned(text)
            }
        })
    }
}

#[derive(Clone, Copy)]
struct Field {
    start: usize,
    end: usize,
    escaped: bool,
}

enum Parsed {
    Record(usize),
    Invalid(usize),
    Incomplete,
}

/// Divide um CSV com tudo entre aspas em pedaços de cerca de `size` bytes, cada um começando em um registro.
/// O corte é um palpite, porque um campo pode conter aspas em volta de uma quebra de linha. Se ele errar, quem lê o pedaço
/// anterior termina no meio de um registro, e `CsvReader::truncated` acusa.
pub fn split(input: &mut (impl Read + Seek), size: u64) -> Result<Vec<Range<u64>>> {
    let length = input.seek(SeekFrom::End(0))?;
    let mut starts = vec![0];
    for offset in (size..length).step_by(size as usize) {
        let mut window = Vec::new();
        input.seek(SeekFrom::Start(offset))?;
        input.by_ref().take(1 << 20).read_to_end(&mut window)?;
        let start = memmem::find(&window, b"\"\n\"").map(|found| offset + found as u64 + 2);
        starts.extend(start.filter(|start| start > starts.last().unwrap()));
    }
    starts.push(length);
    Ok(starts.windows(2).map(|pair| pair[0]..pair[1]).collect())
}

pub struct CsvReader<R> {
    input: R,
    format: Format,
    pub columns: usize,
    buffer: Vec<u8>,
    start: usize,
    eof: bool,
    fields: Vec<Field>,
    pub skipped: u64,
    /// A entrada acabou antes da quebra de linha do último registro.
    pub truncated: bool,
}

impl<R: Read> CsvReader<R> {
    pub fn new(input: R, format: Format, columns: usize) -> Self {
        Self {
            input,
            format,
            columns,
            buffer: Vec::new(),
            start: 0,
            eof: false,
            fields: Vec::new(),
            skipped: 0,
            truncated: false,
        }
    }

    /// Pula a primeira linha e devolve quantas colunas ela tem. Um BOM de UTF-8 vale mais que o CP1252 do formato.
    pub fn skip_header(&mut self) -> Result<usize> {
        self.fill()?;
        if self.buffer.starts_with(b"\xEF\xBB\xBF") {
            self.start = 3;
            if let Encoding::Cp1252 = self.format.encoding {
                self.format.encoding = Encoding::Utf8;
            }
        }
        loop {
            match parse(&self.buffer[self.start..], self.format.delimiter, self.eof, &mut self.fields) {
                Parsed::Record(length) => {
                    self.start += length;
                    return Ok(self.fields.len());
                }
                Parsed::Invalid(_) => bail!("cabeçalho malformado"),
                Parsed::Incomplete => self.fill()?,
            }
        }
    }

    /// Próximo registro válido, ou None no fim do arquivo.
    pub fn next(&mut self) -> Result<Option<Record<'_>>> {
        loop {
            let data = &self.buffer[self.start..];
            let end = self.eof && self.truncated;
            match if data.is_empty() { Parsed::Incomplete } else { parse(data, self.format.delimiter, end, &mut self.fields) } {
                Parsed::Incomplete if self.eof && data.is_empty() => return Ok(None),
                Parsed::Incomplete if self.eof => self.truncated = true,
                Parsed::Incomplete => self.fill()?,
                Parsed::Record(length) if self.fields.len() == self.columns => {
                    let start = self.start;
                    self.start += length;
                    let data = &self.buffer[start..self.start];
                    return Ok(Some(Record { data, fields: &self.fields, encoding: self.format.encoding }));
                }
                Parsed::Record(length) | Parsed::Invalid(length) => {
                    // Linha em branco não é registro nem erro.
                    let malformed = !matches!(data[..length], [b'\n'] | [b'\r'] | [b'\r', b'\n']);
                    if malformed && self.format.strict {
                        let line = String::from_utf8_lossy(&data[..length.min(200)]);
                        bail!("linha malformada, esperadas {} colunas: {line}", self.columns);
                    }
                    self.skipped += u64::from(malformed);
                    self.start += length;
                }
            }
        }
    }

    fn fill(&mut self) -> Result<()> {
        self.buffer.drain(..self.start);
        self.start = 0;
        ensure!(self.buffer.len() < MAX_LINE, "Linha de CSV com mais de {MAX_LINE} bytes.");
        self.eof = self.input.by_ref().take(1 << 20).read_to_end(&mut self.buffer)? == 0;
        Ok(())
    }
}

fn parse(data: &[u8], delimiter: u8, eof: bool, fields: &mut Vec<Field>) -> Parsed {
    fields.clear();
    let mut position = 0;
    loop {
        let quoted = data.get(position) == Some(&b'"');
        let mut escaped = false;
        let start = position + usize::from(quoted);
        let end;
        if quoted {
            position = start;
            loop {
                match memchr(b'"', &data[position..]) {
                    None => return if eof { Parsed::Invalid(data.len()) } else { Parsed::Incomplete },
                    Some(offset) => position += offset,
                }
                if data.get(position + 1) != Some(&b'"') {
                    break;
                }
                escaped = true;
                position += 2;
            }
            end = position;
            position += 1;
        } else {
            match memchr3(delimiter, b'\n', b'\r', &data[position..]) {
                Some(offset) => position += offset,
                None if eof => position = data.len(),
                None => return Parsed::Incomplete,
            }
            end = position;
        }

        fields.push(Field { start, end, escaped });
        match data.get(position) {
            Some(&byte) if byte == delimiter => position += 1,
            Some(b'\n') => return Parsed::Record(position + 1),
            Some(b'\r') => match data.get(position + 1) {
                Some(b'\n') => return Parsed::Record(position + 2),
                None if !eof => return Parsed::Incomplete,
                _ => return Parsed::Record(position + 1),
            },
            None if eof => return Parsed::Record(position),
            None => return Parsed::Incomplete,
            Some(_) => {
                return match memchr(b'\n', &data[position..]) {
                    Some(offset) => Parsed::Invalid(position + offset + 1),
                    None if eof => Parsed::Invalid(data.len()),
                    None => Parsed::Incomplete,
                };
            }
        }
    }
}

fn decode(mut bytes: &[u8], encoding: Encoding, escaped: bool, output: &mut String) {
    if escaped {
        while let Some(quote) = memchr(b'"', bytes) {
            decode(&bytes[..=quote], encoding, false, output);
            bytes = &bytes[quote + 2..];
        }
    }
    match (std::str::from_utf8(bytes), encoding) {
        (Ok(text), _) if text.is_ascii() => output.push_str(text),
        (_, Encoding::Utf8) => output.push_str(&String::from_utf8_lossy(bytes)),
        (_, Encoding::Latin1) => output.extend(bytes.iter().map(|&byte| char::from(byte))),
        (_, Encoding::Cp1252) => output.extend(bytes.iter().map(|&byte| match byte {
            0x80..=0x9f => CP1252[usize::from(byte - 0x80)],
            _ => char::from(byte),
        })),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(input: &[u8]) -> (Vec<String>, u64) {
        let mut reader = CsvReader::new(input, RECEITA, 2);
        let mut rows = Vec::new();
        while let Some(record) = reader.next().unwrap() {
            rows.push([0, 1].map(|column| record.get(column).unwrap_or_default()).join("|"));
        }
        (rows, reader.skipped)
    }

    #[test]
    fn reads_quotes_escapes_newlines_and_cp1252() {
        let (rows, skipped) = read(b"\"a\";\"S\xc3O \x80\"\n\"x \"\"y\"\" z\";\"l1\nl2\"\r\nplain;\n\"end\";\"\"");
        assert_eq!(rows, ["a|SÃO €", "x \"y\" z|l1\nl2", "plain|", "end|"]);
        assert_eq!(skipped, 0);
    }

    #[test]
    fn skips_malformed_lines_and_recovers() {
        let (rows, skipped) = read(b"\"1\";\"2\";\"3\"\n\n\"so uma\"\n\"a\"b;\"c\"\n\"ok\";\"1\"\n");
        assert_eq!(rows, ["ok|1"]);
        assert_eq!(skipped, 3);
    }

    /// Lê o CSV em pedaços de `size` bytes; None se algum corte caiu no meio de um registro.
    fn read_split(input: &[u8], size: u64) -> Option<(Vec<String>, u64)> {
        let (mut rows, mut skipped) = (Vec::new(), 0);
        for range in split(&mut std::io::Cursor::new(input), size).unwrap() {
            let mut reader = CsvReader::new(&input[range.start as usize..range.end as usize], RECEITA, 2);
            while let Some(record) = reader.next().unwrap() {
                rows.push([0, 1].map(|column| record.get(column).unwrap_or_default()).join("|"));
            }
            if reader.truncated && range.end < input.len() as u64 {
                return None;
            }
            skipped += reader.skipped;
        }
        Some((rows, skipped))
    }

    #[test]
    fn splitting_reads_the_same_records_or_reports_a_bad_cut() {
        let clean = b"\"a\";\"1\"\n\"b\";\"l1\nl2\"\n\"x\"y;\"2\"\n\n\"c\";\"q \"\"z\"\"\"\n\"d\";\"4\"";
        let tricky = b"\"a\";\"1\"\n\"b\";\"x \"\"\n\"\" y\"\n\"c\";\"3\"\n";
        let mut bad_cuts = 0;
        for (input, size) in [&clean[..], &tricky[..]].into_iter().flat_map(|input| (1..60).map(move |size| (input, size))) {
            match read_split(input, size) {
                Some(result) => assert_eq!(result, read(input), "{size}"),
                None => bad_cuts += 1,
            }
        }
        assert!(read_split(clean, 10).is_some() && split(&mut std::io::Cursor::new(clean), 10).unwrap().len() > 2);
        assert!(bad_cuts > 0);
    }
}
