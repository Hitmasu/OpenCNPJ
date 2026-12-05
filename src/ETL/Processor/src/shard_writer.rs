//! Shard NDJSON + índice binário OCI1 (cabeçalho de 8 bytes; entradas cnpj[14], offset u64, tamanho u32, LE).
use crate::archive::Entry;
use anyhow::{Context, Result, ensure};
use std::fs::{self, File};
use std::io::Write;
use std::mem;
use std::path::{Path, PathBuf};

const CNPJ_LEN: usize = 14;
const HEADER_SIZE: usize = 8;
const ENTRY_SIZE: usize = CNPJ_LEN + 8 + 4;
const MAGIC: &[u8; 4] = b"OCI1";
const FLUSH_SIZE: usize = 1 << 20;
pub type Cnpj = [u8; CNPJ_LEN];

/// Grava em `.tmp` e só renomeia em `finish`.
pub struct ShardWriter {
    data_path: PathBuf,
    index_path: PathBuf,
    buffer: Vec<u8>,
    flushed: u64,
    entries: Vec<(Cnpj, u64, u32)>,
    /// Entrada do ZIP comprimida junto com a gravação, para não reler o shard depois.
    zip: Option<Entry>,
}

impl ShardWriter {
    pub fn create(dir: &Path, prefix: &str, zip: Option<Entry>) -> Result<Self> {
        let data_path = dir.join(format!("{prefix}.ndjson"));
        File::create(tmp(&data_path))?;
        Ok(Self {
            data_path,
            index_path: dir.join(format!("{prefix}.index.bin")),
            buffer: Vec::new(),
            flushed: 0,
            entries: Vec::new(),
            zip,
        })
    }

    /// `write` acrescenta o JSON do registro ao buffer, sem a quebra de linha.
    pub fn record(&mut self, cnpj: &str, write: impl FnOnce(&mut Vec<u8>) -> Result<()>) -> Result<()> {
        let key = cnpj.as_bytes().try_into().with_context(|| format!("CNPJ fora do padrão: {cnpj}"))?;
        let start = self.buffer.len();
        write(&mut self.buffer)?;
        self.buffer.push(b'\n');
        self.entries.push((key, self.flushed + start as u64, u32::try_from(self.buffer.len() - start)?));
        if self.buffer.len() >= FLUSH_SIZE {
            self.flush()?;
        }
        Ok(())
    }

    /// Grava e libera o buffer. O arquivo não fica aberto: um módulo alterna entre centenas de shards.
    pub fn flush(&mut self) -> Result<()> {
        let buffer = mem::take(&mut self.buffer);
        File::options().append(true).open(tmp(&self.data_path))?.write_all(&buffer)?;
        if let Some(zip) = &mut self.zip {
            zip.write_all(&buffer)?;
        }
        self.flushed += buffer.len() as u64;
        Ok(())
    }

    /// Devolve a entrada do ZIP, se houver. Shard sem registros não deixa arquivos.
    pub fn finish(mut self) -> Result<Option<Entry>> {
        self.flush()?;
        if self.entries.is_empty() {
            fs::remove_file(tmp(&self.data_path))?;
            return Ok(None);
        }

        self.entries.sort_unstable();
        let mut index = Vec::with_capacity(HEADER_SIZE + self.entries.len() * ENTRY_SIZE);
        index.extend_from_slice(MAGIC);
        index.extend_from_slice(&u32::try_from(self.entries.len())?.to_le_bytes());
        for (cnpj, offset, length) in &self.entries {
            index.extend_from_slice(cnpj);
            index.extend_from_slice(&offset.to_le_bytes());
            index.extend_from_slice(&length.to_le_bytes());
        }
        fs::write(tmp(&self.index_path), index)?;
        fs::rename(tmp(&self.data_path), &self.data_path)?;
        fs::rename(tmp(&self.index_path), &self.index_path)?;
        Ok(self.zip)
    }
}

/// O shard existe e tem todos os bytes do índice. Uma queda de energia pode deixar arquivos renomeados, mas vazios.
pub fn is_complete(data: &Path, index: &Path) -> bool {
    let end = read_index(index).map(|entries| entries.iter().map(|(_, offset, length)| offset + u64::from(*length)).max());
    matches!((end, fs::metadata(data)), (Ok(Some(end)), Ok(data)) if end == data.len())
}

pub fn read_index(path: &Path) -> Result<Vec<(Cnpj, u64, u32)>> {
    let bytes = fs::read(path)?;
    ensure!(bytes.len() >= HEADER_SIZE && bytes.starts_with(MAGIC), "Índice binário de shard inválido: {}", path.display());
    let count = u32::from_le_bytes(bytes[4..8].try_into()?) as usize;
    ensure!(bytes.len() == HEADER_SIZE + count * ENTRY_SIZE, "Tamanho inválido do índice binário de shard: {}", path.display());
    Ok(bytes[HEADER_SIZE..]
        .as_chunks::<ENTRY_SIZE>()
        .0
        .iter()
        .map(|entry| {
            (
                entry[..14].try_into().unwrap(),
                u64::from_le_bytes(entry[14..22].try_into().unwrap()),
                u32::from_le_bytes(entry[22..26].try_into().unwrap()),
            )
        })
        .collect())
}

fn tmp(path: &Path) -> PathBuf {
    crate::suffixed(path, ".tmp")
}
