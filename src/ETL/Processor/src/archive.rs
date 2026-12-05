//! data.zip com os shards .ndjson. Cada shard é comprimido em memória por quem o gera (~11% do tamanho) e o
//! arquivo final só recebe os bytes prontos, em ordem de nome, com o MD5 calculado durante a gravação.
use anyhow::Result;
use md5::{Digest, Md5};
use std::fs::File;
use std::io::{self, BufWriter, Cursor, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use zip::write::SimpleFileOptions;
use zip::{CompressionMethod, ZipArchive, ZipWriter};

pub type Entry = ZipWriter<Cursor<Vec<u8>>>;

pub fn entry(prefix: &str) -> Result<Entry> {
    let mut entry = ZipWriter::new(Cursor::new(Vec::new()));
    let options =
        SimpleFileOptions::default().compression_method(CompressionMethod::Deflated).compression_level(Some(6)).large_file(true);
    entry.start_file(format!("{prefix}.ndjson"), options)?;
    Ok(entry)
}

/// Comprime um shard que já está no disco.
pub fn entry_from_file(path: &Path) -> Result<Entry> {
    let mut entry = entry(&path.file_stem().unwrap().to_string_lossy())?;
    io::copy(&mut File::open(path)?, &mut entry)?;
    Ok(entry)
}

/// Troca os shards do ZIP que têm o mesmo nome destes arquivos, sem recomprimir os demais.
pub fn replace(path: &Path, shards: &[PathBuf]) -> Result<(u64, String)> {
    let mut current = ZipArchive::new(File::open(path)?)?;
    let mut archive = Archive::create(path)?;
    for index in 0..current.len() {
        let entry = current.by_index_raw(index)?;
        match shards.iter().find(|shard| shard.file_name().is_some_and(|name| name == entry.name())) {
            Some(shard) => archive.append(entry_from_file(shard)?.finish()?.into_inner())?,
            None => archive.output.raw_copy_file(entry)?,
        }
    }
    archive.finish()
}

/// Tamanho e MD5 de um arquivo pronto.
pub fn checksum(path: &Path) -> Result<(u64, String)> {
    let mut hash = Md5::new();
    let size = io::copy(&mut File::open(path)?, &mut hash)?;
    Ok((size, format!("{:x}", hash.finalize())))
}

pub struct Archive {
    path: PathBuf,
    output: ZipWriter<HashingFile>,
}

impl Archive {
    pub fn create(path: &Path) -> Result<Self> {
        let file = BufWriter::with_capacity(1 << 20, File::create(crate::suffixed(path, ".tmp"))?);
        Ok(Self { path: path.to_owned(), output: ZipWriter::new(HashingFile { file, hash: Md5::new(), position: 0 }) })
    }

    pub fn append(&mut self, compressed: Vec<u8>) -> Result<()> {
        self.output.raw_copy_file(ZipArchive::new(Cursor::new(compressed))?.by_index_raw(0)?)?;
        Ok(())
    }

    /// Só aqui o data.zip aparece com o nome final: uma execução interrompida não deixa ZIP truncado.
    pub fn finish(self) -> Result<(u64, String)> {
        let mut output = self.output.finish()?;
        output.flush()?;
        crate::commit(&crate::suffixed(&self.path, ".tmp"), &self.path)?;
        Ok((output.position, format!("{:x}", output.hash.finalize())))
    }
}

struct HashingFile {
    file: BufWriter<File>,
    hash: Md5,
    position: u64,
}

impl Write for HashingFile {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let written = self.file.write(bytes)?;
        self.hash.update(&bytes[..written]);
        self.position += written as u64;
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.file.flush()
    }
}

impl Seek for HashingFile {
    // Copiando entradas prontas o ZipWriter só consulta a posição; voltar atrás invalidaria o MD5.
    fn seek(&mut self, target: SeekFrom) -> io::Result<u64> {
        match target {
            SeekFrom::Current(0) | SeekFrom::End(0) => Ok(self.position),
            SeekFrom::Start(position) if position == self.position => Ok(self.position),
            _ => Err(io::Error::other("ZIP deve ser gravado em sequência")),
        }
    }
}
