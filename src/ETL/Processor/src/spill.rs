//! Espalha registros em arquivos temporários (LZ4, gravação sequencial), para processar uma fração dos dados por vez.
//!
//! Cada bloco leva uma etiqueta. Quem grava em paralelo usa etiquetas distintas e a leitura devolve os blocos por
//! etiqueta, então o resultado não depende de qual thread terminou antes.
use anyhow::{Context, Result, ensure};
use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::Write;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;

/// Memória dos buffers de cada gravador, dividida entre os destinos.
const WRITER_MEMORY: usize = 32 << 20;

pub struct Spill {
    dir: PathBuf,
    files: Vec<Mutex<File>>,
}

impl Spill {
    pub fn create(dir: &Path, files: usize) -> Result<Self> {
        fs::create_dir_all(dir)?;
        let files = (0..files).map(|file| Ok(Mutex::new(File::create(path(dir, file))?))).collect::<Result<_>>()?;
        Ok(Self { dir: dir.to_owned(), files })
    }

    /// Gravador das etiquetas `first_tag..first_tag + tags`.
    pub fn writer(&self, first_tag: usize, tags: usize) -> Writer<'_> {
        let buffers = vec![Vec::new(); self.files.len() * tags];
        Writer { spill: self, first_tag, tags, block_size: WRITER_MEMORY / buffers.len(), buffers }
    }

    /// Lê e apaga um arquivo.
    pub fn take(&self, file: usize) -> Result<Blocks> {
        let path = path(&self.dir, file);
        let data = fs::read(&path)?;
        fs::remove_file(path)?;
        let mut tags: BTreeMap<usize, Vec<Range<usize>>> = BTreeMap::new();
        let mut position = 0;
        while position < data.len() {
            let header = data.get(position..position + 8).context("bloco temporário truncado")?;
            let [tag, length] = [&header[..4], &header[4..]].map(|raw| u32::from_le_bytes(raw.try_into().unwrap()) as usize);
            position += 8 + length;
            ensure!(position <= data.len(), "bloco temporário truncado");
            tags.entry(tag).or_default().push(position - length..position);
        }
        Ok(Blocks { data, tags })
    }
}

fn path(dir: &Path, file: usize) -> PathBuf {
    dir.join(format!("{file:03}.spill"))
}

pub struct Blocks {
    data: Vec<u8>,
    pub tags: BTreeMap<usize, Vec<Range<usize>>>,
}

impl Blocks {
    /// Registros dos blocos, um após o outro.
    pub fn records<'a>(&self, blocks: impl IntoIterator<Item = &'a Range<usize>>) -> Result<Vec<u8>> {
        let mut records = Vec::new();
        for block in blocks {
            records.extend_from_slice(&lz4_flex::block::decompress_size_prepended(&self.data[block.clone()])?);
        }
        Ok(records)
    }
}

pub struct Writer<'a> {
    spill: &'a Spill,
    first_tag: usize,
    tags: usize,
    block_size: usize,
    buffers: Vec<Vec<u8>>,
}

impl Writer<'_> {
    /// `tag` é relativa à primeira etiqueta do gravador.
    pub fn push(&mut self, file: usize, tag: usize, record: &[u8]) -> Result<()> {
        let index = file * self.tags + tag;
        self.buffers[index].extend_from_slice(record);
        if self.buffers[index].len() >= self.block_size { self.flush(index) } else { Ok(()) }
    }

    fn flush(&mut self, index: usize) -> Result<()> {
        let buffer = &mut self.buffers[index];
        let mut block = ((self.first_tag + index % self.tags) as u32).to_le_bytes().to_vec();
        let compressed = lz4_flex::block::compress_prepend_size(buffer);
        block.extend_from_slice(&(compressed.len() as u32).to_le_bytes());
        block.extend_from_slice(&compressed);
        buffer.clear();
        Ok(self.spill.files[index / self.tags].lock().unwrap().write_all(&block)?)
    }

    pub fn finish(mut self) -> Result<()> {
        (0..self.buffers.len())
            .filter(|&index| !self.buffers[index].is_empty())
            .collect::<Vec<_>>()
            .into_iter()
            .try_for_each(|index| self.flush(index))
    }
}

/// Campo de registro: tamanho u32 LE e os bytes em UTF-8.
pub fn push_field(record: &mut Vec<u8>, value: &[u8]) {
    record.extend_from_slice(&(value.len() as u32).to_le_bytes());
    record.extend_from_slice(value);
}

pub struct Cursor<'a> {
    pub records: &'a [u8],
    pub position: usize,
}

impl<'a> Cursor<'a> {
    pub fn field(&mut self) -> &'a str {
        let start = self.position + 4;
        let length = u32::from_le_bytes(self.records[self.position..start].try_into().unwrap()) as usize;
        self.position = start + length;
        std::str::from_utf8(&self.records[start..self.position]).expect("registro gravado em UTF-8")
    }
}

/// Executa `task(0..count)` em até `workers` threads e devolve os resultados em ordem. Para no primeiro erro.
pub fn parallel<T: Send>(workers: usize, count: usize, task: impl Fn(usize) -> Result<T> + Sync) -> Result<Vec<T>> {
    let next = AtomicUsize::new(0);
    let mut results: Vec<(usize, T)> = thread::scope(|scope| {
        let handles: Vec<_> = (0..workers.min(count))
            .map(|_| {
                scope.spawn(|| -> Result<Vec<(usize, T)>> {
                    let mut results = Vec::new();
                    loop {
                        let index = next.fetch_add(1, Ordering::Relaxed);
                        if index >= count {
                            return Ok(results);
                        }
                        match task(index) {
                            Ok(result) => results.push((index, result)),
                            Err(error) => {
                                next.store(count, Ordering::Relaxed);
                                return Err(error);
                            }
                        }
                    }
                })
            })
            .collect();
        handles.into_iter().map(|handle| handle.join().unwrap()).collect::<Result<Vec<_>>>()
    })?
    .into_iter()
    .flatten()
    .collect();
    results.sort_by_key(|(index, _)| *index);
    Ok(results.into_iter().map(|(_, result)| result).collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parallel_writers_read_back_in_tag_order() {
        let dir = crate::tests::temp_dir("spill");
        let spill = Spill::create(&dir, 2).unwrap();
        let mut later = spill.writer(1, 1);
        let mut sooner = spill.writer(0, 1);
        later.push(1, 0, b"c").unwrap();
        later.finish().unwrap();
        sooner.push(1, 0, b"a").unwrap();
        sooner.push(1, 0, b"b").unwrap();
        sooner.finish().unwrap();
        let blocks = spill.take(1).unwrap();
        assert_eq!(blocks.records(blocks.tags.values().flatten()).unwrap(), b"abc");
        assert!(spill.take(0).unwrap().tags.is_empty());
        fs::remove_dir_all(dir).unwrap();
        assert!(parallel(2, 3, |index| if index == 1 { anyhow::bail!("x") } else { Ok(index) }).is_err());
        assert_eq!(parallel(2, 3, Ok).unwrap(), [0, 1, 2]);
    }
}
