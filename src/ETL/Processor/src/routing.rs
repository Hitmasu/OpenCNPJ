//! Índice de roteamento OCR1 dos módulos em segmentos: para cada CNPJ, em que segmentos (e em que trecho do shard) ele
//! aparece. É refeito a partir do anterior, porque os shards dos segmentos que não mudaram não ficam no disco.
use crate::shard_writer::{Cnpj, read_index};
use anyhow::{Context, Result, ensure};
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

const MAGIC: &[u8] = b"OCR1";
pub const SUFFIX: &str = ".routing.bin";

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct Reference {
    segment: String,
    offset: u64,
    length: u32,
}

type Routes = BTreeMap<Cnpj, Vec<Reference>>;

/// Parte do índice em `previous`, tira os segmentos `removed` e põe os shards de `added`, no lugar dos que tinham o mesmo
/// nome. Devolve os arquivos gerados em `output`.
pub fn build(
    previous: Option<&Path>,
    removed: &[String],
    added: &BTreeMap<String, PathBuf>,
    output: &Path,
) -> Result<Vec<String>> {
    ensure!(added.keys().all(|id| (1..=255).contains(&id.len())), "O identificador do segmento deve ocupar de 1 a 255 bytes.");
    let mut prefixes = BTreeSet::new();
    for (dir, suffix) in
        previous.map(|dir| (dir, SUFFIX)).into_iter().chain(added.values().map(|dir| (dir.as_path(), ".index.bin")))
    {
        for path in crate::list_files(dir, suffix)? {
            prefixes.insert(path.file_name().unwrap().to_string_lossy().trim_end_matches(suffix).to_owned());
        }
    }

    // Só aparece completo, porque o próximo release parte dele.
    let partial = crate::suffixed(output, ".tmp");
    crate::remove_dir(&partial)?;
    fs::create_dir_all(&partial)?;
    let mut files = Vec::new();
    for prefix in prefixes {
        let name = format!("{prefix}{SUFFIX}");
        let mut routes = Routes::new();
        if let Some(path) = previous.map(|dir| dir.join(&name)).filter(|path| path.exists()) {
            routes = decode(&fs::read(&path)?).with_context(|| path.display().to_string())?;
            for references in routes.values_mut() {
                references.retain(|reference| !removed.contains(&reference.segment) && !added.contains_key(&reference.segment));
            }
        }
        for (id, dir) in added {
            let index = dir.join(format!("{prefix}.index.bin"));
            if index.exists() {
                for (cnpj, offset, length) in read_index(&index)? {
                    routes.entry(cnpj).or_default().push(Reference { segment: id.clone(), offset, length });
                }
            }
        }
        routes.retain(|_, references| !references.is_empty());
        if !routes.is_empty() {
            routes.values_mut().for_each(join_adjacent);
            fs::write(partial.join(&name), encode(&routes)?)?;
            files.push(name);
        }
    }
    crate::remove_dir(output)?;
    crate::commit(&partial, output)?;
    Ok(files)
}

/// Registros do mesmo CNPJ que estão em sequência no shard viram uma leitura só.
fn join_adjacent(references: &mut Vec<Reference>) {
    references.sort_unstable();
    references.dedup_by(|next, last| {
        let joined = last.length.checked_add(next.length);
        let adjacent = last.segment == next.segment && last.offset + u64::from(last.length) == next.offset;
        if let (true, Some(length)) = (adjacent, joined) {
            last.length = length;
        }
        adjacent && joined.is_some()
    });
}

fn encode(routes: &Routes) -> Result<Vec<u8>> {
    let mut bytes = Vec::with_capacity(8 + routes.len() * 40);
    bytes.extend_from_slice(MAGIC);
    bytes.extend_from_slice(&u32::try_from(routes.len())?.to_le_bytes());
    for (cnpj, references) in routes {
        bytes.extend_from_slice(cnpj);
        bytes.extend_from_slice(&u16::try_from(references.len())?.to_le_bytes());
        for reference in references {
            bytes.push(u8::try_from(reference.segment.len())?);
            bytes.extend_from_slice(reference.segment.as_bytes());
            bytes.extend_from_slice(&reference.offset.to_le_bytes());
            bytes.extend_from_slice(&reference.length.to_le_bytes());
        }
    }
    Ok(bytes)
}

fn decode(bytes: &[u8]) -> Result<Routes> {
    let mut rest = bytes.strip_prefix(MAGIC).context("índice de roteamento inválido")?;
    let mut take = |length: usize| -> Result<&[u8]> {
        let (head, tail) = rest.split_at_checked(length).context("índice de roteamento truncado")?;
        rest = tail;
        Ok(head)
    };
    let mut routes = Routes::new();
    for _ in 0..u32::from_le_bytes(take(4)?.try_into()?) {
        let cnpj = take(14)?.try_into()?;
        let mut references = Vec::new();
        for _ in 0..u16::from_le_bytes(take(2)?.try_into()?) {
            let length = take(1)?[0].into();
            references.push(Reference {
                segment: String::from_utf8(take(length)?.to_owned())?,
                offset: u64::from_le_bytes(take(8)?.try_into()?),
                length: u32::from_le_bytes(take(4)?.try_into()?),
            });
        }
        routes.insert(cnpj, references);
    }
    ensure!(rest.is_empty(), "sobram bytes no índice de roteamento");
    Ok(routes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::shard_writer::ShardWriter;

    const A: &str = "12345678000199";
    const B: &str = "12345678000270";

    /// Shard 123 com um registro de 2 bytes por CNPJ.
    fn segment(dir: &Path, name: &str, cnpjs: &[&str]) -> (String, PathBuf) {
        let shard_dir = dir.join(name);
        fs::create_dir_all(&shard_dir).unwrap();
        let mut writer = ShardWriter::create(&shard_dir, "123", None).unwrap();
        for cnpj in cnpjs {
            writer.record(cnpj, |output| Ok(output.push(b'x'))).unwrap();
        }
        writer.finish().unwrap();
        (name.to_owned(), shard_dir)
    }

    fn read(dir: &Path) -> Vec<(String, String, u64, u32)> {
        let routes = decode(&fs::read(dir.join("123.routing.bin")).unwrap()).unwrap();
        let row = |(cnpj, refs): (Cnpj, Vec<Reference>)| {
            refs.into_iter().map(move |item| (String::from_utf8(cnpj.to_vec()).unwrap(), item.segment, item.offset, item.length))
        };
        routes.into_iter().flat_map(row).collect()
    }

    #[test]
    fn updates_the_previous_index() {
        let dir = crate::tests::temp_dir("routing");
        let first =
            BTreeMap::from([segment(&dir, "2025", &[A, A, B]), segment(&dir, "2026-01", &[A]), segment(&dir, "2026-02", &[B])]);
        assert_eq!(build(None, &[], &first, &dir.join("r1")).unwrap(), ["123.routing.bin"]);
        let row = |cnpj: &str, segment: &str, offset, length| (cnpj.to_owned(), segment.to_owned(), offset, length);
        assert_eq!(
            read(&dir.join("r1")),
            [row(A, "2025", 0, 4), row(A, "2026-01", 0, 2), row(B, "2025", 4, 2), row(B, "2026-02", 0, 2)]
        );

        let changed = BTreeMap::from([segment(&dir, "2026-02", &[A, B])]);
        build(Some(&dir.join("r1")), &["2026-01".to_owned()], &changed, &dir.join("r2")).unwrap();
        assert_eq!(
            read(&dir.join("r2")),
            [row(A, "2025", 0, 4), row(A, "2026-02", 0, 2), row(B, "2025", 4, 2), row(B, "2026-02", 2, 2)]
        );

        build(Some(&dir.join("r2")), &[], &BTreeMap::new(), &dir.join("r2")).unwrap();
        assert_eq!(read(&dir.join("r2")).len(), 4);

        // Um CNPJ ou um prefixo sem mais referências some.
        let all = ["2025", "2026-02"].map(str::to_owned);
        assert!(build(Some(&dir.join("r2")), &all, &BTreeMap::new(), &dir.join("r3")).unwrap().is_empty());
        assert!(decode(b"OCR1\x01\0\0\0").is_err());
    }
}
