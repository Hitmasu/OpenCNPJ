//! Aplica o lgpd.json ao release já publicado, alterando só os registros dos CNPJs listados.
//!
//! Os shards locais do release espelham o que está publicado e só são trocados no fim: se algo falhar no meio, a próxima
//! execução encontra as mesmas pendências e refaz tudo.
use crate::archive;
use crate::bigquery;
use crate::bq;
use crate::config::Config;
use crate::pipeline::published_info;
use crate::publish::{self, DATA, INDEX};
use crate::rclone::Remote;
use crate::shard_writer::read_index;
use crate::shards::Exporter;
use anyhow::{Context, Result, ensure};
use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::Path;

type Records = BTreeMap<String, String>;

pub fn run(cfg: &Config) -> Result<()> {
    let remote = Remote(&cfg.rclone);
    let mut info = published_info(&remote)?;
    let release = info.storage_release_id.clone();
    let month = info.datasets.receita.source_snapshot_month.clone().context("info.json publicado sem source_snapshot_month.")?;
    let release_dir = publish::release_dir(cfg, &month, &release);
    let (shard_dir, staging) = (release_dir.join("shards"), release_dir.join("lgpd"));
    crate::remove_dir(&staging)?;
    fs::create_dir_all(&shard_dir)?;
    fs::create_dir_all(&staging)?;

    println!("Comparando o lgpd.json com o release {release} ({month})");
    let mut changed = Records::new();
    let mut shards = Vec::new();
    for (prefix, records) in expected(cfg, &cfg.paths.parquet_dir.join(&month))? {
        let [data, index] = [DATA, INDEX].map(|suffix| format!("{prefix}{suffix}"));
        for name in [&data, &index] {
            if !shard_dir.join(name).exists() {
                remote.download(&format!("{}/{name}", publish::base_path(&release)), &shard_dir.join(name))?;
            }
        }
        let staged = staging.join(&data);
        let patched = patch(&shard_dir.join(&data), &shard_dir.join(&index), &staged, records)?;
        if !patched.is_empty() {
            changed.extend(patched);
            shards.push(staged);
        }
    }

    if changed.is_empty() {
        println!("O release publicado já está de acordo com o lgpd.json");
    } else {
        let cnpjs: Vec<String> = changed.keys().cloned().collect();
        println!("Atualizando {}", cnpjs.join(", "));
        for shard in &shards {
            let name = shard.file_name().unwrap().to_string_lossy();
            remote.upload(shard, &format!("{}/{name}", publish::base_path(&release)), true)?;
        }
        if cfg.big_query.enabled {
            let parquet = staging.join("receita.parquet");
            bigquery::records(cfg, &changed, &parquet)?;
            let table = bq::Table { name: bq::RECEITA.to_owned(), files: vec![parquet] };
            bq::publish(&cfg.big_query, &format!("lgpd_{release}"), &[table], Some(&cnpjs))?;
        }
        let zip = &mut info.datasets.receita.zip;
        if zip.zip_available {
            println!("Atualizando o ZIP");
            let local = release_dir.join("data.zip");
            if !local.exists() {
                remote.download(&publish::zip_path("receita"), &local)?;
            }
            (zip.zip_size, zip.zip_md5checksum) = archive::replace(&local, &shards)?;
            remote.upload(&local, &publish::zip_path("receita"), true)?;
        }
    }

    // Gravado mesmo sem pendências: o deploy embute este arquivo no Worker, e a cópia local do release da base fica
    // defasada a cada publicação só de módulos.
    let path = release_dir.join("info.json");
    fs::write(&path, serde_json::to_vec(&info)?)?;
    if !changed.is_empty() {
        remote.upload(&path, "info.json", true)?;
        for shard in &shards {
            fs::rename(shard, shard_dir.join(shard.file_name().unwrap()))?;
        }
    }
    crate::remove_dir(&staging)?;
    println!("LGPD aplicada: {} CNPJs atualizados", changed.len());
    Ok(())
}

/// Como os registros dos CNPJs listados devem ficar, por shard.
fn expected(cfg: &Config, parquet_dir: &Path) -> Result<BTreeMap<String, Records>> {
    ensure!(parquet_dir.exists(), "{} não existe; rode na máquina que gerou o release publicado", parquet_dir.display());
    let exporter = Exporter::new(parquet_dir)?;
    let mut shards: BTreeMap<String, Records> = BTreeMap::new();
    for cnpj in exporter.lgpd.keys() {
        shards.entry(cnpj[..cfg.shards.prefix_length].to_owned()).or_default().insert(cnpj.clone(), String::new());
    }
    let available = exporter.prefixes()?;
    for (prefix, records) in &mut shards {
        if available.contains(prefix) {
            exporter.each_record(prefix, |cnpj, write| {
                if let Some(record) = records.get_mut(cnpj).filter(|record| record.is_empty()) {
                    let mut json = Vec::new();
                    write(&mut json);
                    *record = String::from_utf8(json)?;
                }
                Ok(())
            })?;
        }
        records.retain(|cnpj, json| {
            if json.is_empty() {
                println!("{cnpj} não existe na base; ignorado");
            }
            !json.is_empty()
        });
    }
    shards.retain(|_, records| !records.is_empty());
    Ok(shards)
}

/// Grava em `staged` uma cópia do shard com os registros divergentes trocados, e devolve esses registros. Sem divergência,
/// nada é gravado. Cada registro ocupa os mesmos bytes do anterior, completado com espaços: o índice binário, que também
/// vai nos assets do Worker, continua válido.
fn patch(data: &Path, index: &Path, staged: &Path, records: Records) -> Result<Records> {
    let index = read_index(index)?;
    let mut shard = File::open(data)?;
    let mut patches = Vec::new();
    let mut changed = Records::new();
    for (cnpj, json) in records {
        let entry = index.iter().find(|(key, ..)| key == cnpj.as_bytes());
        let (_, offset, length) = *entry.with_context(|| format!("{cnpj} não está no índice publicado"))?;
        ensure!(
            json.len() < length as usize,
            "O registro novo de {cnpj} não cabe no publicado. Restaurar campos suprimidos exige um release completo."
        );
        let mut line = json.clone().into_bytes();
        line.resize(length as usize - 1, b' ');
        line.push(b'\n');
        let mut published = vec![0; line.len()];
        shard.seek(SeekFrom::Start(offset))?;
        shard.read_exact(&mut published)?;
        if published != line {
            patches.push((offset, line));
            changed.insert(cnpj, json);
        }
    }
    if !patches.is_empty() {
        fs::copy(data, staged)?;
        let mut staged = File::options().write(true).open(staged)?;
        for (offset, line) in patches {
            staged.seek(SeekFrom::Start(offset))?;
            staged.write_all(&line)?;
        }
    }
    Ok(changed)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::shard_writer::ShardWriter;
    use std::path::PathBuf;

    const CNPJ: &str = "12345678000199";

    fn apply(dir: &Path, json: &str) -> Result<(Records, PathBuf)> {
        let [data, index, staged] = ["123.ndjson", "123.index.bin", "staged"].map(|name| dir.join(name));
        Ok((patch(&data, &index, &staged, Records::from([(CNPJ.to_owned(), json.to_owned())]))?, staged))
    }

    #[test]
    fn keeps_the_size_of_the_published_record() {
        let dir = crate::tests::temp_dir("lgpd");
        let mut writer = ShardWriter::create(&dir, "123", None).unwrap();
        for (cnpj, json) in [("12345678000100", "{\"a\":1}"), (CNPJ, "{\"nome\":\"X\"}"), ("12345678000270", "{\"b\":2}")] {
            writer.record(cnpj, |output| Ok(output.extend_from_slice(json.as_bytes()))).unwrap();
        }
        writer.finish().unwrap();

        let (changed, staged) = apply(&dir, "{\"nome\":\"X\"}").unwrap();
        assert!(changed.is_empty() && !staged.exists());

        let (changed, staged) = apply(&dir, "{\"nome\":\"\"}").unwrap();
        assert_eq!(changed[CNPJ], "{\"nome\":\"\"}");
        assert_eq!(fs::read_to_string(&staged).unwrap(), "{\"a\":1}\n{\"nome\":\"\"} \n{\"b\":2}\n");

        // Já aplicado: comparar de novo não acha diferença.
        fs::rename(staged, dir.join("123.ndjson")).unwrap();
        assert!(apply(&dir, "{\"nome\":\"\"}").unwrap().0.is_empty());

        assert!(apply(&dir, "{\"nome\":\"maior que antes\"}").is_err());
    }
}
