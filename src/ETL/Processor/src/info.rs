//! info.json: o que está publicado. É lido pelo Worker, pelo deploy.sh e pelo próprio ETL no ciclo seguinte.
use crate::dates;
use jiff::Timestamp;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Serialize, Deserialize)]
pub struct Info {
    pub total: u64,
    pub last_updated: String,
    pub shard_prefix_length: usize,
    pub shard_count: usize,
    pub storage_release_id: String,
    pub datasets: Datasets,
    shard_index_distribution: String,
    shard_format: String,
    zip_layout: String,
    cnpj_type: String,
}

#[derive(Serialize, Deserialize)]
pub struct Datasets {
    pub receita: Receita,
    #[serde(flatten)]
    pub modules: BTreeMap<String, Module>,
}

#[derive(Serialize, Deserialize)]
pub struct Receita {
    storage_release_id: String,
    updated_at: String,
    /// Mês da base, que pode ser anterior ao de `last_updated`.
    pub source_snapshot_month: Option<String>,
    record_count: u64,
    #[serde(flatten)]
    pub zip: Zip,
}

#[derive(Serialize, Deserialize, Clone)]
pub struct Module {
    pub json_property_name: String,
    /// Release dos shards; nos módulos em segmentos, do roteamento.
    pub storage_release_id: String,
    pub schema_version: String,
    pub source_version: String,
    #[serde(with = "dates")]
    pub updated_at: Timestamp,
    pub record_count: u64,
    #[serde(flatten)]
    pub zip: Zip,
    pub routing_release_id: Option<String>,
    pub segment_collection_property: Option<String>,
    pub segments: Option<Vec<Segment>>,
}

#[derive(Serialize, Deserialize, Clone)]
pub struct Segment {
    pub id: String,
    pub source_version: String,
    #[serde(with = "dates")]
    pub updated_at: Timestamp,
    pub record_count: u64,
    pub storage_release_id: String,
    #[serde(flatten)]
    pub zip: Zip,
}

#[derive(Serialize, Deserialize, Clone, Default)]
pub struct Zip {
    pub zip_available: bool,
    pub zip_size: u64,
    pub zip_url: String,
    pub zip_md5checksum: String,
}

impl Info {
    /// Base nova, ainda sem os módulos.
    pub fn new(release: &str, month: &str, total: u64, shard_count: usize, shard_prefix_length: usize, zip: Zip) -> Self {
        let last_updated = dates::iso(Timestamp::now()).replace("+00:00", "Z");
        Self {
            total,
            last_updated: last_updated.clone(),
            shard_prefix_length,
            shard_count,
            storage_release_id: release.to_owned(),
            datasets: Datasets {
                receita: Receita {
                    storage_release_id: release.to_owned(),
                    updated_at: last_updated,
                    source_snapshot_month: Some(month.to_owned()),
                    record_count: total,
                    zip,
                },
                modules: BTreeMap::new(),
            },
            shard_index_distribution: "r2".to_owned(),
            shard_format: "ndjson+binary-index".to_owned(),
            zip_layout: String::new(),
            cnpj_type: "string".to_owned(),
        }
    }

    pub fn set_modules(&mut self, modules: BTreeMap<String, Module>) {
        let segmented = modules.values().any(|module| module.segments.is_some());
        self.zip_layout = if segmented { "per-dataset-segments-v2" } else { "per-dataset-shards-v1" }.to_owned();
        self.datasets.modules = modules;
    }

    /// Alguma parte do que está publicado é deste release.
    pub fn uses(&self, release: &str) -> bool {
        let segments = |module: &Module| module.segments.iter().flatten().any(|segment| segment.storage_release_id == release);
        self.storage_release_id == release
            || self.datasets.modules.values().any(|module| module.storage_release_id == release || segments(module))
    }

    /// Mês da base publicada. `last_updated` é a data da publicação, usada só nas bases anteriores ao campo do mês.
    pub fn month(&self) -> Option<&str> {
        let month = self.datasets.receita.source_snapshot_month.as_deref();
        month.or_else(|| self.last_updated.get(..7)).filter(|month| dates::is_month(month))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Trecho do info.json publicado pelo ETL anterior.
    const PUBLISHED: &str = concat!(
        r#"{"total":74361796,"last_updated":"2026-11-17T19:30:37.6310295Z","shard_prefix_length":3,"shard_count":987,"#,
        r#""storage_release_id":"15e89e4e37fd5b7a","datasets":{"receita":{"storage_release_id":"15e89e4e37fd5b7a","#,
        r#""updated_at":"2026-11-17T19:30:37.6310295Z","source_snapshot_month":"2026-10","record_count":74361796,"#,
        r#""zip_available":true,"zip_size":14509506395,"zip_url":"https://file.opencnpj.org/releases/receita/data.zip","#,
        r#""zip_md5checksum":"a591b5686bf16e8a5c5b4dd9d5c2eb4b"},"ceis":{"json_property_name":"ceis","#,
        r#""storage_release_id":"483053a1e8e30c53","schema_version":"1","source_version":"e0","#,
        r#""updated_at":"2026-12-03T21:26:22.0000000+00:00","record_count":120,"zip_available":false,"zip_size":0,"#,
        r#""zip_url":"","zip_md5checksum":"","routing_release_id":null,"segment_collection_property":null,"segments":null},"#,
        r#""contratos":{"json_property_name":"contratos","storage_release_id":"r","schema_version":"1","source_version":"c0","#,
        r#""updated_at":"2026-11-25T01:52:28.0000000+00:00","record_count":7,"zip_available":false,"zip_size":0,"#,
        r#""zip_url":"","zip_md5checksum":"","routing_release_id":"r","segment_collection_property":"contratos","segments":["#,
        r#"{"id":"2013","source_version":"9d","updated_at":"2026-08-10T02:42:16.5580375+00:00","record_count":7,"#,
        r#""storage_release_id":"s","zip_available":true,"zip_size":9,"zip_url":"u","zip_md5checksum":"m"}]}},"#,
        r#""shard_index_distribution":"r2","shard_format":"ndjson+binary-index","zip_layout":"per-dataset-segments-v2","#,
        r#""cnpj_type":"string"}"#,
    );

    #[test]
    fn reads_and_writes_the_published_format() {
        let info: Info = serde_json::from_str(PUBLISHED).unwrap();
        assert_eq!(info.month(), Some("2026-10"));
        assert_eq!(serde_json::to_string(&info).unwrap(), PUBLISHED);
    }
}
