//! Datas no formato "O" do .NET (sete casas decimais, +00:00), em UTC. Ele entra no cálculo das versões de origem e nos
//! JSONs que já estão publicados, então mudar o formato republicaria todos os módulos.
use anyhow::{Context, Result};
use jiff::tz::TimeZone;
use jiff::{Timestamp, civil};
use serde::{Deserialize, Deserializer, Serializer};

pub fn iso(time: Timestamp) -> String {
    format!("{}.{:07}+00:00", time.strftime("%Y-%m-%dT%H:%M:%S"), time.subsec_nanosecond() / 100)
}

/// Data com fuso; sem ele, vale UTC.
pub fn parse(value: &str) -> Result<Timestamp> {
    let value = value.trim();
    value
        .parse()
        .or_else(|_| value.parse::<civil::DateTime>().and_then(|date| date.to_zoned(TimeZone::UTC)).map(|date| date.timestamp()))
        .with_context(|| format!("data inválida: {value}"))
}

/// Data de cabeçalho HTTP. Ausente ou ilegível vira None: ela só serve para evitar downloads repetidos.
pub fn http(value: Option<&str>) -> Option<Timestamp> {
    jiff::fmt::rfc2822::parse(value?).ok().map(|date| date.timestamp())
}

/// Mês corrente no fuso da máquina (variável TZ), como `2026-11`.
pub fn current_month() -> String {
    jiff::Zoned::now().strftime("%Y-%m").to_string()
}

pub fn is_month(value: &str) -> bool {
    value.len() == 7 && format!("{value}-01").parse::<civil::Date>().is_ok()
}

pub fn serialize<S: Serializer>(time: &Timestamp, serializer: S) -> Result<S::Ok, S::Error> {
    serializer.serialize_str(&iso(*time))
}

pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Timestamp, D::Error> {
    parse(&String::deserialize(deserializer)?).map_err(serde::de::Error::custom)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_and_writes_the_formats_in_use() {
        for (value, expected) in [
            ("2026-11-16T12:00:00+00:00", "2026-11-16T12:00:00.0000000+00:00"),
            ("2026-11-16T09:00:00.5-03:00", "2026-11-16T12:00:00.5000000+00:00"),
            ("2026-11-16T12:00:00.1234567Z", "2026-11-16T12:00:00.1234567+00:00"),
            ("2026-11-16T12:00:00.123456", "2026-11-16T12:00:00.1234560+00:00"),
        ] {
            assert_eq!(iso(parse(value).unwrap()), expected);
        }
        assert!(parse("16/11/2026").is_err());
        assert_eq!(iso(http(Some("Mon, 16 Nov 2026 12:00:00 GMT")).unwrap()), "2026-11-16T12:00:00.0000000+00:00");
        assert!(http(Some("ontem")).is_none() && http(None).is_none());
        assert!(is_month("2026-11") && !is_month("2026-13") && !is_month("2026-1") && !is_month("temp"));
    }
}
