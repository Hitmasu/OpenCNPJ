//! Acesso às fontes oficiais: listagem WebDAV, download retomável e extração dos ZIPs.
use crate::dates;
use crate::suffixed;
use anyhow::{Context, Result, bail, ensure};
use jiff::Timestamp;
use serde::{Deserialize, Serialize};
use std::fs::{self, File};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::thread;
use std::time::{Duration, Instant};
use ureq::{Agent, Response};
use zip::ZipArchive;

const ATTEMPTS: u64 = 3;
/// Sem receber nada por este tempo, a tentativa falha.
const INACTIVITY: Duration = Duration::from_secs(120);

const LIMITS: Limits = Limits { duration: Duration::from_secs(2 * 60 * 60), unknown_length: 16 << 30 };

struct Limits {
    /// De uma tentativa inteira, mesmo com dados chegando.
    duration: Duration,
    /// Tamanho máximo quando a fonte não informa nenhum.
    unknown_length: u64,
}

pub fn agent() -> Agent {
    ureq::AgentBuilder::new()
        .timeout_connect(Duration::from_secs(30))
        .timeout_read(INACTIVITY)
        .timeout_write(INACTIVITY)
        .user_agent("OpenCNPJ/1.0")
        .build()
}

pub fn length(response: &Response) -> Option<u64> {
    response.header("Content-Length")?.parse().ok()
}

// ---------- WebDAV ----------

pub struct Entry {
    /// Último trecho do endereço, como veio: não tem `/`, então serve de nome de arquivo.
    pub name: String,
    pub url: String,
    pub is_dir: bool,
    pub length: Option<u64>,
    pub etag: Option<String>,
    pub modified: Option<Timestamp>,
}

pub fn list(agent: &Agent, directory: &str) -> Result<Vec<Entry>> {
    let directory = format!("{}/", directory.trim_end_matches('/'));
    let xml = agent.request("PROPFIND", &directory).set("Depth", "1").call()?.into_string()?;
    parse_listing(&directory, &xml).with_context(|| format!("resposta inválida de {directory}"))
}

fn parse_listing(directory: &str, xml: &str) -> Result<Vec<Entry>> {
    let document = roxmltree::Document::parse(xml)?;
    let mut entries = Vec::new();
    for response in document.descendants().filter(|node| node.has_tag_name(("DAV:", "response"))) {
        let text = |name: &str| {
            let node = response.descendants().find(|node| node.has_tag_name(("DAV:", name)))?;
            node.text().map(str::trim).filter(|text| !text.is_empty())
        };
        let href = text("href").context("href ausente")?.trim_end_matches('/');
        let name = href.rsplit('/').next().unwrap_or_default();
        // A própria pasta também vem na lista.
        if name.is_empty() || name == ".." || directory.trim_end_matches('/').ends_with(href) {
            continue;
        }
        entries.push(Entry {
            name: name.to_owned(),
            url: format!("{directory}{name}"),
            is_dir: response.descendants().any(|node| node.has_tag_name(("DAV:", "collection"))),
            length: text("getcontentlength").and_then(|length| length.parse().ok()),
            etag: text("getetag").map(str::to_owned),
            modified: dates::http(text("getlastmodified")),
        });
    }
    Ok(entries)
}

// ---------- download ----------

/// Baixa para `target`, que só aparece completo. O que já veio fica em `.part` e é retomado na próxima tentativa, mesmo
/// de outra execução, desde que a fonte confirme que o arquivo é o mesmo.
pub fn download(agent: &Agent, url: &str, target: &Path, expected: Option<u64>) -> Result<()> {
    if let Some(parent) = target.parent() {
        fs::create_dir_all(parent)?;
    }
    for attempt in 1.. {
        match try_download(agent, url, target, expected, &LIMITS) {
            Err(error) if attempt < ATTEMPTS => {
                eprintln!("{url}: {error:#} (tentativa {attempt}/{ATTEMPTS})");
                thread::sleep(Duration::from_secs(attempt));
            }
            result => return result.with_context(|| url.to_owned()),
        }
    }
    unreachable!()
}

/// De onde veio o `.part`. `validator` é o ETag ou a data que a fonte usa para dizer se o arquivo mudou.
#[derive(Serialize, Deserialize)]
struct Partial {
    url: String,
    validator: String,
    total: Option<u64>,
}

fn try_download(agent: &Agent, url: &str, target: &Path, expected: Option<u64>, limits: &Limits) -> Result<()> {
    let (part, meta) = (suffixed(target, ".part"), suffixed(target, ".part.meta"));
    let deadline = Instant::now() + limits.duration;
    let limit = expected.unwrap_or(limits.unknown_length);

    let mut offset = 0;
    let saved = fs::read(&meta).ok().and_then(|raw| serde_json::from_slice::<Partial>(&raw).ok());
    if let Some(saved) = saved.as_ref().filter(|saved| saved.url == url && (expected.is_none() || saved.total == expected)) {
        offset = fs::metadata(&part).map_or(0, |file| file.len());
        if offset > limit || saved.total.is_some_and(|total| offset > total) {
            offset = 0;
        }
    }

    let (response, total) = loop {
        let mut request = agent.get(url);
        if let Some(saved) = saved.as_ref().filter(|_| offset > 0) {
            request = request.set("Range", &format!("bytes={offset}-")).set("If-Range", &saved.validator);
        }
        let response = match request.call() {
            Err(ureq::Error::Status(416, response)) if offset > 0 => {
                // Não falta nada: o arquivo inteiro já tinha chegado.
                if content_range(&response).is_some_and(|(_, total)| total == Some(offset)) && limit >= offset {
                    return publish(&part, &meta, target);
                }
                offset = 0;
                continue;
            }
            response => response?,
        };
        match response.status() {
            200 => {
                offset = 0;
                let total = length(&response);
                break (response, total);
            }
            206 if offset > 0 => {
                let range = content_range(&response).filter(|(start, _)| *start == Some(offset));
                let changed = match (response.header("ETag"), &saved) {
                    (Some(etag), Some(saved)) => saved.validator.starts_with('"') && etag != saved.validator,
                    _ => false,
                };
                if let (Some((_, total)), false) = (range, changed) {
                    let total = total.or_else(|| length(&response).map(|length| offset + length));
                    break (response, total);
                }
                offset = 0;
            }
            status => bail!("resposta inesperada: HTTP {status}"),
        }
    };
    if let (Some(total), Some(expected)) = (total, expected) {
        ensure!(total == expected, "a fonte informou {total} bytes, esperados {expected}");
    }
    let total = total.or(expected);
    ensure!(total.is_none_or(|total| total <= limit), "{total:?} bytes passam do limite de {limit}");

    let validator = response.header("ETag").filter(|etag| etag.starts_with('"')).or(response.header("Last-Modified"));
    match validator {
        Some(validator) => {
            let partial = Partial { url: url.to_owned(), validator: validator.to_owned(), total };
            fs::write(&meta, serde_json::to_vec(&partial)?)?;
        }
        None => remove_if_exists(&meta)?,
    }

    let mut file = File::options().create(true).write(true).append(offset > 0).truncate(offset == 0).open(&part)?;
    let mut input = response.into_reader();
    let mut received = offset;
    let mut buffer = vec![0; 1 << 16];
    loop {
        let read = input.read(&mut buffer)?;
        if read == 0 {
            break;
        }
        received += read as u64;
        if received > total.unwrap_or(limit) {
            remove_if_exists(&meta)?;
            bail!("a fonte enviou mais de {} bytes", total.unwrap_or(limit));
        }
        file.write_all(&buffer[..read])?;
        ensure!(Instant::now() < deadline, "o download passou de {:?}", limits.duration);
    }
    ensure!(total.is_none_or(|total| received == total), "download incompleto: {received} de {total:?} bytes");
    drop(file);
    publish(&part, &meta, target)
}

/// `bytes 100-199/200` ou `bytes */200`: início e total.
fn content_range(response: &Response) -> Option<(Option<u64>, Option<u64>)> {
    let (range, total) = response.header("Content-Range")?.strip_prefix("bytes ")?.split_once('/')?;
    Some((range.split_once('-').and_then(|(start, _)| start.parse().ok()), total.parse().ok()))
}

fn publish(part: &Path, meta: &Path, target: &Path) -> Result<()> {
    crate::commit(part, target)?;
    remove_if_exists(meta)
}

pub fn remove_if_exists(path: &Path) -> Result<()> {
    match fs::remove_file(path) {
        Err(error) if error.kind() != io::ErrorKind::NotFound => Err(error.into()),
        _ => Ok(()),
    }
}

// ---------- ZIP ----------

const EXTRACTED: &str = ".extract_complete";

/// Extrai para `dir` as entradas com os sufixos, uma de cada, ou todas se a lista for vazia. Um marcador evita repetir.
pub fn extract<P: AsRef<Path>>(zips: &[P], dir: &Path, suffixes: &[&str]) -> Result<Vec<PathBuf>> {
    if !dir.join(EXTRACTED).exists() {
        crate::remove_dir(dir)?;
        fs::create_dir_all(dir)?;
        for path in zips.iter().map(AsRef::as_ref) {
            if let Err(error) = unzip(path, dir, suffixes) {
                // Um ZIP corrompido precisa ser baixado de novo na próxima tentativa.
                fs::remove_file(path)?;
                return Err(error.context(path.display().to_string()));
            }
        }
        crate::sync(dir);
        File::create(dir.join(EXTRACTED))?;
    }
    let mut files = crate::list_files(dir, "")?;
    files.retain(|path| !path.ends_with(EXTRACTED));
    Ok(files)
}

fn unzip(path: &Path, dir: &Path, suffixes: &[&str]) -> Result<()> {
    let mut archive = ZipArchive::new(File::open(path)?)?;
    let names: Vec<String> =
        (0..archive.len()).map(|index| Ok(file_name(archive.by_index_raw(index)?.name()))).collect::<Result<_>>()?;
    let ends_with = |name: &str, suffix: &str| name.to_lowercase().ends_with(&suffix.to_lowercase());
    for suffix in suffixes {
        let found = names.iter().filter(|name| ends_with(name, suffix)).count();
        ensure!(found == 1, "o ZIP deve ter exatamente um arquivo *{suffix}; encontrados: {found}");
    }
    for (index, name) in names.iter().enumerate() {
        let wanted = suffixes.is_empty() || suffixes.iter().any(|suffix| ends_with(name, suffix));
        if wanted && !name.is_empty() {
            io::copy(&mut archive.by_index(index)?, &mut File::create_new(dir.join(name))?)?;
        }
    }
    Ok(())
}

/// Último trecho do nome da entrada (vazio para pastas). O Portal escreve acentos como `#U00e7`.
fn file_name(entry: &str) -> String {
    let mut parts = entry.split("#U");
    let mut name = parts.next().unwrap_or_default().to_owned();
    for part in parts {
        let char = part.get(..4).and_then(|code| char::from_u32(u32::from_str_radix(code, 16).ok()?));
        match char {
            Some(char) => {
                name.push(char);
                name.push_str(&part[4..]);
            }
            None => name.extend(["#U", part]),
        }
    }
    let name = name.rsplit(['/', '\\']).next().unwrap_or_default();
    if name == ".." || name == "." { String::new() } else { name.to_owned() }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::TcpListener;
    use std::sync::mpsc;
    use zip::write::SimpleFileOptions;

    /// Servidor que devolve uma resposta pronta por conexão e entrega as requisições recebidas.
    fn serve(responses: Vec<String>) -> (String, mpsc::Receiver<String>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}/arquivo", listener.local_addr().unwrap());
        let (sender, requests) = mpsc::channel();
        thread::spawn(move || {
            for response in responses {
                let (mut stream, _) = listener.accept().unwrap();
                let (mut request, mut buffer) = (String::new(), [0; 1024]);
                while !request.contains("\r\n\r\n") {
                    let read = stream.read(&mut buffer).unwrap();
                    request.push_str(std::str::from_utf8(&buffer[..read]).unwrap());
                }
                sender.send(request).unwrap();
                stream.write_all(response.as_bytes()).unwrap();
            }
        });
        (url, requests)
    }

    fn response(status: &str, headers: &str, body: &str) -> String {
        format!("HTTP/1.1 {status}\r\nConnection: close\r\n{headers}\r\n{body}")
    }

    fn run(dir: &Path, url: &str, expected: Option<u64>) -> Result<String> {
        let limits = Limits { duration: Duration::from_secs(5), unknown_length: 20 };
        let target = dir.join("arquivo.zip");
        try_download(&agent(), url, &target, expected, &limits)?;
        Ok(fs::read_to_string(target)?)
    }

    fn partial(dir: &Path, url: &str, body: &str, total: u64) {
        fs::write(dir.join("arquivo.zip.part"), body).unwrap();
        let meta = Partial { url: url.to_owned(), validator: "\"v1\"".to_owned(), total: Some(total) };
        fs::write(dir.join("arquivo.zip.part.meta"), serde_json::to_vec(&meta).unwrap()).unwrap();
    }

    #[test]
    fn resumes_an_interrupted_download() {
        let dir = crate::tests::temp_dir("http-resume");
        let (url, requests) = serve(vec![
            response("200 OK", "ETag: \"v1\"\r\nContent-Length: 10\r\n", "01234"),
            response("206 Partial Content", "ETag: \"v1\"\r\nContent-Length: 5\r\nContent-Range: bytes 5-9/10\r\n", "56789"),
        ]);
        assert!(run(&dir, &url, Some(10)).is_err());
        assert!(!dir.join("arquivo.zip").exists());
        assert_eq!(run(&dir, &url, Some(10)).unwrap(), "0123456789");
        assert!(!requests.recv().unwrap().contains("Range"));
        let resumed = requests.recv().unwrap();
        assert!(resumed.contains("Range: bytes=5-\r\n") && resumed.contains("If-Range: \"v1\"\r\n"), "{resumed}");
        assert_eq!(crate::list_files(&dir, "").unwrap().len(), 1);
    }

    #[test]
    fn restarts_when_the_source_changed_or_ignores_the_range() {
        for answer in [
            vec![response("200 OK", "ETag: \"v2\"\r\nContent-Length: 3\r\n", "new")],
            vec![
                response("206 Partial Content", "ETag: \"v2\"\r\nContent-Range: bytes 2-2/3\r\nContent-Length: 1\r\n", "w"),
                response("200 OK", "Content-Length: 3\r\n", "new"),
            ],
            vec![
                response("416 Range Not Satisfiable", "Content-Range: bytes */9\r\nContent-Length: 0\r\n", ""),
                response("200 OK", "Content-Length: 3\r\n", "new"),
            ],
        ] {
            let dir = crate::tests::temp_dir("http-restart");
            let (url, _requests) = serve(answer);
            partial(&dir, &url, "ol", 3);
            assert_eq!(run(&dir, &url, None).unwrap(), "new");
        }
    }

    #[test]
    fn publishes_a_partial_that_was_already_complete() {
        let dir = crate::tests::temp_dir("http-complete");
        let (url, _requests) =
            serve(vec![response("416 Range Not Satisfiable", "Content-Range: bytes */3\r\nContent-Length: 0\r\n", "")]);
        partial(&dir, &url, "old", 3);
        assert_eq!(run(&dir, &url, Some(3)).unwrap(), "old");
    }

    #[test]
    fn refuses_unexpected_sizes() {
        for (headers, body, expected) in [
            ("Content-Length: 3\r\n", "abc", Some(4)),
            ("Content-Length: 30\r\n", "abc", None),
            ("", "0123456789012345678901234567890", None),
        ] {
            let dir = crate::tests::temp_dir("http-size");
            let (url, _requests) = serve(vec![response("200 OK", headers, body)]);
            assert!(run(&dir, &url, expected).is_err());
            assert!(!dir.join("arquivo.zip").exists());
        }
    }

    #[test]
    fn lists_webdav_folders() {
        let xml = r#"<?xml version="1.0"?><d:multistatus xmlns:d="DAV:">
            <d:response><d:href>/dav/share/</d:href><d:propstat><d:prop><d:resourcetype><d:collection/></d:resourcetype></d:prop></d:propstat></d:response>
            <d:response><d:href>/dav/share/2026-11/</d:href><d:propstat><d:prop><d:resourcetype><d:collection/></d:resourcetype></d:prop></d:propstat></d:response>
            <d:response><d:href>/dav/share/cno.zip</d:href><d:propstat><d:prop><d:resourcetype/><d:getcontentlength>12</d:getcontentlength>
                <d:getetag>&quot;abc&quot;</d:getetag><d:getlastmodified>Mon, 16 Nov 2026 12:00:00 GMT</d:getlastmodified></d:prop></d:propstat></d:response>
        </d:multistatus>"#;
        let entries = parse_listing("http://host/dav/share/", xml).unwrap();
        assert_eq!(entries.iter().map(|entry| entry.name.as_str()).collect::<Vec<_>>(), ["2026-11", "cno.zip"]);
        assert!(entries[0].is_dir && !entries[1].is_dir);
        assert_eq!(entries[1].url, "http://host/dav/share/cno.zip");
        assert_eq!((entries[1].length, entries[1].etag.as_deref()), (Some(12), Some("\"abc\"")));
        assert!(entries[1].modified.is_some());
    }

    #[test]
    fn extracts_only_the_required_files() {
        let dir = crate::tests::temp_dir("http-zip");
        let zip = dir.join("a.zip");
        let mut writer = zip::ZipWriter::new(File::create(&zip).unwrap());
        for name in ["202611_Licita#U00e7#U00e3o.csv", "../../fora_Itens.csv", "leia-me.txt"] {
            writer.start_file(name, SimpleFileOptions::default()).unwrap();
            writer.write_all(name.as_bytes()).unwrap();
        }
        writer.finish().unwrap();

        let files = extract(&[&zip], &dir.join("out"), &["_Licitação.csv", "_itens.csv"]).unwrap();
        let names: Vec<_> = files.iter().map(|path| path.file_name().unwrap().to_str().unwrap()).collect();
        assert_eq!(names, ["202611_Licitação.csv", "fora_Itens.csv"]);
        assert_eq!(files[1].parent().unwrap(), dir.join("out"));
        assert!(extract(&[&zip], &dir.join("outro"), &["_Falta.csv"]).is_err());
        assert!(!zip.exists());
    }
}
