//! Ciclos completos do executável contra fontes em um servidor local, com rclone e bq de teste.
use serde_json::Value;
use std::fs::{self, File};
use std::io::{BufRead, BufReader, Write};
use std::net::{TcpListener, TcpStream};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, SystemTime};
use std::{env, thread};
use zip::write::SimpleFileOptions;

const HIDDEN: &str = "26006354000137";
const VISIBLE: &str = "12345678000199";
const NOTHING_NEW: i32 = 10;

#[test]
fn publishes_only_what_changed_and_applies_lgpd() {
    let world = World::new("publish");
    let month = jiff::Timestamp::now().strftime("%Y-%m").to_string();
    world.receita(&month, "EMPRESA");
    world.cno("OBRA", 9);
    world.ceis(&[(VISIBLE, "SANCIONADA")], 9);
    world.emendas(2024, VISIBLE);
    world.emendas(2025, HIDDEN);

    // Primeira publicação: nada no storage.
    assert_ne!(world.run(&["pipeline"]), 0, "sem info.json publicado o ciclo precisa parar");
    assert_eq!(world.run(&["pipeline", "--release-id", "r1", "--ignore-published-info"]), 0);
    let first = world.info();
    assert_eq!((first["total"].as_u64(), first["shard_count"].as_u64()), (Some(2), Some(2)));
    assert_eq!(first["datasets"]["receita"]["source_snapshot_month"], month.as_str());
    assert_eq!(first["zip_layout"], "per-dataset-segments-v2");
    world.check_zip(&first["datasets"]["receita"]);
    world.check_zip(&first["datasets"]["cno"]);
    world.check_zip(&first["datasets"]["emendas_documentos"]["segments"][1]);
    let visible = world.record("shards/releases/r1", VISIBLE);
    assert_eq!((&visible["razao_social"], &visible["municipio"]), (&"EMPRESA".into(), &"SÃO PAULO".into()));
    assert_eq!(world.record("shards/releases/r1", HIDDEN)["razao_social"], "");
    assert_eq!(world.record("shards/modules/ceis/r1", VISIBLE)["sancoes"][0]["nome_sancionado"], "SANCIONADA");
    assert_eq!(world.record("shards/modules/cno/r1", VISIBLE)["obras"][0]["nome"], "OBRA");
    assert_eq!(world.record("shards/modules/emendas_documentos/segments/2024/r1", VISIBLE)["cnpj"], VISIBLE);
    assert!(world.remote("shards/modules/emendas_documentos/routing/r1/123.routing.bin").exists());
    let bq = world.take_log("bq.log");
    let verbs: Vec<_> = bq.lines().map(|line| line.split(' ').next().unwrap()).collect();
    assert_eq!(verbs.join(" "), "show load load load load load cp cp cp cp rm rm rm rm");
    assert!(bq.contains("load --replace --source_format=PARQUET projeto:public.receita__staging_r1 ./parquet_data/"), "{bq}");

    // Nada mudou: nada é enviado.
    world.take_log("rclone.log");
    assert_eq!(world.run(&["pipeline"]), NOTHING_NEW);
    assert!(world.take_log("rclone.log").lines().all(|line| line.starts_with("cat ")));

    // Um módulo muda, uma fonte quebra e um ano é acrescentado.
    world.ceis(&[(VISIBLE, "OUTRA")], 8);
    world.emendas(2026, VISIBLE);
    fs::write(world.site("cno/cno.zip"), "não é um zip").unwrap();
    assert_eq!(world.run(&["pipeline", "--release-id", "r2", "--cleanup-on-success"]), 0);
    let second = world.info();
    for field in ["total", "last_updated", "storage_release_id"] {
        assert_eq!(second[field], first[field]);
    }
    let (before, after) = (&first["datasets"], &second["datasets"]);
    assert_eq!((&after["receita"], &after["cno"]), (&before["receita"], &before["cno"]));
    assert_eq!(after["ceis"]["storage_release_id"], "r2");
    assert_eq!(world.record("shards/modules/ceis/r2", VISIBLE)["sancoes"][0]["nome_sancionado"], "OUTRA");
    let releases: Vec<_> =
        after["emendas_documentos"]["segments"].as_array().unwrap().iter().map(|s| &s["storage_release_id"]).collect();
    assert_eq!(releases, ["r1", "r2", "r2"], "só o ano novo e o que deixou de ser o mais recente são refeitos");
    assert_eq!(after["emendas_documentos"]["routing_release_id"], "r2");
    let routing = fs::read(world.remote("shards/modules/emendas_documentos/routing/r2/123.routing.bin")).unwrap();
    assert!(routing.windows(4).any(|text| text == b"2024") && routing.windows(4).any(|text| text == b"2026"));
    assert!(!world.take_log("bq.log").contains("receita"));
    assert!(!world.dir.join("extracted_data").join(&month).exists() && !world.dir.join("extracted_data/integrations").exists());
    assert_eq!(world.run(&["pipeline"]), NOTHING_NEW);

    // LGPD: um registro publicado difere do que o lgpd.json manda.
    assert_eq!(world.run(&["lgpd"]), 0);
    assert!(!world.dir.join("bin/bq.log").exists(), "sem pendência o BigQuery não é tocado");
    let shard = format!("{}.ndjson", &HIDDEN[..3]);
    let local = world.dir.join(format!("cnpj_shards/{month}/releases/r1/shards/{shard}"));
    let published = world.remote(&format!("shards/releases/r1/{shard}"));
    let correct = fs::read_to_string(&local).unwrap();
    for path in [&local, &published] {
        fs::write(path, correct.replace("\"matriz_filial\":\"Matriz\"", "\"matriz_filial\":\"MATRIZ\"")).unwrap();
    }
    fs::remove_file(world.dir.join(format!("cnpj_shards/{month}/releases/r1/data.zip"))).unwrap();
    assert_eq!(world.run(&["lgpd"]), 0);
    assert_eq!(fs::read_to_string(&published).unwrap(), correct);
    assert_eq!(fs::read_to_string(&local).unwrap(), correct);
    world.check_zip(&world.info()["datasets"]["receita"]);
    assert_eq!(world.info()["datasets"]["ceis"], second["datasets"]["ceis"]);
    let bq = world.take_log("bq.log");
    assert!(bq.contains("MERGE `projeto.public.receita` AS destino") && bq.contains(&format!("IN ('{HIDDEN}')")), "{bq}");
}

#[test]
fn recovers_from_interrupted_cycles() {
    let world = World::new("recovery");
    world.receita("2020-01", "EMPRESA");
    world.cno("OBRA", 9);
    world.ceis(&[(VISIBLE, "A")], 9);
    world.emendas(2024, HIDDEN);
    world.emendas(2025, VISIBLE);

    // Falha na carga e, antes de repetir, uma queda de energia que esvazia um shard pronto.
    let first = ["pipeline", "--release-id", "r1", "--ignore-published-info", "--month", "2020-01"];
    world.fail("bq");
    assert_eq!(world.run(&first), 1);
    let release = world.dir.join("cnpj_shards/2020-01/releases/r1");
    for name in ["123.ndjson", "123.index.bin"] {
        fs::write(release.join("shards").join(name), "").unwrap();
    }
    assert_eq!(world.run(&first), 0);
    assert_eq!(world.record("shards/releases/r1", VISIBLE)["razao_social"], "EMPRESA");

    // Um release que já está no ar não é refeito por cima, mesmo que uma fonte tenha mudado: só falta o deploy do Worker.
    world.ceis(&[(VISIBLE, "A"), (HIDDEN, "B")], 8);
    fs::remove_file(release.join("info.json")).unwrap();
    world.take_log("rclone.log");
    for args in [&["pipeline", "--release-id", "r1"][..], &first] {
        assert_eq!(world.run(args), 0);
    }
    assert!(world.take_log("rclone.log").lines().all(|line| line.starts_with("cat ")));
    assert_eq!(fs::read(release.join("info.json")).unwrap(), fs::read(world.remote("info.json")).unwrap());

    // A tentativa que falhou enviou um CNPJ que a fonte tirou antes da seguinte, e o roteamento anterior veio pela metade.
    world.fail("bq");
    assert_eq!(world.run(&["pipeline", "--release-id", "r2"]), 1);
    let removed = world.remote(&format!("shards/modules/ceis/r2/{}.ndjson", &HIDDEN[..3]));
    assert!(removed.exists());
    world.ceis(&[(VISIBLE, "A")], 7);
    world.emendas(2026, VISIBLE);
    fs::remove_dir_all(world.dir.join("cnpj_shards/shards/modules/emendas_documentos/routing")).unwrap();
    world.fail("download");
    assert_eq!(world.run(&["pipeline", "--release-id", "r2"]), 1);
    assert_eq!(world.run(&["pipeline", "--release-id", "r2"]), 0);
    assert!(!removed.exists());
    for prefix in [&HIDDEN[..3], &VISIBLE[..3]] {
        assert!(world.remote(&format!("shards/modules/emendas_documentos/routing/r2/{prefix}.routing.bin")).exists());
    }

    // Uma fonte vazia não apaga o Parquet que alimenta o BigQuery.
    let parquet = world.dir.join("parquet_data/integrations/ceis/ceis.parquet");
    let before = fs::read(&parquet).unwrap();
    world.ceis(&[], 6);
    world.cno("OUTRA", 3);
    assert_eq!(world.run(&["pipeline", "--release-id", "r3"]), 0);
    assert!(fs::read(&parquet).unwrap() == before);
    let modules = &world.info()["datasets"];
    assert_eq!((&modules["ceis"]["storage_release_id"], &modules["cno"]["storage_release_id"]), (&"r2".into(), &"r3".into()));

    // Uma base nova só entra quando a lista de arquivos para de mudar.
    let month = jiff::Timestamp::now().strftime("%Y-%m").to_string();
    let partners = world.site(&format!("receita/{month}/Socios0.zip"));
    world.receita(&month, "EMPRESA");
    fs::remove_file(&partners).unwrap();
    assert_eq!(world.run(&["pipeline"]), NOTHING_NEW);
    world.receita(&month, "EMPRESA");
    assert_eq!(world.run(&["pipeline"]), NOTHING_NEW);
    assert_eq!(world.run(&["pipeline", "--release-id", "r4"]), 0);
    assert_eq!(world.info()["datasets"]["receita"]["source_snapshot_month"], month.as_str());

    // Com --month ela entra na hora, com os arquivos que a Receita tem agora, desde que não falte nenhuma tabela.
    world.receita(&month, "RAZAO SOCIAL NOVA");
    assert_eq!(world.run(&["pipeline", "--release-id", "r5", "--month", &month]), 0);
    assert_eq!(world.record("shards/releases/r5", VISIBLE)["razao_social"], "RAZAO SOCIAL NOVA");
    fs::remove_file(&partners).unwrap();
    assert_eq!(world.run(&["pipeline", "--release-id", "r6", "--month", &month]), 1);
    assert_eq!(world.info()["storage_release_id"], "r5");
}

/// Pasta de trabalho do ETL, storage e fontes.
struct World {
    dir: PathBuf,
}

impl World {
    fn new(name: &str) -> Self {
        let dir = env::temp_dir().join(format!("opencnpj-cycle-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        for name in ["site/receita", "site/cno", "site/portal", "bin", "storage"] {
            fs::create_dir_all(dir.join(name)).unwrap();
        }
        for name in ["rclone", "bq"] {
            let target = dir.join("bin").join(name);
            fs::copy(Path::new("tests/fakes").join(name), &target).unwrap();
            fs::set_permissions(target, fs::Permissions::from_mode(0o755)).unwrap();
        }
        let url = serve(dir.join("site"));

        let mut config: Value = serde_json::from_str(include_str!("../config.json")).unwrap();
        config["Rclone"]["Executable"] = dir.join("bin/rclone").to_str().into();
        config["Rclone"]["RemoteBase"] = dir.join("storage").to_str().into();
        config["Shards"]["MaxParallelProcessing"] = 2.into();
        config["Downloader"]["PublicShareRoot"] = format!("{url}/receita").into();
        config["CnoIntegration"]["PublicShareRoot"] = format!("{url}/cno").into();
        config["RntrcIntegration"]["Enabled"] = false.into();
        config["PortalTransparenciaIntegration"]["CatalogBaseUrl"] = format!("{url}/portal").into();
        config["PortalTransparenciaIntegration"]["EnabledDatasets"] = vec!["ceis", "emendas_documentos"].into();
        config["BigQuery"]["Enabled"] = true.into();
        config["BigQuery"]["ProjectId"] = "projeto".into();
        config["BigQuery"]["BqExecutable"] = dir.join("bin/bq").to_str().into();
        fs::write(dir.join("config.json"), config.to_string()).unwrap();
        Self { dir }
    }

    fn site(&self, path: &str) -> PathBuf {
        self.dir.join("site").join(path)
    }

    fn remote(&self, path: &str) -> PathBuf {
        self.dir.join("storage").join(path)
    }

    fn run(&self, args: &[&str]) -> i32 {
        let mut command = Command::new(env!("CARGO_BIN_EXE_opencnpj-etl"));
        command.args(args).current_dir(&self.dir).env("TZ", "UTC");
        for name in ["RCLONE_REMOTE", "OPENCNPJ_BIGQUERY_ENABLED", "OPENCNPJ_BIGQUERY_PROJECT_ID"] {
            command.env_remove(name);
        }
        let output = command.output().unwrap();
        println!("$ {args:?}\n{}{}", String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
        output.status.code().unwrap()
    }

    /// A próxima carga no BigQuery (`bq`) ou o próximo download de pasta (`download`) falha.
    fn fail(&self, what: &str) {
        fs::write(self.dir.join(format!("bin/fail-{what}")), "").unwrap();
    }

    fn info(&self) -> Value {
        serde_json::from_slice(&fs::read(self.remote("info.json")).unwrap()).unwrap()
    }

    fn take_log(&self, name: &str) -> String {
        let path = self.dir.join("bin").join(name);
        let log = fs::read_to_string(&path).unwrap_or_default();
        let _ = fs::remove_file(path);
        log
    }

    /// Lê o registro como o Worker: pelo índice.
    fn record(&self, shards: &str, cnpj: &str) -> Value {
        let path = |suffix: &str| self.remote(&format!("{shards}/{}{suffix}", &cnpj[..3]));
        let index = fs::read(path(".index.bin")).unwrap();
        let entry = index[8..].chunks_exact(26).find(|entry| &entry[..14] == cnpj.as_bytes()).unwrap();
        let offset = u64::from_le_bytes(entry[14..22].try_into().unwrap()) as usize;
        let length = u32::from_le_bytes(entry[22..].try_into().unwrap()) as usize;
        serde_json::from_slice(&fs::read(path(".ndjson")).unwrap()[offset..offset + length]).unwrap()
    }

    /// O ZIP publicado tem o tamanho e o MD5 do info.json e os mesmos shards do release.
    fn check_zip(&self, dataset: &Value) {
        let path = dataset["zip_url"].as_str().unwrap().strip_prefix("https://file.opencnpj.org/").unwrap();
        let content = fs::read(self.remote(path)).unwrap();
        assert_eq!(dataset["zip_size"].as_u64(), Some(content.len() as u64));
        let md5: String = <md5::Md5 as md5::Digest>::digest(&content).iter().map(|byte| format!("{byte:02x}")).collect();
        assert_eq!(dataset["zip_md5checksum"], md5.as_str());

        let release = dataset["storage_release_id"].as_str().unwrap();
        let shards = match path.strip_prefix("releases/").unwrap().strip_suffix("/data.zip").unwrap() {
            "receita" => format!("shards/releases/{release}"),
            module => format!("shards/modules/{module}/{release}"),
        };
        let mut archive = zip::ZipArchive::new(std::io::Cursor::new(content)).unwrap();
        assert!(!archive.is_empty());
        for index in 0..archive.len() {
            let mut entry = archive.by_index(index).unwrap();
            let mut shard = Vec::new();
            std::io::copy(&mut entry, &mut shard).unwrap();
            assert!(shard == fs::read(self.remote(&format!("{shards}/{}", entry.name()))).unwrap(), "{shards}/{}", entry.name());
        }
    }

    fn receita(&self, month: &str, name: &str) {
        let company = |cnpj: &str, name: &str| format!("\"{}\";\"{name}\";\"2062\";\"49\";\"1000,00\";\"01\";\"\"\n", &cnpj[..8]);
        let establishment = |cnpj: &str, name: &str| {
            let mut row = [""; 30].map(str::to_owned);
            for (column, value) in [
                (0, &cnpj[..8]),
                (1, &cnpj[8..12]),
                (2, &cnpj[12..]),
                (3, "1"),
                (4, name),
                (5, "02"),
                (6, "20200101"),
                (20, "7107"),
            ] {
                row[column] = value.to_owned();
            }
            row.map(|value| format!("\"{value}\"")).join(";") + "\n"
        };
        let files = [
            ("Empresas0.zip", "K.EMPRECSV", company(HIDDEN, "SEGREDO") + &company(VISIBLE, name)),
            ("Estabelecimentos0.zip", "K.ESTABELE", establishment(HIDDEN, "SEGREDO") + &establishment(VISIBLE, "FANTASIA")),
            (
                "Socios0.zip",
                "K.SOCIOCSV",
                format!("\"{}\";\"2\";\"FULANO\";\"***1***\";\"49\";\"20200101\";\"\";\"\";\"\";\"\";\"4\"\n", &VISIBLE[..8]),
            ),
            (
                "Simples.zip",
                "K.SIMPLES",
                format!("\"{}\";\"S\";\"20200101\";\"00000000\";\"N\";\"00000000\";\"00000000\"\n", &VISIBLE[..8]),
            ),
            ("Cnaes.zip", "K.CNAECSV", "\"6201501\";\"Software\"\n".to_owned()),
            ("Motivos.zip", "K.MOTICSV", "\"00\";\"SEM MOTIVO\"\n".to_owned()),
            ("Municipios.zip", "K.MUNICCSV", "\"7107\";\"SÃO PAULO\"\n".to_owned()),
            ("Naturezas.zip", "K.NATJUCSV", "\"2062\";\"Sociedade\"\n".to_owned()),
            ("Paises.zip", "K.PAISCSV", "\"105\";\"BRASIL\"\n".to_owned()),
            ("Qualificacoes.zip", "K.QUALSCSV", "\"49\";\"Socio\"\n".to_owned()),
        ];
        for (archive, name, text) in files {
            write_zip(&self.site(&format!("receita/{month}/{archive}")), &[(name, &text)], 0);
        }
    }

    fn cno(&self, name: &str, age: u64) {
        let work = ["1", "105", "BRASIL", "2020-01-01", "", "", "", "", VISIBLE, "70", name];
        let row = |values: &[&str], columns: usize| {
            let values = values.iter().map(|value| value.to_string()).chain(std::iter::repeat(String::new())).take(columns);
            values.map(|value| format!("\"{value}\"")).collect::<Vec<_>>().join(",") + "\n"
        };
        let header = |columns| row(&vec!["h"; columns], columns);
        let files = [
            ("cno.csv", header(26) + &row(&work, 26)),
            ("cno_vinculos.csv", header(6)),
            ("cno_areas.csv", "ignorado".to_owned()),
        ];
        write_zip(&self.site("cno/cno.zip"), &files.each_ref().map(|(name, text)| (*name, text.as_str())), age);
    }

    fn portal(&self, slug: &str, token: &str, archive: &str, file: &str, rows: &[Vec<&str>], age: u64) {
        let text: String =
            rows.iter().map(|row| row.iter().map(|value| format!("\"{value}\"")).collect::<Vec<_>>().join(";") + "\n").collect();
        write_zip(&self.site(&format!("portal/{slug}/{token}")), &[(file, &text)], age);
        let mut page = String::new();
        for entry in fs::read_dir(self.site(&format!("portal/{slug}"))).unwrap() {
            let token = entry.unwrap().file_name().into_string().unwrap();
            if token != "index" {
                let [month, day] = [4..6, 6..8].map(|range| token.get(range).unwrap_or(""));
                let year = &token[..4];
                page += &format!(
                    "arquivos.push({{\"ano\" : \"{year}\", \"mes\" : \"{month}\", \"dia\" : \"{day}\", \"origem\" : \"{archive}\"}});\n"
                );
            }
        }
        fs::write(self.site(&format!("portal/{slug}/index")), page).unwrap();
    }

    fn ceis(&self, sanctions: &[(&str, &str)], age: u64) {
        let mut rows = vec![vec!["h"; 24]];
        for (cnpj, name) in sanctions {
            let mut row = vec![""; 24];
            (row[0], row[1], row[3], row[4]) = ("CEIS", "1", cnpj, name);
            rows.push(row);
        }
        self.portal("ceis", "20261128", "CEIS", "20261128_CEIS.csv", &rows, age);
    }

    fn emendas(&self, year: u64, cnpj: &str) {
        let mut row = vec![""; 49];
        (row[0], row[10], row[16]) = ("1", "doc", cnpj);
        let (archive, age) = ("EmendasParlamentaresPorDocumento", 2100 - year);
        let file = format!("{year}_EmendasParlamentares_PorDocumento.csv");
        self.portal("emendas-parlamentares-documentos", &year.to_string(), archive, &file, &[vec!["h"; 49], row], age);
    }
}

fn write_zip(path: &Path, files: &[(&str, &str)], days_old: u64) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    let mut archive = zip::ZipWriter::new(File::create(path).unwrap());
    for (name, text) in files {
        archive.start_file(*name, SimpleFileOptions::default()).unwrap();
        // As fontes em ISO-8859-1 e CP1252 só têm um acento, no mesmo byte nas duas.
        let bytes: Vec<u8> = text.chars().map(|char| char as u8).collect();
        archive.write_all(&bytes).unwrap();
    }
    let file = archive.finish().unwrap();
    file.set_modified(SystemTime::now() - Duration::from_secs(days_old * 86400)).unwrap();
}

/// Arquivos de `site` por HTTP, com PROPFIND. Uma pasta responde ao GET com o arquivo `index` dela.
fn serve(site: PathBuf) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    thread::spawn(move || {
        for stream in listener.incoming() {
            let (site, stream) = (site.clone(), stream.unwrap());
            thread::spawn(move || answer(&site, stream));
        }
    });
    url
}

fn answer(site: &Path, mut stream: TcpStream) {
    let mut lines = BufReader::new(stream.try_clone().unwrap()).lines().map_while(Result::ok).take_while(|line| !line.is_empty());
    let request = lines.next().unwrap();
    lines.for_each(drop);
    let (method, rest) = request.split_once(' ').unwrap();
    let url = rest.split(' ').next().unwrap().trim_end_matches('/');
    let mut path = site.join(url.trim_start_matches('/'));
    let modified = |path: &Path| {
        let time = jiff::Timestamp::try_from(fs::metadata(path).unwrap().modified().unwrap()).unwrap();
        (time.strftime("%a, %d %b %Y %H:%M:%S GMT").to_string(), format!("\"{}\"", time.as_second()))
    };
    if method == "PROPFIND" {
        let mut xml = String::from("<d:multistatus xmlns:d=\"DAV:\">");
        for entry in fs::read_dir(&path).unwrap() {
            let entry = entry.unwrap();
            let (date, etag) = modified(&entry.path());
            let kind = if entry.path().is_dir() { "<d:collection/>" } else { "" };
            let (name, length) = (entry.file_name().into_string().unwrap(), entry.metadata().unwrap().len());
            xml += &format!(
                "<d:response><d:href>{url}/{name}</d:href><d:propstat><d:prop><d:resourcetype>{kind}</d:resourcetype>\
                <d:getcontentlength>{length}</d:getcontentlength><d:getetag>{etag}</d:getetag>\
                <d:getlastmodified>{date}</d:getlastmodified></d:prop></d:propstat></d:response>"
            );
        }
        xml += "</d:multistatus>";
        write!(stream, "HTTP/1.1 207 Multi-Status\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{xml}", xml.len()).unwrap();
        return;
    }
    if path.is_dir() {
        path = path.join("index");
    }
    match fs::read(&path) {
        Ok(content) => {
            let (date, etag) = modified(&path);
            let length = content.len();
            let head = format!(
                "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: {length}\r\nLast-Modified: {date}\r\nETag: {etag}\r\n\r\n"
            );
            stream.write_all(head.as_bytes()).unwrap();
            if method != "HEAD" {
                let _ = stream.write_all(&content);
            }
        }
        Err(_) => write!(stream, "HTTP/1.1 404 Not Found\r\nConnection: close\r\nContent-Length: 0\r\n\r\n").unwrap(),
    }
}
