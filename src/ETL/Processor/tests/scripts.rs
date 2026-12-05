//! Garantias do deploy.sh, do docker-entrypoint.sh e do Dockerfile, conferidas no texto deles.
use std::fs;
use std::path::Path;

fn read(path: &str) -> String {
    fs::read_to_string(Path::new("../../..").join(path)).unwrap()
}

/// Do início da função até o início da seguinte.
fn function<'a>(script: &'a str, name: &str) -> &'a str {
    let body = script.split_once(&format!("\n{name}() {{\n")).unwrap_or_else(|| panic!("{name} não existe")).1;
    body.split_once("\n}\n").unwrap().0
}

fn check(text: &str, required: &[&str], forbidden: &[&str]) {
    for item in required {
        assert!(text.contains(item), "falta: {item}");
    }
    for item in forbidden {
        assert!(!text.contains(item), "não pode ter: {item}");
    }
}

fn in_order(text: &str, steps: &[&str]) {
    let mut rest = text;
    for step in steps {
        rest = rest.split_once(step).unwrap_or_else(|| panic!("falta ou está fora de ordem: {step}")).1;
    }
}

#[test]
fn deploy_runs_the_steps_in_a_safe_order() {
    let script = read("src/scripts/deploy.sh");
    in_order(
        &script,
        &[
            // O --lgpd não pode sobrescrever o release pendente do pipeline.
            "RELEASE_ID=\"$(json_field \"$PUBLISHED_INFO\" \"storage_release_id\")\"",
            "PENDING_RELEASE_FILE=\"$(mktemp)\"",
            "RELEASE_ID=\"$(read_pending_release_id)\"",
            "> \"$PENDING_RELEASE_FILE\"",
            "PIPELINE_ARGS=(pipeline --release-id \"$RELEASE_ID\")",
            "if [[ -n \"$MONTH\" ]]; then",
            "PIPELINE_ARGS=(lgpd)",
            "copy_worker_assets \"$DATASET_KEY\" \"$RELEASE_ID\"",
            "generate_worker_runtime_info \"$DATASET_KEY\" \"$RELEASE_ID\"",
            "DEPLOY_URL=\"$(deploy_worker | tail -n 1)\"",
            // Um módulo novo muda a resposta de qualquer CNPJ que esteja no cache.
            "purge_cloudflare_cache",
            "log \"Validando /info\"",
            "delete_old_releases \"$OLD_INFO\" \"$NEW_INFO\"",
            "cleanup_dataset_artifacts \"$DATASET_KEY\"",
            "rm -f \"$PENDING_RELEASE_FILE\"",
        ],
    );
    check(&script, &["\nMONTH=\"\"\n"], &["PIPELINE_ARGS+=(--cleanup-on-success)", " rg ", "dotnet"]);
    check(function(&script, "purge_cloudflare_cache"), &["purge_everything"], &[]);
    check(
        function(&script, "fetch_json"),
        &["OPENCNPJ_FETCH_JSON_RETRIES", "curl -fsS \"$url\"", "sleep \"$retry_delay_seconds\""],
        &[],
    );
}

/// O release pode estar em qualquer mês, e a pasta dele pode ter os índices de uma base que não foi publicada.
#[test]
fn deploy_finds_the_release_and_copies_only_its_indexes() {
    let dir = std::env::temp_dir().join(format!("opencnpj-scripts-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    let release = dir.join("cnpj_shards/2026-11/releases/abc");
    for path in [release.join("shards"), dir.join("cnpj_shards/2026-12"), dir.join("cnpj_shards/shards/modules/cno/releases/abc")]
    {
        fs::create_dir_all(&path).unwrap();
        fs::write(path.join("123.index.bin"), "").unwrap();
    }
    let script = read("src/scripts/deploy.sh");
    let functions: String = ["json_field", "resolve_dataset_key", "copy_worker_assets"]
        .map(|name| format!("{name}() {{\n{}\n}}\n", function(&script, name)))
        .concat();
    let test = "ETL_DIR=$1 WORKER_ASSETS_DIR=$1/a WORKER_ASSETS_FILES_DIR=$1/a/f WORKER_ASSETS_SHARDS_DIR=$1/a/f/shards RELEASE_ID=abc\n\
        resolve_dataset_key\ncopy_worker_assets \"$(resolve_dataset_key)\" abc";
    for (base, copied) in [("outro", false), ("abc", true)] {
        fs::write(release.join("info.json"), format!("{{\"storage_release_id\":\"{base}\"}}")).unwrap();
        let code = format!("set -euo pipefail\n{functions}{test}");
        let output = std::process::Command::new("bash").args(["-c", &code, "bash"]).arg(&dir).output().unwrap();
        assert_eq!(String::from_utf8_lossy(&output.stdout), "2026-11\n", "{}", String::from_utf8_lossy(&output.stderr));
        assert!(output.status.success() && dir.join("a/f/info.json").exists());
        assert!(dir.join("a/f/shards/modules/cno/abc/123.index.bin").exists());
        assert_eq!(dir.join("a/f/shards/123.index.bin").exists(), copied);
    }
}

#[test]
fn deploy_deletes_only_what_nothing_uses() {
    let script = read("src/scripts/deploy.sh");
    // Os Parquets e os shards locais são reaproveitados no ciclo seguinte e no --lgpd.
    check(function(&script, "cleanup_dataset_artifacts"), &["${data_dir}/integrations"], &["ParquetDir", "OutputDir"]);
    check(
        function(&script, "delete_old_releases"),
        &[
            "collectBaseReleases",
            "collectModuleReleases",
            "collectRoutingReleases",
            "collectSegmentReleases",
            "/segments/${second}/${third}",
            "\"$RCLONE_EXECUTABLE\" purge \"$old_remote\"",
        ],
        &[],
    );
}

#[test]
fn the_container_runs_the_hourly_loop() {
    check(
        &read("src/scripts/docker-entrypoint.sh"),
        &["${OPENCNPJ_CHECK_INTERVAL_SECONDS:-3600}", "while true; do", "\"${DEPLOY_SCRIPT}\" --cleanup-on-success"],
        // Um mês fixo republicaria a base a cada hora.
        &["--month", "--release-id", "dotnet"],
    );
    // Com CMD, o comando configurado no Dokploy substituiria o loop.
    check(
        &read("Dockerfile"),
        &["ENTRYPOINT [\"/app/src/scripts/docker-entrypoint.sh\"]"],
        &["\nCMD", "ENV CLOUDFLARE_", "dotnet"],
    );
}
