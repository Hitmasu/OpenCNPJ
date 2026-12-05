//! Storage da publicação, sempre pelo rclone.
use crate::config;
use anyhow::{Context, Result, bail, ensure};
use std::ffi::OsString;
use std::io::{Read, Write};
use std::path::Path;
use std::process::{Command, ExitStatus, Stdio};
use std::thread;
use std::time::{Duration, Instant};

/// Códigos de saída do rclone para pasta e arquivo inexistentes.
const NOT_FOUND: [i32; 2] = [3, 4];
const TRANSFER: [&str; 3] = ["--checksum", "--no-update-modtime", "--retries-sleep=60s"];
/// Uma queda de rede de alguns minutos não derruba um envio de horas. Negativo, para o rclone, é uma tentativa só.
const RETRIES: &str = "--retries=10";

pub struct Remote<'a>(pub &'a config::Rclone);

impl Remote<'_> {
    fn path(&self, path: &str) -> String {
        format!("{}/{path}", self.0.remote_base.trim_end_matches('/'))
    }

    /// Conteúdo de um arquivo, ou None se ele não existir.
    pub fn read(&self, path: &str) -> Result<Option<Vec<u8>>> {
        let (status, content) = self.run(&["cat".into(), self.path(path).into()], "")?;
        if status.code().is_some_and(|code| NOT_FOUND.contains(&code)) {
            return Ok(None);
        }
        ensure!(status.success(), "Falha ao ler {path} do storage: {status}");
        // Em buckets, o cat de um arquivo inexistente pode terminar sem erro.
        Ok(Some(content).filter(|content| !content.is_empty()))
    }

    pub fn download(&self, path: &str, local: &Path) -> Result<()> {
        self.fetch("copyto", path, local)
    }

    pub fn download_dir(&self, path: &str, local: &Path) -> Result<()> {
        self.fetch("copy", path, local)
    }

    /// `local` só aparece completo: quem o encontra no disco não confere de novo.
    fn fetch(&self, command: &str, path: &str, local: &Path) -> Result<()> {
        let partial = crate::suffixed(local, ".tmp");
        let mut args = vec![command.into(), self.path(path).into(), partial.clone().into()];
        args.extend(TRANSFER.map(OsString::from));
        let (status, _) = self.run(&args, "")?;
        ensure!(status.success() && partial.exists(), "Falha ao baixar {path} do storage: {status}");
        crate::commit(&partial, local)
    }

    /// Apaga a pasta, se ela existir.
    pub fn purge(&self, path: &str) -> Result<()> {
        let (status, _) = self.run(&["purge".into(), self.path(path).into()], "")?;
        let missing = status.code().is_some_and(|code| NOT_FOUND.contains(&code));
        ensure!(status.success() || missing, "Falha ao apagar {path} do storage: {status}");
        Ok(())
    }

    /// `force` envia mesmo que o tamanho e o hash sejam iguais aos do arquivo publicado.
    pub fn upload(&self, local: &Path, path: &str, force: bool) -> Result<()> {
        let mut args = vec!["copyto".into(), local.into(), self.path(path).into(), RETRIES.into()];
        args.extend(TRANSFER.map(OsString::from));
        args.extend(force.then(|| "--ignore-times".into()));
        let (status, _) = self.run(&args, "")?;
        ensure!(status.success(), "Falha ao enviar {path} para o storage: {status}");
        Ok(())
    }

    /// Envia os arquivos de `dir` com esses nomes e confere se todos chegaram.
    pub fn upload_files(&self, dir: &Path, path: &str, names: &[String]) -> Result<()> {
        let (remote, names) = (OsString::from(self.path(path)), names.join("\n"));
        let mut copy = vec!["copy".into(), dir.into(), remote.clone(), "--files-from-raw=-".into(), RETRIES.into()];
        copy.extend(TRANSFER.map(OsString::from));
        copy.push(format!("--transfers={}", self.0.transfers).into());
        copy.extend(["--checkers=1", "--stats=1m", "--stats-one-line", "--stats-log-level=NOTICE"].map(OsString::from));
        let check = ["check".into(), dir.into(), remote, "--one-way".into(), "--size-only".into(), "--files-from-raw=-".into()];

        for attempt in 0..=self.0.upload_verification_retries {
            if attempt > 0 {
                eprintln!("{path}: o envio ficou incompleto; tentando de novo");
                thread::sleep(Duration::from_secs(self.0.upload_verification_delay_seconds));
            }
            // A conferência é só por tamanho: um envio que falhou pode ter deixado a versão anterior de um arquivo.
            let sent = self.run(&copy, &names).and_then(|(status, _)| {
                ensure!(status.success(), "copy: {status}");
                let (status, _) = self.run(&check, &names)?;
                ensure!(status.success(), "check: {status}");
                Ok(())
            });
            match sent {
                Ok(()) => return Ok(()),
                Err(error) => eprintln!("{path}: {error:#}"),
            }
        }
        bail!("Falha ao enviar {path} para o storage.");
    }

    /// Roda até o fim, ou até o tempo limite. Os erros do rclone vão direto para o log.
    fn run(&self, args: &[OsString], stdin: &str) -> Result<(ExitStatus, Vec<u8>)> {
        let mut child = Command::new(&self.0.executable)
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .with_context(|| format!("não foi possível executar {}", self.0.executable))?;
        let (mut input, mut output) = (child.stdin.take().unwrap(), child.stdout.take().unwrap());
        let deadline = Instant::now() + Duration::from_secs(self.0.command_timeout_seconds);
        thread::scope(|scope| {
            // Um rclone que termina sem ler a lista já falhou pelo código de saída.
            scope.spawn(move || drop(input.write_all(stdin.as_bytes())));
            let output = scope.spawn(move || {
                let mut content = Vec::new();
                output.read_to_end(&mut content).map(|_| content)
            });
            let status = loop {
                if let Some(status) = child.try_wait()? {
                    break status;
                }
                if Instant::now() >= deadline {
                    child.kill()?;
                    child.wait()?;
                    bail!("rclone {} passou de {} s", args[0].display(), self.0.command_timeout_seconds);
                }
                thread::sleep(Duration::from_millis(20));
            };
            Ok((status, output.join().unwrap()?))
        })
    }
}
