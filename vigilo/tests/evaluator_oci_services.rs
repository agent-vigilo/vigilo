//! Named loopback tier. The helper owns one labeled, automatically removed
//! Distribution container and its fault servers until stdin closes.
use std::{
    io::{
        BufRead,
        BufReader,
        Write,
    },
    process::{
        Command,
        Stdio,
    },
};

use anyhow::{
    Context,
    Result,
    ensure,
};

#[tokio::test]
async fn bounded_registry_reads() -> Result<()> {
    let root = tempfile::tempdir()?;
    let mut child = Command::new("python3")
        .args(["-B", "scripts/testing/evaluator_oci_reads.py"])
        .arg(root.path())
        .current_dir(concat!(env!("CARGO_MANIFEST_DIR"), "/.."))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()?;
    let mut stdin = child.stdin.take().unwrap();
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let result = async {
        let ports = serde_json::from_str(&lines.next().context("missing OCI fixture ports")??)?;
        vigilo::oci_rehearsal::qualify(root.path(), ports, |mode| {
            writeln!(stdin, "{mode}")?;
            Ok(lines
                .next()
                .context("missing OCI attempt count")??
                .parse()?)
        })
        .await
    }
    .await;
    drop(stdin);
    let status = child.wait()?;
    root.close()?;
    ensure!(status.success(), "OCI fixture or cleanup failed: {status}");
    result
}
