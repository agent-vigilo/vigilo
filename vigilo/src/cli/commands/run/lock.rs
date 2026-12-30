//! File boundary for portable profile locking. Publish a private sibling file
//! without replacing any existing destination, even under concurrent writers.
use std::path::Path;

use super::*;
use crate::operations::evaluators::EvaluatorClient;

pub(super) async fn exec(
    context: Context,
    source: ProfileSource,
    output: PathBuf,
) -> anyhow::Result<()> {
    let bytes = create_blob::profile_bytes(source.profile, source.profile_file)?;
    let client =
        EvaluatorClient::operator(context.clone(), super::super::evaluators::DEFAULT_NAMESPACE)
            .await?;
    let locked = client.lock_profile(&bytes).await?;
    write(&output, &locked)?;
    context
        .out()
        .await?
        .write_value(&json!({"data":{"output":output}}))?;
    Ok(())
}

fn write(path: &Path, value: &Value) -> anyhow::Result<()> {
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let mut temp = tempfile::NamedTempFile::new_in(parent)?;
    {
        use std::io::Write;
        let mut writer = std::io::BufWriter::new(temp.as_file_mut());
        if path
            .extension()
            .is_some_and(|ext| ext.eq_ignore_ascii_case("json"))
        {
            serde_json::to_writer(&mut writer, value)?;
        } else {
            serde_yaml::to_writer(&mut writer, value)?;
        }
        writer.flush()?;
    }
    anyhow::ensure!(
        temp.as_file().metadata()?.len() <= crate::dataset_ingestion::input::DOCUMENT_CAP,
        "locked profile exceeds 8 MiB"
    );
    temp.persist_noclobber(path).map_err(|e| e.error)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::{
        fs,
        thread,
    };

    use super::*;

    #[test]
    fn competing_writers_publish_one_complete_copy() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("locked.json");
        let contenders = [
            json!({"profile_id":"first"}),
            json!({"profile_id":"second"}),
        ];
        let outcomes = thread::scope(|scope| {
            let path = path.as_path();
            contenders
                .each_ref()
                .map(|value| scope.spawn(move || write(path, value)))
                .map(|task| task.join().unwrap())
        });
        let winner = match outcomes {
            [Ok(()), Err(_)] => 0,
            [Err(_), Ok(())] => 1,
            _ => anyhow::bail!("expected exactly one successful profile writer"),
        };
        assert_eq!(
            serde_json::from_slice::<Value>(&fs::read(&path)?)?,
            contenders[winner]
        );
        assert_eq!(dir.path().read_dir()?.count(), 1);
        Ok(())
    }

    #[test]
    fn serialized_size_is_inclusive_and_overflow_leaves_no_tempfile() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let limit = crate::dataset_ingestion::input::DOCUMENT_CAP;
        let exact = dir.path().join("exact.json");
        write(&exact, &Value::String("x".repeat(limit as usize - 2)))?;
        assert_eq!(fs::metadata(exact)?.len(), limit);
        let oversized = dir.path().join("oversized.yaml");
        assert!(write(&oversized, &Value::String("x".repeat(limit as usize + 1))).is_err());
        assert!(!oversized.exists());
        assert_eq!(dir.path().read_dir()?.count(), 1);
        Ok(())
    }
}
