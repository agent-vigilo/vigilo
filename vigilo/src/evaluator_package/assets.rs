//! README dependency discovery and bounded reads within an evaluator directory.
//! The same normalized paths are checked when decoding an untrusted tarball.

use std::{
    collections::{
        BTreeMap,
        BTreeSet,
    },
    fs,
    io::ErrorKind,
    path::Path,
};

use anyhow::{
    Context,
    ensure,
};
use pulldown_cmark::{
    Event,
    Parser,
    Tag,
};

use super::{
    MANIFEST,
    PackageLimits,
    WASM,
    read_file,
};

pub(crate) const README: &str = "README.md";
pub(crate) type Files = BTreeMap<String, Vec<u8>>;

pub(crate) fn member_path(path: &str) -> anyhow::Result<()> {
    ensure!(
        path.split('/').all(|part| {
            !matches!(part, "" | "." | "..")
                && !part.ends_with(['.', ' '])
                && !part.chars().any(|ch| {
                    ch.is_control() || matches!(ch, '\\' | ':' | '*' | '?' | '"' | '<' | '>' | '|')
                })
        }),
        "invalid evaluator package path: {path}"
    );
    // The regular-file USTAR reader expects paths representable in its name
    // and prefix fields. Use the same encoder's rules for source and tar paths.
    tar::Header::new_ustar()
        .set_path(path)
        .with_context(|| format!("evaluator package path exceeds USTAR limits: {path}"))?;
    Ok(())
}

pub(super) fn limit(path: &str, limits: PackageLimits) -> anyhow::Result<u64> {
    member_path(path)?;
    if path == README {
        return Ok(limits.readme_bytes);
    }
    asset_media_type(path)?;
    Ok(limits.asset_bytes)
}

pub(crate) fn asset_media_type(path: &str) -> anyhow::Result<&'static str> {
    let extension = Path::new(path)
        .extension()
        .and_then(|ext| ext.to_str())
        .unwrap_or_default()
        .to_ascii_lowercase();
    Ok(match extension.as_str() {
        "png" => "image/png",
        "jpg" | "jpeg" => "image/jpeg",
        "webp" => "image/webp",
        "gif" => "image/gif",
        "svg" => "image/svg+xml",
        "md" => "text/markdown",
        "txt" => "text/plain",
        "json" => "application/json",
        "csv" => "text/csv",
        "tsv" => "text/tab-separated-values",
        "yaml" | "yml" => "application/yaml",
        "toml" => "application/toml",
        "pdf" => "application/pdf",
        _ => anyhow::bail!("unsupported evaluator package asset type: {path}"),
    })
}

pub(crate) fn decode_segment(segment: &str) -> anyhow::Result<String> {
    let bytes = segment.as_bytes();
    for (i, byte) in bytes.iter().enumerate() {
        if *byte == b'%' {
            ensure!(
                bytes
                    .get(i + 1..i + 3)
                    .is_some_and(|hex| hex.iter().all(u8::is_ascii_hexdigit)),
                "invalid percent escape in asset path"
            );
        }
    }
    let decoded = percent_encoding::percent_decode_str(segment).decode_utf8()?;
    ensure!(
        !decoded.contains('/'),
        "encoded path separator in asset path"
    );
    Ok(decoded.into_owned())
}

pub(crate) enum Destination<'a> {
    Anchor,
    External(reqwest::Url),
    Local { path: String, suffix: &'a str },
}

/// Share URL interpretation between package validation and rendered documents.
pub(crate) fn destination(url: &str) -> anyhow::Result<Destination<'_>> {
    ensure!(
        !url.chars().any(char::is_control) && !url.contains('\\'),
        "invalid README URL"
    );
    if url.starts_with('#') {
        return Ok(Destination::Anchor);
    }
    if url
        .split(['/', '?', '#'])
        .next()
        .is_some_and(|part| part.contains(':'))
    {
        let external = reqwest::Url::parse(url).context("invalid external README URL")?;
        ensure!(
            external.scheme() == "https" && external.has_host() && !external.cannot_be_a_base(),
            "unsupported README URL scheme: {url}"
        );
        return Ok(Destination::External(external));
    }
    let end = url.find(['?', '#']).unwrap_or(url.len());
    let path = url[..end]
        .trim_start_matches("./")
        .split('/')
        .map(decode_segment)
        .collect::<anyhow::Result<Vec<_>>>()?
        .join("/");
    member_path(&path)?;
    Ok(Destination::Local {
        path,
        suffix: &url[end..],
    })
}

pub(crate) fn readme_events(readme: &[u8]) -> anyhow::Result<Parser<'_>> {
    Ok(Parser::new(
        std::str::from_utf8(readme).context("README.md must be UTF-8")?,
    ))
}

fn dependencies(readme: &[u8], limits: PackageLimits) -> anyhow::Result<BTreeSet<String>> {
    let mut paths = BTreeSet::new();
    for event in readme_events(readme)? {
        let url = match event {
            Event::Html(_) | Event::InlineHtml(_) => {
                anyhow::bail!("raw HTML is disabled in evaluator READMEs")
            }
            Event::Start(Tag::Link { dest_url, .. } | Tag::Image { dest_url, .. }) => dest_url,
            _ => continue,
        };
        if let Destination::Local { path, .. } = destination(&url)?
            && !matches!(path.as_str(), README | WASM)
        {
            if path == MANIFEST {
                paths.insert(path);
                continue;
            }
            limit(&path, limits)?;
            paths.insert(path);
            ensure!(
                (paths.len() + 3 - usize::from(paths.contains(MANIFEST))) as u64
                    <= limits.file_count,
                "package exceeds file count limit"
            );
        }
    }
    Ok(paths)
}

/// Read a manifest-relative member without following symlinks in its parents.
fn read_member(root: &Path, name: &str, bytes: u64) -> anyhow::Result<Vec<u8>> {
    let mut path = root.to_path_buf();
    let mut parts = name.split('/').peekable();
    while let Some(part) = parts.next() {
        path.push(part);
        if parts.peek().is_some() {
            let metadata = fs::symlink_metadata(&path)
                .with_context(|| format!("inspect {}", path.display()))?;
            ensure!(
                metadata.is_dir(),
                "asset parent must be a real directory: {}",
                path.display()
            );
        }
    }
    read_file(&path, bytes)
}

/// Reserve the local fixture tree during source packaging only. Check the
/// first decoded segment even on case-insensitive filesystems.
pub(crate) fn check_source_path(path: &str) -> anyhow::Result<()> {
    ensure!(
        !path
            .split_once('/')
            .is_some_and(|(part, _)| part.eq_ignore_ascii_case("dev")),
        "dev/ is reserved for local evaluator fixtures"
    );
    Ok(())
}

/// Collect the root README and just the local files referenced by its links.
pub(crate) fn read_source(root: &Path, limits: PackageLimits) -> anyhow::Result<Files> {
    limits.validate()?;
    match fs::symlink_metadata(root.join(README)) {
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(Files::new()),
        result => {
            result?;
        }
    }
    let readme = read_member(
        root,
        README,
        limits.readme_bytes.min(limits.documentation_bytes),
    )?;
    let paths = dependencies(&readme, limits)?;
    for path in &paths {
        check_source_path(path)?;
    }
    let mut files = Files::from([(README.into(), readme)]);
    let used = files[README].len() as u64;
    read_paths(
        root,
        paths
            .iter()
            .map(String::as_str)
            .filter(|path| *path != MANIFEST),
        limits,
        used,
        &mut files,
    )?;
    Ok(files)
}

/// Read only declared members of an unpacked portable package.
pub(super) fn read_declared<'a>(
    root: &Path,
    paths: impl Iterator<Item = &'a String>,
    limits: PackageLimits,
) -> anyhow::Result<Files> {
    let mut files = Files::new();
    read_paths(root, paths.map(String::as_str), limits, 0, &mut files)?;
    Ok(files)
}

fn read_paths<'a>(
    root: &Path,
    paths: impl Iterator<Item = &'a str>,
    limits: PackageLimits,
    mut used: u64,
    files: &mut Files,
) -> anyhow::Result<()> {
    for path in paths {
        ensure!(
            files.len() as u64 + 3 <= limits.file_count,
            "package exceeds file count limit"
        );
        let bytes = read_member(
            root,
            path,
            limit(path, limits)?.min(limits.documentation_bytes - used),
        )?;
        used += bytes.len() as u64;
        files.insert(path.to_owned(), bytes);
    }
    Ok(())
}

/// Enforce the README's exact dependency set and the common package limits.
pub(super) fn validate(files: &Files, limits: PackageLimits) -> anyhow::Result<bool> {
    ensure!(
        files.len() as u64 + 2 <= limits.file_count,
        "package exceeds file count limit"
    );
    if files.is_empty() {
        return Ok(false);
    }
    let mut remaining = limits.documentation_bytes;
    for (path, bytes) in files {
        let length = bytes.len() as u64;
        ensure!(
            length <= limit(path, limits)?,
            "package member exceeds byte limit: {path}"
        );
        remaining = remaining
            .checked_sub(length)
            .context("package documentation exceeds total byte limit")?;
    }
    let readme = files
        .get(README)
        .context("package assets require README.md")?;
    let mut paths = dependencies(readme, limits)?;
    let links_manifest = paths.remove(MANIFEST);
    ensure!(
        paths.len() + 1 == files.len() && paths.iter().all(|path| files.contains_key(path)),
        "package files do not match the README's local links"
    );
    Ok(links_manifest)
}
