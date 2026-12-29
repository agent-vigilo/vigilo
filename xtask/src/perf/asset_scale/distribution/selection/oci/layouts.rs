//! Compare flat and paged signed metadata using the same loopback client.
//! Only metadata crosses the registry here. Synthetic rows stand for scorer
//! manifests or volumes. Page tags retain blobs across root replacements.
//! The publisher knows exactly which page changed. Readers start from a pin.
use super::*;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
struct Page {
    start: usize,
    blob: Descriptor,
    blake3: String,
}

#[derive(Debug, Serialize, Deserialize)]
struct Root {
    kind: String,
    count: usize,
    width: usize,
    generation: usize,
    inline: Vec<Value>,
    pages: Vec<Page>,
}

fn row(kind: &str, i: usize, edited: bool) -> Value {
    let id = format!("{kind}-{i}-{}", edited && kind != "history");
    let mut descriptor = Descriptor::bytes(RECORDS, id.as_bytes());
    if kind == "volume" {
        descriptor.size = 64 * MIB as u64;
        return json!({"volume":i,"descriptor":descriptor,"blake3":hash(id.as_bytes())});
    }
    descriptor.media_type = "application/vnd.oci.image.manifest.v1+json".into();
    descriptor.size = 1024;
    let name = if kind == "names" {
        format!("eval-{i:04}")
    } else {
        "eval-0000".into()
    };
    let patch = if kind == "names" {
        usize::from(edited)
    } else {
        10000 - i
    };
    let status = if edited && kind == "history" {
        "yanked"
    } else {
        "active"
    };
    json!({"name":name,"version":format!("1.0.{patch}"),"manifest":descriptor,
        "record":hash(id.as_bytes()),"status":status,"abi":"1.0.0","bytes":65536,
        "tasks":["classification"],"collections":1})
}

#[derive(Clone, Copy)]
struct Layout {
    kind: &'static str,
    count: usize,
    width: usize,
    prefix: usize,
}

struct Snapshot {
    root: Root,
    bodies: Vec<Vec<u8>>,
    bytes: Vec<u8>,
    signature: Vec<u8>,
}

impl Snapshot {
    fn make(dir: &Path, signer: &Signer, layout: Layout, edited: bool) -> Result<Self> {
        let Layout {
            kind,
            count,
            width,
            prefix,
        } = layout;
        let mut root = Root {
            kind: kind.into(),
            count,
            width,
            generation: usize::from(edited),
            inline: (0..prefix).map(|i| row(kind, i, false)).collect(),
            pages: vec![],
        };
        let mut bodies = vec![];
        for start in (prefix..count).step_by(width) {
            let records = (start..count.min(start + width))
                .map(|i| row(kind, i, edited && i == count - 1))
                .collect::<Vec<_>>();
            if width == count {
                root.inline = records;
            } else {
                let bytes = serde_json::to_vec(&records)?;
                root.pages.push(Page {
                    start,
                    blob: Descriptor::bytes(INDEX, &bytes),
                    blake3: hash(&bytes),
                });
                bodies.push(bytes);
            }
        }
        let bytes = serde_json::to_vec(&root)?;
        let path = dir.join("root");
        fs::write(&path, &bytes)?;
        let signature = signer.sign(DIRECTORY, &path)?;
        Ok(Self {
            root,
            bodies,
            bytes,
            signature,
        })
    }

    fn publish(&self, o: &mut Origin, repo: &str, old: Option<&Self>) -> Result<Descriptor> {
        for (i, page) in self.root.pages.iter().enumerate() {
            if old.is_some_and(|s| s.root.pages[i] == *page) {
                continue;
            }
            let tag = format!("page-{}-{i}", self.root.generation);
            o.publish(repo, &tag, &Manifest::new(vec![page.blob.clone()]), |_| {
                Ok(Body::from(self.bodies[i].clone()))
            })?;
        }
        let manifest = Manifest::new(vec![
            Descriptor::bytes(LIST, &self.bytes),
            Descriptor::bytes(SIG, &self.signature),
        ]);
        o.publish(
            repo,
            &format!("root-{}", self.root.generation),
            &manifest,
            |i| {
                Ok(Body::from(if i == 0 {
                    self.bytes.clone()
                } else {
                    self.signature.clone()
                }))
            },
        )
    }
}

fn read_root(o: &mut Origin, repo: &str, signer: &Signer, pin: &Descriptor) -> Result<Root> {
    let m = o.manifest(repo, pin)?;
    ensure!(m.layers.len() == 2 && m.layers[0].media_type == LIST && m.layers[1].media_type == SIG);
    let bytes = o.small(repo, &m.layers[0])?;
    let sig = o.small(repo, &m.layers[1])?;
    let statement = format!(
        "vigilo/evaluator-publication/v2\n{DIRECTORY}\n{}\n",
        hash(&bytes)
    );
    UnparsedPublicKey::new(&ML_DSA_87, &signer.public_der)
        .verify(statement.as_bytes(), &sig)
        .map_err(|_| anyhow::anyhow!("bad snapshot signature"))?;
    Ok(serde_json::from_slice(&bytes)?)
}

/// Verified cache keyed by the complete page commitment, never by position alone.
type CachePages = std::collections::BTreeMap<String, Vec<u8>>;

fn read_page(
    o: &mut Origin,
    repo: &str,
    page: &Page,
    cache: &mut CachePages,
) -> Result<Vec<Value>> {
    let bytes = if let Some(bytes) = cache.get(&page.blake3) {
        page.blob.verify(bytes)?;
        bytes
    } else {
        let bytes = o.small(repo, &page.blob)?;
        ensure!(hash(&bytes) == page.blake3);
        cache.entry(page.blake3.clone()).or_insert(bytes)
    };
    Ok(serde_json::from_slice(bytes)?)
}

fn full(o: &mut Origin, repo: &str, root: &Root, cache: &mut CachePages) -> Result<Vec<Value>> {
    let mut rows = root.inline.clone();
    for page in &root.pages {
        ensure!(page.start == rows.len());
        rows.extend(read_page(o, repo, page, cache)?);
    }
    ensure!(rows.len() == root.count);
    Ok(rows)
}

fn trial(o: &mut Origin, dir: &Path, signer: &Signer, repo: &str, layout: Layout) -> Result<Value> {
    let Layout {
        kind,
        count,
        width,
        prefix,
    } = layout;
    let base = Snapshot::make(dir, signer, layout, false)?;
    let mut stats = json!({"kind":kind,"prefix":prefix,"count":count,"width":width,"root":base.bytes.len(),
        "pages":base.bodies.len(),"largest_page":base.bodies.iter().map(Vec::len).max().unwrap_or_default()});
    if base.bytes.len() > MIB {
        stats["oversize"] = true.into();
        return Ok(stats);
    }
    let next = Snapshot::make(dir, signer, layout, true)?;
    let pin = o.timed(&mut stats, "publish", |o| base.publish(o, repo, None))?;
    let take = if kind == "volume" { 1 } else { 50 };
    let expected = (0..count).map(|i| row(kind, i, false)).collect::<Vec<_>>();
    let first = o.timed(&mut stats, "first", |o| {
        let root = read_root(o, repo, signer, &pin)?;
        let mut rows = if root.inline.is_empty() {
            let page = root.pages.first().context("missing first page")?;
            read_page(o, repo, page, &mut CachePages::new())?
        } else {
            root.inline
        };
        rows.truncate(take);
        Ok(rows)
    })?;
    ensure!(first == expected[..take]);
    let mut cache = CachePages::new();
    let (root, rows) = o.timed(&mut stats, "scan", |o| {
        let root = read_root(o, repo, signer, &pin)?;
        let rows = full(o, repo, &root, &mut cache)?;
        Ok((root, rows))
    })?;
    ensure!(rows == expected && root.generation == 0 && root.kind == kind);
    drop(rows);
    let replay = o.timed(&mut stats, "cached", |o| full(o, repo, &root, &mut cache))?;
    ensure!(replay == expected && stats["cached"]["io"]["get"] == 0);
    drop(replay);
    if root.pages.len() >= 2 {
        let mut partial = CachePages::new();
        read_page(o, repo, &root.pages[0], &mut partial)?;
        let interrupted = o.transfer(repo, &root.pages[1].blob, None, &mut |_| {
            anyhow::bail!("cancelled")
        });
        ensure!(interrupted.is_err_and(|e| e.to_string() == "cancelled") && partial.len() == 1);
        let resumed = o.timed(&mut stats, "resume", |o| full(o, repo, &root, &mut partial))?;
        ensure!(resumed == expected && stats["resume"]["io"]["get"] == root.pages.len() - 1);
    }
    let updated = o.timed(&mut stats, "update", |o| next.publish(o, repo, Some(&base)))?;
    let retry = o.timed(&mut stats, "retry", |o| next.publish(o, repo, Some(&base)))?;
    ensure!(
        retry == updated && stats["retry"]["io"]["put"] == 0 && stats["retry"]["io"]["post"] == 0
    );
    let refreshed = o.timed(&mut stats, "refresh", |o| {
        let root = read_root(o, repo, signer, &updated)?;
        ensure!(root.generation == 1);
        full(o, repo, &root, &mut cache)
    })?;
    ensure!(
        refreshed[..count - 1] == expected[..count - 1]
            && refreshed[count - 1] == row(kind, count - 1, true)
    );
    ensure!(stats["refresh"]["io"]["get"] == if width == count { 3 } else { 4 });
    let old = read_root(o, repo, signer, &pin)?;
    ensure!(full(o, repo, &old, &mut CachePages::new())? == expected);
    Ok(stats)
}

pub(super) fn campaign(port: u16, dir: &Path) -> Result<Value> {
    let mut o = Origin::new(port)?;
    let signer = Signer::generate()?;
    let mut cases = vec![];
    for kind in ["names", "history"] {
        for n in [100, 1000] {
            for width in [50, 200, n] {
                if width <= n {
                    cases.push(Layout {
                        kind,
                        count: n,
                        width,
                        prefix: 0,
                    });
                    if width == 200 && kind == "names" {
                        cases.push(Layout {
                            kind,
                            count: n,
                            width,
                            prefix: 50,
                        });
                    }
                }
            }
        }
    }
    for width in [200, 10000] {
        cases.push(Layout {
            kind: "history",
            count: 10000,
            width,
            prefix: 0,
        });
    }
    for n in [2048, 8192] {
        for width in [64, 256, 1024, n] {
            cases.push(Layout {
                kind: "volume",
                count: n,
                width,
                prefix: 0,
            });
        }
    }
    let mut samples = vec![];
    for round in 0..=4 {
        for (i, &layout) in cases.iter().enumerate() {
            let mut stats = trial(
                &mut o,
                dir,
                &signer,
                &format!("layout/r{round}/i{i}"),
                layout,
            )?;
            if round > 0 {
                stats["round"] = round.into();
                samples.push(stats);
            }
        }
        cases.reverse();
    }
    let mut sources = blake3::Hasher::new();
    for file in [
        include_bytes!("layouts.rs").as_slice(),
        include_bytes!("../oci.rs"),
        include_bytes!("client.rs"),
        include_bytes!("registry.rs"),
        include_bytes!("../../../../../evaluator_signing.rs"),
    ] {
        sources.update(file);
    }
    #[cfg(target_os = "linux")]
    let peak = crate::perf::process::linux_peak_rss_bytes(std::process::id()).context("no RSS")?;
    #[cfg(not(target_os = "linux"))]
    let peak = 0;
    Ok(
        json!({"schema":"evaluator-layouts/v1","image":registry::IMAGE,"peak_rss":peak,
        "benchmark_blake3":sources.finalize().to_hex().to_string(),"samples":samples}),
    )
}
