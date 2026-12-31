//! Hold the selected release fixed while adding synthetic neighbours.
//! Only the target proof is materialized. Compare every metadata row after
//! each update and verify the old pin again against its original pages.
use aws_lc_rs::{
    encoding::AsDer,
    signature::{
        KeyPair as _,
        ML_DSA_87_SIGNING,
        PqdsaKeyPair,
    },
};

use super::*;

const NAME: &str = "sentiment-basic-en";

struct Snapshot {
    root: Proof,
    pages: Vec<Vec<u8>>,
    rows: Vec<Value>,
    history: bool,
}

fn sign(root: Value, key: &PqdsaKeyPair) -> Result<Proof> {
    let body = canonical(root)?;
    let protected = header("directory-v1")?;
    let input = format!("{protected}.{}", URL_SAFE_NO_PAD.encode(&body));
    let mut raw = vec![0; 4627];
    ensure!(key.sign(input.as_bytes(), &mut raw).ok() == Some(raw.len()));
    let signature =
        canonical(json!({"protected":protected,"signature":URL_SAFE_NO_PAD.encode(raw)}))?;
    let key = key
        .public_key()
        .as_der()
        .ok()
        .context("public key")?
        .as_ref()
        .to_vec();
    Ok(Proof {
        body,
        signature,
        key,
        kind: "directory-v1",
    })
}

fn ranges(case: &str, edited: bool) -> Vec<usize> {
    match (case, edited) {
        ("spill", false) => vec![100],
        ("spill", true) => vec![50, 51],
        ("split", false) => vec![50, 200, 200, 200, 200, 150],
        ("split", true) => vec![50, 100, 101, 200, 200, 200, 150],
        ("history", _) => {
            let mut widths = vec![0];
            if edited {
                widths.push(1);
            }
            widths.extend([200; 50]);
            widths
        }
        _ => unreachable!(),
    }
}

impl Snapshot {
    fn build(case: &str, key: &PqdsaKeyPair, previous: Option<&Self>) -> Result<Self> {
        let history = case == "history";
        let edited = previous.is_some();
        let mut target = decode(&fixture("current.json")?)?["names"][1].clone();
        let actual = decode(&fixture("sentiment-basic-en.json")?)?["versions"][0].clone();
        let widths = ranges(case, edited);
        let n = widths.iter().sum::<usize>();
        let mut rows = Vec::new();
        for i in 0..n {
            if history {
                let mut row = actual.clone();
                if i + 1 < n {
                    row["version"] = format!("1.0.{}", n - i - 1).into();
                    row["publication_id"] =
                        format!("v1:{}", hash(text(&row["version"])?.as_bytes())).into();
                }
                rows.push(row);
            } else {
                let mut row = target.clone();
                let pos = if case == "spill" { 75 } else { 150 };
                if i != pos {
                    row["name"] = if i < pos {
                        format!("a{i:05}")
                    } else {
                        format!("z{:05}", i - usize::from(edited))
                    }
                    .into();
                }
                rows.push(row);
            }
        }
        let mut root = json!({"format":"vigilo/evaluator-directory/v1","generation":1,"names":rows[..widths[0]],"pages":[]});
        if let Some(old) = previous {
            root["generation"] = 2.into();
            root["previous"] = hash(&old.root.body).into();
            let mut restored = rows.clone();
            restored.remove(match case {
                "history" => 0,
                "spill" => 76,
                _ => 151,
            });
            ensure!(restored == old.rows);
        }
        let mut pages = vec![];
        let mut descriptors = vec![];
        let mut offset = widths[0];
        for &width in &widths[1..] {
            let group = &rows[offset..offset + width];
            let field = if history { "version" } else { "name" };
            let page = canonical(if history {
                json!({"format":"vigilo/evaluator-history/v1","name":NAME,"versions":group})
            } else {
                json!({"format":"vigilo/evaluator-names/v1","names":group})
            })?;
            ensure!(width <= 200 && page.len() <= 4 * MIB);
            descriptors.push(json!({"first":group[0][field],"last":group[width-1][field],"count":width,"page":pin(&page)}));
            pages.push(page);
            offset += width;
        }
        if history {
            target["latest"] = rows[0]["version"].clone();
            target["history"] = descriptors.into();
            root["names"] = json!([target]);
        } else {
            root["pages"] = descriptors.into();
        }
        let root = sign(root, key)?;
        root.verify(&root.body, &root.signature)?;
        Ok(Self {
            root,
            pages,
            rows,
            history,
        })
    }
    /// The producer knows which leading pages it just generated. Compare
    /// the entire sealed suffix outside timing before relying on this.
    fn publish(&self, o: &mut Origin, repo: &str, changed: usize) -> Result<Descriptor> {
        for page in &self.pages[..changed] {
            store_page(o, repo, page)?;
        }
        self.root.publish(o, repo)
    }
    fn scan(&self, o: &mut Origin, repo: &str, d: &Descriptor) -> Result<()> {
        let root = self.root.fetch(o, repo, d)?;
        let (ranges, field, mut offset) = if self.history {
            (&root["names"][0]["history"], "versions", 0)
        } else {
            let inline = root["names"].as_array().context("names")?;
            ensure!(self.rows.starts_with(inline));
            (&root["pages"], "names", inline.len())
        };
        for range in ranges.as_array().context("pages")? {
            let page = get_page(o, repo, &range["page"], None)?;
            let rows = page[field].as_array().context("rows")?;
            ensure!(range["count"] == rows.len() && self.rows[offset..].starts_with(rows));
            offset += rows.len();
        }
        ensure!(offset == self.rows.len());
        Ok(())
    }
    fn lookup(&self, o: &mut Origin, repo: &str, d: &Descriptor) -> Result<Value> {
        let root = self.root.fetch(o, repo, d)?;
        let summary = if self.history {
            root["names"][0].clone()
        } else {
            let page = root["pages"].as_array().context("pages")?.iter().find(|r| {
                r["first"].as_str().is_some_and(|a| a <= NAME)
                    && r["last"].as_str().is_some_and(|b| b >= NAME)
            });
            let body = if let Some(r) = page {
                get_page(o, repo, &r["page"], None)?
            } else {
                root
            };
            body["names"]
                .as_array()
                .context("names")?
                .iter()
                .find(|e| e["name"] == NAME)
                .context("target")?
                .clone()
        };
        let range = summary["history"]
            .as_array()
            .context("history")?
            .iter()
            .find(|r| r["last"] == "0.2.0")
            .context("range")?;
        let page = get_page(o, repo, &range["page"], None)?;
        ensure!(page["name"] == NAME);
        Ok(page["versions"]
            .as_array()
            .context("versions")?
            .iter()
            .find(|v| v["version"] == "0.2.0")
            .context("version")?
            .clone())
    }
}

pub(super) fn trial(o: &mut Origin, v: &Value, round: usize, case: &str) -> Result<Value> {
    let key = PqdsaKeyPair::generate(&ML_DSA_87_SIGNING)
        .ok()
        .context("test signer")?;
    let base = Snapshot::build(case, &key, None)?;
    let next = Snapshot::build(case, &key, Some(&base))?;
    let changed = if case == "split" { 2 } else { 1 };
    let replaced = usize::from(case == "split");
    ensure!(next.pages[changed..] == base.pages[replaced..]);
    ensure!(
        next.pages[..changed]
            .iter()
            .all(|page| !base.pages.contains(page))
    );
    let repo = format!("s{round}/{case}");
    let target = format!("{repo}/target");
    let release = ReleaseProof::load(v, false)?;
    let version = release.proof.publish(o, &target)?;
    if !base.history {
        store_page(o, &repo, &release.page)?;
    }
    let pin = base.publish(o, &repo, base.pages.len())?;
    base.scan(o, &repo, &pin)?;
    let mut s =
        json!({"name":case,"round":round,"changed":changed,"root_bytes":next.root.body.len()});
    let updated = o.timed(&mut s, "insert", |o| next.publish(o, &repo, changed))?;
    let retry = o.timed(&mut s, "retry", |o| next.publish(o, &repo, changed))?;
    ensure!(
        retry == updated && s["retry"]["io"]["put"] == 0 && s["retry"]["io"]["head"] == changed + 1
    );
    next.scan(o, &repo, &updated)?;
    let expected = decode(&release.page)?["versions"][0].clone();
    for (label, snap, d) in [("lookup", &next, &updated), ("old_pin", &base, &pin)] {
        o.timed(&mut s, label, |o| {
            let row = snap.lookup(o, &repo, d)?;
            ensure!(row == expected);
            release.proof.check(&version, &row["proof"])?;
            release.proof.fetch(o, &target, &version)?;
            Ok(())
        })?;
    }
    ensure!(s["lookup"]["io"]["get"] == if base.history { 8 } else { 10 });
    base.scan(o, &repo, &pin)?;
    Ok(s)
}
