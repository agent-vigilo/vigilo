//! Signed, metadata-only mirror. No current tag, release proof, payload,
//! registry client or service is required to list names and versions.
use super::*;
use crate::{
    contracts::official::{
        AsOf,
        BrowsePage,
        Position,
        Query,
        Search,
        SnapshotPin,
        paging::PageRequest,
    },
    core_evaluators::online::CLIENT_BUILDS,
};

struct Fixture {
    dir: tempfile::TempDir,
    keys: Arc<Trust>,
    reader: Reader,
    pages: Vec<Value>,
}

fn put(files: &mut HashMap<String, Vec<u8>>, kind: &str, data: Vec<u8>) -> String {
    let digest = sha(&data);
    files.insert(format!("directory/{kind}/{}", &digest[7..]), data);
    digest
}

fn page(files: &mut HashMap<String, Vec<u8>>, data: Value, field: &str, key: &str) -> Value {
    let rows = data[field].as_array().unwrap();
    let bytes = canonical(data.clone());
    let manifest = manifest(&[(&bytes, JSON)]);
    let address = put(files, "manifests", manifest);
    let page = pin(&bytes);
    files.insert(
        format!(
            "directory/locators/page-{}",
            page["blake3"].as_str().unwrap()
        ),
        address.into_bytes(),
    );
    put(files, "blobs", bytes);
    json!({"first":rows[0][key],"last":rows.last().unwrap()[key],"count":rows.len(),"page":page})
}

impl Fixture {
    fn new() -> Result<Self> {
        let mut files = HashMap::new();
        let template = read(&file("current.json"))["names"][0].clone();
        let mut history = read(&file("sample.json"));
        history["name"] = json!("zebra");
        let row = history["versions"][0].clone();
        let mut ranges = vec![];
        for i in (1..=4).rev() {
            let mut rows = vec![];
            for v in [2 * i, 2 * i - 1] {
                let mut item = row.clone();
                item["version"] = json!(format!("{v}.0.0"));
                if v == 7 {
                    item["state"] = json!("yanked");
                }
                if v == 6 {
                    item["wit"]["version"] = json!("99.0.0");
                }
                rows.push(item);
            }
            history["versions"] = json!(rows);
            ranges.push(page(&mut files, history.clone(), "versions", "version"));
        }
        let mut names = Vec::new();
        for id in [
            "a", "b", "c", "d", "e", "f", "g", "h", "i", "j", "k", "zebra",
        ] {
            let mut name = template.clone();
            name["name"] = json!(id);
            if id == "zebra" {
                name["latest"] = json!("8.0.0");
                name["history"] = json!(ranges);
                name["task_types"] = json!(["TextMatch"]);
                name["collections"] = json!(["suite"]);
            }
            names.push(name);
        }
        let pages: Vec<_> = names[2..]
            .chunks(2)
            .map(|part| {
                page(
                    &mut files,
                    json!({"format":"vigilo/evaluator-names/v1","names":part}),
                    "names",
                    "name",
                )
            })
            .collect();
        let body = canonical(
            json!({"format":"vigilo/evaluator-directory/v1","generation":1,"names":&names[..2],"pages":pages}),
        );
        let (keys, sign) = fixture_for(Purpose::Directory);
        let sig = sign(&body);
        let proof = manifest(&[(&body, JSON), (&sig, "application/jose+json")]);
        let pin = SnapshotPin {
            manifest: oci::sha(&proof),
            root: *blake3::hash(&body).as_bytes(),
        };
        put(&mut files, "manifests", proof);
        put(&mut files, "blobs", body);
        put(&mut files, "blobs", sig);
        let dir = tempfile::tempdir()?;
        write_mirror(
            dir.path(),
            Mirror {
                files,
                reads: vec![],
            },
        )?;
        Ok(Self {
            reader: reader(dir.path(), &pin.encode())?,
            dir,
            keys: Arc::new(keys),
            pages,
        })
    }
    fn locator(&self, i: usize) -> PathBuf {
        self.dir.path().join(format!(
            "directory/locators/page-{}",
            self.pages[i]["page"]["blake3"].as_str().unwrap()
        ))
    }
    async fn get(
        &self,
        query: Query,
        limit: usize,
        cursor: Option<&str>,
    ) -> Result<AsOf<BrowsePage>> {
        let request = PageRequest::new(query, Some(limit), None, cursor)?;
        self.reader
            .browse(self.keys.clone(), request, &CancellationToken::new())
            .await
    }
    async fn names(
        &self,
        query: Query,
        limit: usize,
        cursor: Option<&str>,
    ) -> Result<(Vec<String>, Option<String>)> {
        let response = self.get(query, limit, cursor).await?;
        ensure!(response.generation == 1);
        let BrowsePage::Names(page) = response.result else {
            anyhow::bail!("expected names")
        };
        Ok((
            page.items
                .into_iter()
                .map(|item| item.name.as_str().to_owned())
                .collect(),
            page.next.map(|c| c.as_str().to_owned()),
        ))
    }
}

fn versions(name: &str) -> Result<Query> {
    Ok(Query::Versions(crate::contracts::official::Name::parse(
        name,
    )?))
}

#[tokio::test]
async fn concatenated_names_resume_inside_inline_and_spilled_pages() -> Result<()> {
    let fixture = Fixture::new()?;
    let mut cursor = None;
    let mut all = Vec::new();
    for limit in [1, 2, 3, 4, 2] {
        let (items, next) = fixture.names(Query::List, limit, cursor.as_deref()).await?;
        assert_eq!(items.len(), limit);
        all.extend(items);
        cursor = next;
    }
    assert!(cursor.is_none());
    assert_eq!(
        all,
        [
            "a", "b", "c", "d", "e", "f", "g", "h", "i", "j", "k", "zebra"
        ]
    );
    Ok(())
}

#[tokio::test]
async fn sparse_search_can_resume_after_empty_page_without_network() -> Result<()> {
    let f = Fixture::new()?;
    for query in ["ZeB", "MATCH", "SuItE", "absent"] {
        let search = || Search::parse(query).map(Query::Search);
        let (items, next) = f.names(search()?, 50, None).await?;
        assert!(items.is_empty());
        let cursor = next.context("missing sparse cursor")?;
        let (items, next) = f.names(search()?, 50, Some(&cursor)).await?;
        assert_eq!(
            items,
            if query == "absent" {
                vec![]
            } else {
                vec!["zebra"]
            }
        );
        assert!(next.is_none());
    }
    assert_eq!(CLIENT_BUILDS.load(std::sync::atomic::Ordering::Relaxed), 0);
    Ok(())
}

#[tokio::test]
async fn history_charges_direct_name_lookup_and_preserves_all_states() -> Result<()> {
    let f = Fixture::new()?;
    fs::remove_file(f.locator(0))?;
    let mut refs = Vec::new();
    let mut cursor = None;
    for (limit, count) in [(1, 1), (200, 5), (200, 2)] {
        let result = f.get(versions("zebra")?, limit, cursor.as_deref()).await?;
        let BrowsePage::Versions(page) = result.result else {
            anyhow::bail!("expected history")
        };
        assert_eq!(page.items.len(), count);
        for item in page.items {
            if refs.len() == 1 {
                assert_eq!(item.state, crate::contracts::official::State::Yanked);
            }
            assert_eq!(item.compatible, refs.len() != 2);
            refs.push(item.reference.as_str().to_owned());
        }
        cursor = page.next.map(|c| c.as_str().to_owned());
    }
    assert!(cursor.is_none());
    assert_eq!(
        refs,
        (1..=8)
            .rev()
            .map(|v| format!("vigilo/zebra:{v}.0.0"))
            .collect::<Vec<_>>()
    );
    for name in ["Zebra", "y", "zz"] {
        assert!(f.get(versions(name)?, 50, None).await.is_err());
    }
    Ok(())
}

#[tokio::test]
async fn exact_boundary_does_not_prefetch_and_bad_pages_never_fall_back() -> Result<()> {
    let f = Fixture::new()?;
    let path = f.locator(1);
    let locator = fs::read_to_string(&path)?;
    fs::remove_file(&path)?;
    let (first, next) = f.names(Query::List, 4, None).await?;
    assert_eq!(first, ["a", "b", "c", "d"]);
    let token = next.context("expected continuation")?;
    assert!(f.names(Query::List, 50, Some(&token)).await.is_err());
    fs::write(path, &locator)?;
    let m = read(&fs::read(
        f.dir
            .path()
            .join(format!("directory/manifests/{}", &locator[7..])),
    )?);
    let digest = m["layers"][0]["digest"].as_str().unwrap();
    let blob = f
        .dir
        .path()
        .join(format!("directory/blobs/{}", &digest[7..]));
    let mut data = fs::read(&blob)?;
    data[0] ^= 1;
    fs::write(blob, data)?;
    assert!(f.names(Query::List, 50, None).await.is_err());
    let req = PageRequest::new(Query::List, None, None, Some(&token))?;
    let forged = req.continuation(
        req.pin().unwrap(),
        Position::Page {
            index: 4,
            offset: 2,
        },
    )?;
    assert!(
        f.names(Query::List, 50, Some(forged.as_str()))
            .await
            .is_err()
    );
    let conflict = PageRequest::new(
        Query::List,
        None,
        Some(SnapshotPin::parse(&current())?),
        None,
    )?;
    assert!(
        f.reader
            .browse(f.keys.clone(), conflict, &CancellationToken::new())
            .await
            .is_err()
    );
    Ok(())
}
