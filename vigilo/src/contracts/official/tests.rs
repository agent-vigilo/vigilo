use super::{
    paging::PageRequest,
    *,
};

const PIN: SnapshotPin = SnapshotPin {
    manifest: [1; 32],
    root: [2; 32],
};

#[test]
fn selectors_are_exclusive_and_exact() {
    let id = "vigilo/Case_Name-1:1.0.0";
    let name = "Case_Name-1";
    assert_eq!(
        Selection::parse(Some(id), None, false).unwrap(),
        Selection::Exact(Exact::parse(id).unwrap())
    );
    assert_eq!(
        Selection::parse(None, Some(name), false).unwrap(),
        Selection::LatestCompatible(Name::parse(name).unwrap())
    );
    assert_eq!(Selection::parse(None, None, true).unwrap(), Selection::All);
    for (exact, latest, all) in [
        (None, None, false),
        (Some(id), Some(name), false),
        (Some(id), None, true),
        (None, Some(name), true),
        (Some(id), Some(name), true),
    ] {
        assert!(Selection::parse(exact, latest, all).is_err());
    }
    for value in [
        "",
        name,
        "acme/a:1.0.0",
        " vigilo/a:1.0.0",
        "vigilo/a:1.0.0 ",
        "vigilo/a:1.0.0+1",
        "vigilo/a:1.0.0-rc",
        "vigilo/a:1.0",
        "vigilo/a:01.2.3",
        &format!("{id}@v1:{}", "0".repeat(64)),
    ] {
        assert!(Exact::parse(value).is_err(), "{value}");
    }
    let max = "a".repeat(MAX_REFERENCE_BYTES - "vigilo/:0.0.0".len());
    assert!(Name::parse(&max).is_ok());
    for value in ["", id, "a/b", "a:1.0.0", "a b", &format!("{max}a")] {
        assert!(Name::parse(value).is_err());
    }
}

#[test]
fn search_is_literal_and_matches_one_field_at_a_time() -> Result<()> {
    for (text, expected) in [
        ("eVaL", true),
        ("TYPE", true),
        ("CöL", true),
        ("evaltype", false),
        ("%", false),
        ("*", false),
        (" eval ", false),
    ] {
        assert_eq!(
            Search::parse(text)?.matches("Eval", &["type".into()], &["CÖL".into()]),
            expected
        );
    }
    for text in ["", " \n", &"q".repeat(MAX_REFERENCE_BYTES + 1)] {
        assert!(Search::parse(text).is_err());
    }
    Ok(())
}

#[test]
fn paging_limits_and_snapshot_binding() -> Result<()> {
    for limit in [0, 1, 50, 200, 201] {
        let req = PageRequest::new(Query::List, Some(limit), None, None);
        assert_eq!(req.is_ok(), (1..=200).contains(&limit));
    }
    let req = PageRequest::new(Query::List, None, None, None)?;
    assert_eq!(req.limit(), 50);
    assert_eq!(req.pin(), None);
    assert_eq!(req.query(), &Query::List);
    let next = req.continuation(PIN, Position::Inline(1))?;
    let cursor = Some(next.as_str());
    let resumed = PageRequest::new(Query::List, Some(1), None, cursor)?;
    assert_eq!(resumed.pin(), Some(PIN));
    assert_eq!(resumed.position(), Some(Position::Inline(1)));
    for other in [
        SnapshotPin {
            manifest: [3; 32],
            ..PIN
        },
        SnapshotPin {
            root: [4; 32],
            ..PIN
        },
    ] {
        assert!(PageRequest::new(Query::List, None, Some(other), cursor).is_err());
        assert!(resumed.continuation(other, Position::Inline(2)).is_err());
    }
    assert!(PageRequest::new(Query::Search(Search::parse("a")?), None, None, cursor).is_err());
    assert!(resumed.continuation(PIN, Position::Inline(1)).is_err());
    let page = Page::<Summary> {
        items: vec![],
        next: Some(next),
    };
    assert!(serde_json::to_value(page)?["next"].is_string());
    Ok(())
}

#[test]
fn sparse_and_version_continuations_bind_query_and_position() -> Result<()> {
    let search = |q| Ok::<_, anyhow::Error>(Query::Search(Search::parse(q)?));
    let versions = |name| Ok::<_, anyhow::Error>(Query::Versions(Name::parse(name)?));
    let pos = Position::Page {
        index: 4,
        offset: 0,
    };
    let first = PageRequest::new(search("Type")?, None, Some(PIN), None)?;
    let token = first.continuation(PIN, pos)?;
    // Independent v1 encoding for the canonical search "type", fifth page.
    assert_eq!(
        token.as_str(),
        "c1.AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQECAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAlQocJmjrn9LczrBeeiesKHyaM_I0VyUYxy6e9QeZ9ynAAAABQAU9ChLGT8G-mTvPTivDc2Wfm2UY-snHUc2DZICrD9DAw"
    );
    let cursor = Some(token.as_str());
    let next = PageRequest::new(search("TYPE")?, None, Some(PIN), cursor)?;
    assert_eq!(next.position(), Some(pos));
    assert!(
        next.continuation(
            PIN,
            Position::Page {
                index: 3,
                offset: 199
            }
        )
        .is_err()
    );
    for query in [search("other")?, versions("type")?, Query::List] {
        assert!(PageRequest::new(query, None, None, cursor).is_err());
    }
    let history = PageRequest::new(versions("Foo")?, None, None, None)?;
    assert!(history.continuation(PIN, Position::Inline(1)).is_err());
    let token = history.continuation(PIN, pos)?;
    assert!(PageRequest::new(versions("foo")?, None, None, Some(token.as_str())).is_err());
    for bad in [
        Position::Inline(0),
        Position::Inline(100),
        Position::Page {
            index: 0,
            offset: 200,
        },
        Position::Page {
            index: usize::MAX,
            offset: 0,
        },
    ] {
        assert!(first.continuation(PIN, bad).is_err());
    }
    Ok(())
}

#[test]
fn corrupt_or_noncanonical_cursors_fail_before_lookup() -> Result<()> {
    let first = PageRequest::new(Query::List, None, None, None)?;
    let cursor = first.continuation(PIN, Position::Inline(2))?;
    let token = cursor.as_str();
    for bad in [
        "",
        &token[1..],
        &token.replace("c1.", "c2."),
        &format!("{token}="),
        &"a".repeat(1024),
    ] {
        assert!(PageRequest::new(Query::List, None, None, Some(bad)).is_err());
    }
    let mut raw = URL_SAFE_NO_PAD.decode(&token[3..])?;
    for i in 0..raw.len() {
        raw[i] ^= 1;
        let bad = format!("c1.{}", URL_SAFE_NO_PAD.encode(&raw));
        assert!(PageRequest::new(Query::List, None, None, Some(&bad)).is_err());
        raw[i] ^= 1;
    }
    // A valid checksum cannot extend an authenticated two-name directory.
    raw[100] = 3;
    let checksum = blake3::hash(&raw[..101]);
    raw[101..].copy_from_slice(checksum.as_bytes());
    let changed = format!("c1.{}", URL_SAFE_NO_PAD.encode(raw));
    let request = PageRequest::new(Query::List, None, None, Some(&changed))?;
    assert!(request.position().unwrap().check(2, |_| None).is_err());
    Ok(())
}

#[test]
fn exact_warnings_do_not_allow_disabled_or_removed_releases() {
    assert!(matches!(State::Active.exact_warning(), Ok(None)));
    assert!(matches!(
        State::Yanked.exact_warning(),
        Ok(Some(Warning::Yanked))
    ));
    assert!(matches!(
        State::Deprecated.exact_warning(),
        Ok(Some(Warning::Deprecated))
    ));
    assert!(State::Disabled.exact_warning().is_err());
    assert!(State::Removed.exact_warning().is_err());
}
