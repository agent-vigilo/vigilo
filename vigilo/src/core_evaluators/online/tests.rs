//! Pure admission checks. The opt-in evaluator_oci_services target exercises
//! actual sockets, registry retention and transport failure recovery.
use super::*;

fn policy() -> Result<Policy> {
    Ok(Policy {
        registry: Url::parse("https://registry.example/")?,
        realm: Url::parse("https://auth.example/token")?,
        service: "registry.example".into(),
        redirects: vec![Url::parse("https://download.example/")?.origin()],
    })
}

#[test]
fn challenge_is_bound_to_one_exact_pull_scope() -> Result<()> {
    let policy = policy()?;
    let scope = "repository:agent-vigilo/directory:pull";
    let good = format!(
        r#"Bearer realm="{}", service="{}",scope="{scope}""#,
        policy.realm, policy.service
    );
    validate_challenge(&good, &policy, scope)?;
    for invalid in [
        format!(r#"{good},scope="{scope}""#),
        good.replace("registry.example", "another.example"),
        good.replace("/token", "/token?redirect"),
        good.replace("directory", "evaluator"),
        good.replace("pull", "push"),
        good.replace("Bearer", "Basic"),
        format!("{good},Basic realm=\"other\""),
    ] {
        assert!(validate_challenge(&invalid, &policy, scope).is_err());
    }
    Ok(())
}

#[test]
fn signed_redirect_queries_never_change_the_permitted_origin() -> Result<()> {
    let policy = policy()?;
    policy.redirect("https://download.example/item?sig=test")?;
    for invalid in [
        "http://download.example/item",
        "https://download.example:444/item",
        "https://download.example.invalid/item",
        "https://user@download.example/item",
        "https://download.example/item#foo",
        "/relative",
    ] {
        assert!(policy.redirect(invalid).is_err());
    }
    Ok(())
}

#[test]
fn only_derived_locators_and_nonempty_checked_intervals_are_requested() {
    for selector in [
        "latest",
        "../current",
        "current?tag=a",
        "page-abc",
        "root-x",
        "sha256:ffff",
    ] {
        assert!(
            Object::Manifest {
                selector,
                size: None
            }
            .path()
            .is_err()
        );
    }
    let digest = oci::digest_text(&[0; 32]);
    for (start, len, ok) in [
        (0, 10, true),
        (9, 1, true),
        (0, 0, false),
        (9, 2, false),
        (1, u64::MAX, false),
    ] {
        assert_eq!(
            Object::Blob {
                digest: &digest,
                size: 10,
                span: Some((start, len))
            }
            .path()
            .is_ok(),
            ok
        );
    }
}

#[test]
fn duplicate_control_headers_are_rejected() -> Result<()> {
    let mut headers = reqwest::header::HeaderMap::new();
    headers.append(LOCATION, "https://download.example/a".parse()?);
    headers.append(LOCATION, "https://download.example/b".parse()?);
    assert!(single(&headers, LOCATION).is_err());
    Ok(())
}
