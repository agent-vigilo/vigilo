//! Page the verified file boundaries in authored order. The continuation
//! identifies the last exclusive case boundary, never a storage location.
//! Cursor scope prevents accidental reuse. Every page rechecks access.
use base64::{
    Engine as _,
    engine::general_purpose::URL_SAFE_NO_PAD,
};
use serde::{
    Deserialize,
    Serialize,
};

use super::{
    CancellationToken,
    DatasetClient,
    Error,
    UserContext,
    Uuid,
    workflow,
};
pub use crate::contracts::case_storage::BundledOrigin;
use crate::contracts::case_storage::SourceFile;

/// Request a page of named sources. Inline datasets have no named sources.
#[derive(Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ListSourcesRequest {
    /// 1 through 100 files, default 50.
    pub page_size: u16,
    /// Opaque continuation from the same caller and upload.
    pub cursor: Option<String>,
}
impl Default for ListSourcesRequest {
    fn default() -> Self {
        Self {
            page_size: 50,
            cursor: None,
        }
    }
}

/// One pinned file and its zero-based, half-open publication range.
#[derive(Debug, Serialize)]
pub struct SourceSummary {
    pub path: String,
    /// Only bundled files carry evaluator release evidence.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub origin: Option<BundledOrigin>,
    pub range_start: i32,
    pub range_end: i32,
    pub case_count: i32,
}

/// Named files in declaration order. Pass `next` to continue.
#[derive(Debug, Serialize)]
pub struct SourcePage {
    pub items: Vec<SourceSummary>,
    pub next: Option<String>,
}

const INVALID: Error = Error::InvalidInput("invalid dataset source cursor");

fn token(caller: Option<UserContext>, id: Uuid, end: i32) -> String {
    let mut scope = blake3::Hasher::new_derive_key("vigilo dataset sources cursor v1");
    if let Some(user) = caller {
        scope
            .update(user.tenant_id().as_bytes())
            .update(user.actor_id().as_bytes());
    }
    let position = end.to_be_bytes();
    let digest = scope.update(id.as_bytes()).update(&position).finalize();
    let mut bytes = [0; 36];
    bytes[..4].copy_from_slice(&position);
    bytes[4..].copy_from_slice(digest.as_bytes());
    URL_SAFE_NO_PAD.encode(bytes)
}

impl ListSourcesRequest {
    fn after(&self, caller: Option<UserContext>, id: Uuid) -> Result<i32, Error> {
        if !(1..=100).contains(&self.page_size) {
            return Err(Error::InvalidInput(
                "source page size must be 1 through 100",
            ));
        }
        let Some(value) = &self.cursor else {
            return Ok(0);
        };
        let mut bytes = [0; 36];
        if value.len() != 48
            || URL_SAFE_NO_PAD
                .decode_slice(value, &mut bytes)
                .map_err(|_| INVALID)?
                != 36
        {
            return Err(INVALID);
        }
        let end = i32::from_be_bytes(bytes[..4].try_into().unwrap());
        if end <= 0 || token(caller, id, end) != *value {
            return Err(INVALID);
        }
        Ok(end)
    }
}

fn page(
    files: &[SourceFile],
    after: i32,
    size: u16,
    caller: Option<UserContext>,
    id: Uuid,
) -> Result<SourcePage, Error> {
    let start = if after == 0 {
        0
    } else {
        let index = files
            .binary_search_by_key(&after, |file| file.end)
            .map_err(|_| INVALID)?
            + 1;
        if index >= files.len() {
            return Err(INVALID);
        }
        index
    };
    let mut end = after;
    let items: Vec<_> = files[start..]
        .iter()
        .take(size.into())
        .map(|file| {
            let range_start = end;
            end = file.end;
            SourceSummary {
                path: file.path.clone(),
                origin: file.origin.clone(),
                range_start,
                range_end: end,
                case_count: end - range_start,
            }
        })
        .collect();
    let next = (start + items.len() < files.len()).then(|| token(caller, id, end));
    Ok(SourcePage { items, next })
}

impl DatasetClient {
    /// Read only the finalized manifest and source metadata under export authority.
    pub async fn list_sources(
        &self,
        id: Uuid,
        request: ListSourcesRequest,
        cancel: &CancellationToken,
    ) -> Result<SourcePage, Error> {
        let after = request.after(self.caller, id)?;
        let read = Box::pin(async {
            let publication = self.open_export(id, cancel).await?;
            let (_, fields, _) = publication
                .reader(cancel)
                .open(&publication.manifest)
                .await?;
            Ok(page(
                &fields.files,
                after,
                request.page_size,
                self.caller,
                id,
            )?)
        });
        tokio::select! {
            biased;
            _=cancel.cancelled()=>Err(Error::Cancelled),
            result=read=>result.map_err(|e|workflow::error(e,Some(id),cancel)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn source_pages_bind_scope_and_seek_only_real_boundaries() {
        let caller = |tenant, actor| {
            Some(UserContext::new(Uuid::from_u128(tenant), Uuid::from_u128(actor)).unwrap())
        };
        let user = caller(1, 2);
        let id = Uuid::from_u128(4);
        let files = [
            SourceFile {
                origin: None,
                path: "z".into(),
                end: 3,
            },
            SourceFile {
                origin: None,
                path: "a".into(),
                end: 7,
            },
        ];
        let first = page(&files, 0, 1, user, id).unwrap();
        assert_eq!(first.items[0].path, "z");
        assert!(
            serde_json::to_value(&first.items[0])
                .unwrap()
                .get("origin")
                .is_none()
        );
        let request = ListSourcesRequest {
            cursor: first.next,
            ..Default::default()
        };
        let pos = request.after(user, id).unwrap();
        let last = page(&files, pos, 100, user, id).unwrap();
        let item = &last.items[0];
        assert_eq!(
            (
                &*item.path,
                item.range_start,
                item.range_end,
                item.case_count
            ),
            ("a", 3, 7, 4)
        );
        assert!(last.next.is_none());
        for other in [None, caller(1, 3), caller(3, 2)] {
            assert!(request.after(other, id).is_err());
        }
        assert!(request.after(user, Uuid::from_u128(5)).is_err());
        for end in [2, 7, 8] {
            assert!(page(&files, end, 1, user, id).is_err());
        }
        for value in [
            "!".repeat(48),
            "x".repeat(1025),
            String::new(),
            token(user, id, -1),
        ] {
            assert!(
                ListSourcesRequest {
                    cursor: Some(value),
                    ..Default::default()
                }
                .after(user, id)
                .is_err()
            );
        }
        for page_size in [0, 101] {
            assert!(
                ListSourcesRequest {
                    page_size,
                    cursor: None
                }
                .after(user, id)
                .is_err()
            );
        }
        assert!(page(&[], 0, 1, user, id).unwrap().items.is_empty());
    }
}
