//! Read-only Icechunk repositories (the `icechunk` Cargo feature).
//!
//! [`open_icechunk`] builds the Icechunk storage for a repository URL,
//! opens the repository with the virtual chunk containers the caller
//! authorizes, starts a read-only session at a branch, tag or snapshot,
//! and caches it under a fresh `icechunk+<url>@<kind>:<value>#<n>`
//! identifier. Every other zarrs entry point then finds the session in
//! the store cache by that identifier, like a URL-backed store.
//!
//! The session is wrapped in [`zarrs_icechunk::AsyncIcechunkStore`] and
//! pizzarr's async-to-sync adapter, and cached as a read-only store.

use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use icechunk::config::{Credentials, GcsCredentials, S3Credentials, S3Options};
use icechunk::format::SnapshotId;
use icechunk::repository::{RepositoryErrorKind, VersionInfo};
use icechunk::storage::{
    new_gcs_storage, new_http_storage, new_local_filesystem_storage, new_s3_object_store_storage,
};
use icechunk::virtual_chunks::VirtualChunkContainer;
use icechunk::{ObjectStoreConfig, Repository, Storage};
use serde::Deserialize;
use zarrs::storage::storage_adapter::async_to_sync::{
    AsyncToSyncBlockOn, AsyncToSyncStorageAdapter,
};
use zarrs_icechunk::AsyncIcechunkStore;

use crate::error::PizzarrError;
use crate::runtime::TokioBlockOn;
use crate::store_cache::{self, StorageEntry};

/// Counter that makes every opened session's identifier unique.
static SESSION_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Options for the repository storage or a virtual chunk container.
///
/// Credentials come from the environment (`AWS_*`, `GOOGLE_*`) unless
/// `anonymous` is set. Unknown names are rejected so typos surface.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct StoreOptions {
    /// Unsigned requests (public buckets).
    anonymous: Option<bool>,
    /// S3 region.
    region: Option<String>,
    /// S3-compatible endpoint, e.g. a `MinIO` server.
    endpoint_url: Option<String>,
    /// Allow `http://` S3 endpoints.
    allow_http: Option<bool>,
    /// Virtual chunk containers only: the repository's named container to
    /// point at this prefix (resolves relative `vcc://name/...` references).
    name: Option<String>,
}

/// Where the repository lives, parsed from its URL.
enum Location {
    /// A local directory (bare path or `file://`).
    Local(PathBuf),
    /// `s3://bucket/prefix`.
    S3(String, Option<String>),
    /// `gs://bucket/prefix`.
    Gcs(String, Option<String>),
    /// `http(s)://...`.
    Http(String),
}

/// Split `bucket/prefix/...` into the bucket and an optional prefix.
fn bucket_prefix(rest: &str) -> (String, Option<String>) {
    let (bucket, prefix) = rest.split_once('/').unwrap_or((rest, ""));
    (
        bucket.to_string(),
        (!prefix.is_empty()).then(|| prefix.to_string()),
    )
}

/// The URL without its query string, for identifiers and messages (a
/// query can hold credentials, e.g. a signed URL).
fn redact(url: &str) -> &str {
    url.split_once('?').map_or(url, |(base, _)| base)
}

/// The scheme of a URL, or `"file"` for a bare path.
fn scheme(url: &str) -> &str {
    url.split_once("://").map_or("file", |(s, _)| s)
}

/// Convert a `file://` URL to a local path, including Windows drive
/// letters (`file:///C:/data/` is `C:\data\`).
fn file_url_to_path(url: &str) -> Result<PathBuf, String> {
    url::Url::parse(url)
        .ok()
        .and_then(|u| u.to_file_path().ok())
        .ok_or_else(|| format!("{:?} is not a valid file:// URL", redact(url)))
}

impl Location {
    /// Parse a repository URL or local path.
    fn parse(url: &str) -> Result<Self, String> {
        let trimmed = url.trim_end_matches('/');
        let Some((scheme, rest)) = trimmed.split_once("://") else {
            return Ok(Self::Local(PathBuf::from(trimmed)));
        };
        match scheme {
            "file" => Ok(Self::Local(file_url_to_path(url)?)),
            "s3" => {
                let (bucket, prefix) = bucket_prefix(rest);
                Ok(Self::S3(bucket, prefix))
            }
            "gs" => {
                let (bucket, prefix) = bucket_prefix(rest);
                Ok(Self::Gcs(bucket, prefix))
            }
            "http" | "https" => Ok(Self::Http(trimmed.to_string())),
            other => Err(format!(
                "unsupported URL scheme {other:?}; use a local path, s3://, gs:// or https://"
            )),
        }
    }
}

/// Parse the `kind` / `value` pair passed from R.
fn version_info(kind: &str, value: &str) -> Result<VersionInfo, String> {
    match kind {
        "branch" => Ok(VersionInfo::BranchTipRef(value.to_string())),
        "tag" => Ok(VersionInfo::TagRef(value.to_string())),
        "snapshot" => SnapshotId::try_from(value)
            .map(VersionInfo::SnapshotId)
            .map_err(|_| format!("{value:?} is not a valid snapshot id")),
        other => Err(format!("unknown ref kind {other:?}")),
    }
}

/// S3 client options. `S3Options` is non-exhaustive: start from its defaults.
fn s3_options(o: &StoreOptions) -> S3Options {
    let mut opts = S3Options::default();
    opts.region.clone_from(&o.region);
    opts.endpoint_url.clone_from(&o.endpoint_url);
    opts.anonymous = o.anonymous.unwrap_or(false);
    opts.allow_http = o.allow_http.unwrap_or(false);
    opts
}

/// Reject options that do not apply to a URL scheme, so they are not
/// silently ignored. `container` allows `name`.
fn check_options(scheme: &str, o: &StoreOptions, container: bool) -> Result<(), String> {
    let s3 = scheme == "s3";
    let cloud = s3 || scheme == "gs";
    let unused: Vec<&str> = [
        ("anonymous", o.anonymous.is_some() && !cloud),
        ("region", o.region.is_some() && !s3),
        ("endpoint_url", o.endpoint_url.is_some() && !s3),
        ("allow_http", o.allow_http.is_some() && !s3),
        ("name", o.name.is_some() && !container),
    ]
    .iter()
    .filter_map(|&(name, bad)| bad.then_some(name))
    .collect();
    if unused.is_empty() {
        Ok(())
    } else {
        Err(format!(
            "option(s) {} do not apply to {scheme}:// locations",
            unused.join(", ")
        ))
    }
}

/// Whether `o` asks for unsigned requests.
fn anonymous(o: &StoreOptions) -> bool {
    o.anonymous == Some(true)
}

fn s3_credentials(o: &StoreOptions) -> S3Credentials {
    if anonymous(o) {
        S3Credentials::Anonymous
    } else {
        S3Credentials::FromEnv
    }
}

fn gcs_credentials(o: &StoreOptions) -> GcsCredentials {
    if anonymous(o) {
        GcsCredentials::Anonymous
    } else {
        GcsCredentials::FromEnv
    }
}

/// Build the repository storage.
async fn build_storage(
    location: &Location,
    o: &StoreOptions,
) -> Result<Arc<dyn Storage + Send + Sync>, icechunk::StorageError> {
    match location {
        Location::Local(path) => new_local_filesystem_storage(path).await,
        Location::S3(bucket, prefix) => {
            new_s3_object_store_storage(
                s3_options(o),
                bucket.clone(),
                prefix.clone(),
                Some(s3_credentials(o)),
                vec![],
                vec![],
            )
            .await
        }
        Location::Gcs(bucket, prefix) => new_gcs_storage(
            bucket.clone(),
            prefix.clone(),
            Some(gcs_credentials(o)),
            None,
            vec![],
            vec![],
        ),
        Location::Http(url) => new_http_storage(url, None, None),
    }
}

/// The credential that authorizes a virtual chunk container prefix.
fn container_credentials(prefix: &str, o: &StoreOptions) -> Result<Credentials, String> {
    match scheme(prefix) {
        "s3" => Ok(Credentials::S3(s3_credentials(o))),
        "gs" => Ok(Credentials::Gcs(gcs_credentials(o))),
        "file" if prefix.contains("://") => Ok(Credentials::LocalFileSystemAccess),
        "http" | "https" => Ok(Credentials::HttpAccess),
        _ => Err(format!(
            "unsupported virtual chunk container prefix {:?}; \
             use s3://, gs://, file:// or http(s)://",
            redact(prefix)
        )),
    }
}

/// The object store a named container is redefined with. Only called for
/// prefixes that passed [`container_credentials`].
fn container_store(prefix: &str, o: &StoreOptions) -> Result<ObjectStoreConfig, String> {
    Ok(match scheme(prefix) {
        "s3" => ObjectStoreConfig::S3Compatible(s3_options(o)),
        "gs" => ObjectStoreConfig::Gcs(HashMap::new()),
        "file" => ObjectStoreConfig::LocalFileSystem(file_url_to_path(prefix)?),
        _ => ObjectStoreConfig::Http(icechunk::config::HttpConfig::default()),
    })
}

/// Reopen `repo`, authorizing exactly the given virtual chunk containers.
///
/// A container with a `name` points the repository's container of that
/// name at the given prefix. Any other prefix must be one the repository
/// declares.
async fn authorize_containers(
    repo: Repository,
    containers: &BTreeMap<String, StoreOptions>,
) -> Result<Repository, String> {
    let mut config = repo.config().clone();
    let mut authorize = HashMap::new();
    for (prefix, o) in containers {
        let credentials = container_credentials(prefix, o)?;
        check_options(scheme(prefix), o, true)?;
        if let Some(name) = &o.name {
            if !config
                .virtual_chunk_containers()
                .any(|c| c.name() == Some(name.as_str()))
            {
                return Err(format!(
                    "the repository has no virtual chunk container named {name:?}"
                ));
            }
            let store = container_store(prefix, o)?;
            let container = VirtualChunkContainer::new_named(name.clone(), prefix.clone(), store)?;
            config.set_virtual_chunk_container(container)?;
        } else if config.get_virtual_chunk_container(prefix).is_none() {
            return Err(format!(
                "the repository declares no virtual chunk container {:?}; \
                 give the `name` of one of its named containers to point it there",
                redact(prefix)
            ));
        } else if o.region.is_some() || o.endpoint_url.is_some() || o.allow_http.is_some() {
            // A declared container keeps the store settings saved in the
            // repository; only the credential comes from here.
            return Err(format!(
                "only `anonymous` applies to the declared virtual chunk container {:?}; \
                 its store settings come from the repository",
                redact(prefix)
            ));
        }
        authorize.insert(prefix.clone(), Some(credentials));
    }
    // Not reachable with configurations icechunk accepts: reopen fails only
    // when a credential's type does not match its container's store, icechunk
    // rejects containers whose prefix scheme does not match their store, and
    // `container_credentials` picks the credential type from that scheme.
    repo.reopen(Some(config), Some(authorize))
        .await
        .map_err(|e| e.kind().to_string())
}

/// Whether a session error means the requested version does not exist.
fn is_ref_not_found(kind: &RepositoryErrorKind) -> bool {
    use icechunk::format::IcechunkFormatErrorKind as F;
    use icechunk::refs::RefErrorKind;
    matches!(
        kind,
        RepositoryErrorKind::Ref(RefErrorKind::RefNotFound(_))
            | RepositoryErrorKind::FormatError(F::SnapshotIdNotFound { .. })
    )
}

/// Parse a JSON object of options; `"{}"` means none.
fn parse_json<T: for<'de> Deserialize<'de>>(what: &str, json: &str) -> Result<T, String> {
    serde_json::from_str(json).map_err(|e| format!("invalid {what}: {e}"))
}

/// Open a read-only Icechunk session and cache it.
///
/// Every call opens a new session (a branch resolves to its current tip)
/// under a new identifier, which it returns.
///
/// # Errors
///
/// [`PizzarrError::IcechunkOpen`] for a bad URL, ref or options, or a
/// repository that cannot be opened; [`PizzarrError::IcechunkRefNotFound`]
/// for an unknown branch, tag or snapshot.
pub(crate) fn open_icechunk(
    url: &str,
    ref_kind: &str,
    ref_value: &str,
    options_json: &str,
    containers_json: &str,
) -> Result<String, PizzarrError> {
    let shown = redact(url);
    let fail = |reason: String| PizzarrError::IcechunkOpen {
        url: shown.to_string(),
        reason,
    };
    let location = Location::parse(url).map_err(fail)?;
    let version = version_info(ref_kind, ref_value).map_err(fail)?;
    let options: StoreOptions = parse_json("storage_options", options_json).map_err(fail)?;
    check_options(scheme(url), &options, false).map_err(fail)?;
    let containers: BTreeMap<String, StoreOptions> =
        parse_json("virtual_chunk_containers", containers_json).map_err(fail)?;

    let session = TokioBlockOn.block_on(async {
        let storage = build_storage(&location, &options)
            .await
            .map_err(|e| fail(e.kind().to_string()))?;
        let repo = Repository::open(storage)
            .execute()
            .await
            .map_err(|e| fail(e.kind().to_string()))?;
        let repo = authorize_containers(repo, &containers)
            .await
            .map_err(fail)?;
        repo.readonly_session(&version).await.map_err(|e| {
            if is_ref_not_found(e.kind()) {
                PizzarrError::IcechunkRefNotFound {
                    url: shown.to_string(),
                    reference: format!("{ref_kind} {ref_value:?}"),
                }
            } else {
                fail(e.kind().to_string())
            }
        })
    })?;

    let n = SESSION_COUNTER.fetch_add(1, Ordering::Relaxed);
    let id = format!(
        "{}{}@{ref_kind}:{ref_value}#{n}",
        crate::store_open::ICECHUNK_PREFIX,
        shown.trim_end_matches('/')
    );
    let store = Arc::new(AsyncIcechunkStore::new(session));
    let sync = Arc::new(AsyncToSyncStorageAdapter::new(store, TokioBlockOn));
    store_cache::get_or_insert(&id, |_| Ok(StorageEntry::ReadList(sync)))?;
    Ok(id)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_locations() {
        assert!(matches!(
            Location::parse("s3://bucket/a/b/").unwrap(),
            Location::S3(b, Some(p)) if b == "bucket" && p == "a/b"
        ));
        assert!(matches!(
            Location::parse("gs://bucket").unwrap(),
            Location::Gcs(b, None) if b == "bucket"
        ));
        assert!(matches!(
            Location::parse("/some/repo/").unwrap(),
            Location::Local(p) if p == std::path::Path::new("/some/repo")
        ));
        assert!(matches!(
            Location::parse("https://example.com/repo").unwrap(),
            Location::Http(_)
        ));
        assert!(Location::parse("ftp://x/y").is_err());
    }

    #[test]
    fn converts_file_urls_on_any_os() {
        // Round trip through the platform's own path form: on Windows this
        // exercises drive letters (file:///C:/...), elsewhere plain paths.
        let dir = std::env::temp_dir().join("pizzarr icechunk");
        let url = url::Url::from_directory_path(&dir).unwrap().to_string();
        assert!(url.starts_with("file:///") && url.ends_with('/'));
        assert_eq!(file_url_to_path(&url).unwrap(), dir);
        assert!(matches!(Location::parse(&url).unwrap(), Location::Local(p) if p == dir));
        assert!(matches!(
            container_store(&url, &StoreOptions::default()).unwrap(),
            ObjectStoreConfig::LocalFileSystem(p) if p == dir
        ));
        assert!(file_url_to_path("file://host/share/x").is_err() || cfg!(windows));
        assert!(file_url_to_path("file://[bad/x").is_err());
    }

    #[test]
    fn redacts_queries_and_checks_options() {
        assert_eq!(redact("https://h/repo?sig=secret"), "https://h/repo");
        assert_eq!(redact("s3://b/repo"), "s3://b/repo");
        let region = StoreOptions {
            region: Some("us-east-1".into()),
            ..StoreOptions::default()
        };
        assert!(check_options("s3", &region, false).is_ok());
        assert!(check_options("gs", &region, false).is_err());
        assert!(check_options("file", &region, false).is_err());
    }

    #[test]
    fn parses_refs() {
        assert!(matches!(
            version_info("tag", "v1").unwrap(),
            VersionInfo::TagRef(t) if t == "v1"
        ));
        assert!(version_info("snapshot", "not-an-id").is_err());
        assert!(version_info("commit", "x").is_err());
    }

    #[test]
    fn rejects_unknown_options() {
        assert!(parse_json::<StoreOptions>("o", r#"{"regoin":"x"}"#).is_err());
        assert!(parse_json::<StoreOptions>("o", "{}").is_ok());
    }
}
