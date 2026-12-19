//! pizzarr: extendr bridge to the zarrs Rust crate.
//!
//! Exposes zarrs chunk I/O, codec pipeline, and store abstraction
//! to R via a small set of `#[extendr]`-annotated functions.

// The extendr proc macros generate internal functions that trigger
// missing_docs warnings. Allow at module level since we cannot
// annotate generated code.
#![allow(missing_docs)]

use extendr_api::prelude::*;

use std::sync::Once;

static PANIC_HOOK_INIT: Once = Once::new();

/// Install a no-op panic hook to suppress stderr output from panics.
///
/// extendr wraps `#[extendr]` functions in `catch_unwind`, so panics
/// are caught and converted to R errors. But the default panic hook
/// writes the panic message to stderr before `catch_unwind` runs.
/// `R CMD check --as-cran` treats stderr output from tests as errors,
/// causing spurious failures on Windows. This suppresses that output
/// while preserving the panic → R-error conversion.
fn init_panic_hook() {
    PANIC_HOOK_INIT.call_once(|| {
        std::panic::set_hook(Box::new(|_| {}));
    });
}

mod array_open;
mod create;
mod dtype_dispatch;
mod error;
mod http_config;
// Gated as a whole module, like `runtime`: every item in it uses the optional
// icechunk crates, so per-item gates would only repeat the same `cfg`.
#[cfg(feature = "icechunk")]
mod icechunk_store;
mod info;
mod metadata;
mod retrieve;
#[cfg(feature = "full")]
mod runtime;
mod store;
mod store_cache;
mod store_open;
mod transpose;

/// Return compiled zarrs feature flags as a character vector.
///
/// Called once at `.onLoad` to populate `.pizzarr_env$zarrs_available`.
/// The feature list is determined at compile time via `cfg!` checks.
/// Also installs a no-op panic hook on first call.
/// @export
#[extendr]
fn zarrs_compiled_features() -> Vec<String> {
    init_panic_hook();
    compiled_features()
}

/// Shared implementation for [`zarrs_compiled_features`].
///
/// Also called by [`info::runtime_info`].
pub(crate) fn compiled_features() -> Vec<String> {
    let mut features = Vec::new();

    // The zarrs crate is always present when this code compiles.
    features.push("zarrs".into());

    // Store backends
    #[cfg(feature = "filesystem")]
    features.push("filesystem".into());

    #[cfg(feature = "http_sync")]
    features.push("http_sync".into());

    // Codec features are set via zarrs Cargo features.
    #[cfg(feature = "gzip")]
    features.push("gzip".into());

    #[cfg(feature = "blosc")]
    features.push("blosc".into());

    #[cfg(feature = "zstd")]
    features.push("zstd".into());

    #[cfg(feature = "sharding")]
    features.push("sharding".into());

    #[cfg(feature = "full")]
    features.push("object_store".into());

    #[cfg(feature = "s3")]
    features.push("s3".into());

    #[cfg(feature = "gcs")]
    features.push("gcs".into());

    #[cfg(feature = "icechunk")]
    features.push("icechunk".into());

    features
}

/// Check whether a node exists at the given path in a zarrs store.
///
/// Open (or reuse) the store at `store_url`, then probe for V3 and V2
/// metadata keys at `path`.
///
/// # Arguments
///
/// * `store_url` - Filesystem path or URL to the store root.
/// * `path` - Path within the store (e.g. `"group1/array1"` or `""` for root).
///
/// # Errors
///
/// Returns an R error if the store cannot be opened or a storage I/O
/// error occurs while probing keys.
/// @param store_url Filesystem path or URL to the store root.
/// @param path Path within the store (e.g. `"group1/array1"` or `""` for root).
/// @export
#[extendr]
fn zarrs_node_exists(store_url: &str, path: &str) -> extendr_api::Result<List> {
    let store = store_open::open_store(store_url)?;

    // Build NodePath. zarrs requires paths to start with "/".
    let node_path = if path.is_empty() || path == "/" {
        zarrs::node::NodePath::root()
    } else {
        let prefixed = if path.starts_with('/') {
            path.to_string()
        } else {
            format!("/{path}")
        };
        zarrs::node::NodePath::new(&prefixed).map_err(|e| error::PizzarrError::ArrayOpen {
            url: store_url.to_string(),
            path: path.to_string(),
            reason: e.to_string(),
        })?
    };

    // Probe V3 metadata (zarr.json).
    let key_v3 = zarrs::node::meta_key_v3(&node_path);
    if let Some(bytes) = store_get(&store, &key_v3, store_url, path)? {
        if let Ok(meta) = serde_json::from_slice::<serde_json::Value>(&bytes) {
            let node_type = meta
                .get("node_type")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("unknown");
            return Ok(list!(
                exists = true,
                node_type = node_type,
                zarr_format = 3_i32
            ));
        }
    }

    // Probe V2 array (.zarray).
    let key_v2_arr = zarrs::node::meta_key_v2_array(&node_path);
    if store_get(&store, &key_v2_arr, store_url, path)?.is_some() {
        return Ok(list!(
            exists = true,
            node_type = "array",
            zarr_format = 2_i32
        ));
    }

    // Probe V2 group (.zgroup).
    let key_v2_grp = zarrs::node::meta_key_v2_group(&node_path);
    if store_get(&store, &key_v2_grp, store_url, path)?.is_some() {
        return Ok(list!(
            exists = true,
            node_type = "group",
            zarr_format = 2_i32
        ));
    }

    // Nothing found.
    Ok(list!(exists = false, node_type = "none", zarr_format = ()))
}

/// Read a single key from a store as raw bytes.
///
/// Open (or reuse) the store at `store_url` and fetch `key` verbatim.
/// Returns a raw vector, or `NULL` when the key is absent. This is the
/// key-level read that cloud stores otherwise lack: `S3Store` and
/// `GcsStore` delegate all I/O to `object_store`, so consolidated
/// metadata (`.zmetadata`) is unreachable from R without it.
///
/// Bytes are returned unparsed. Callers decode as needed --- metadata
/// keys are UTF-8 JSON, chunk keys are compressed binary.
///
/// # Arguments
///
/// * `store_url` - Filesystem path or URL to the store root.
/// * `key` - Key within the store (e.g. `".zmetadata"` or `"lat/.zattrs"`).
///
/// # Errors
///
/// Returns an R error if `key` is not a valid store key, if the store
/// cannot be opened, or if a storage I/O error occurs.
/// @param store_url Filesystem path or URL to the store root.
/// @param key Key within the store (e.g. `".zmetadata"` or `"lat/.zattrs"`).
/// @export
#[extendr]
fn zarrs_get_key(store_url: &str, key: &str) -> extendr_api::Result<Robj> {
    let store = store_open::open_store(store_url)?;

    let store_key =
        zarrs_storage::StoreKey::new(key).map_err(|e| error::PizzarrError::ArrayOpen {
            url: store_url.to_string(),
            path: key.to_string(),
            reason: e.to_string(),
        })?;

    match store_get(&store, &store_key, store_url, key)? {
        Some(bytes) => Ok(Raw::from_bytes(&bytes).into()),
        None => Ok(().into()),
    }
}

/// Close (remove) a cached store handle.
///
/// Returns `TRUE` if the store was in the cache and was removed,
/// `FALSE` if it was not cached.
/// @param store_url Filesystem path or URL of the store to close.
/// @export
#[extendr]
fn zarrs_close_store(store_url: &str) -> bool {
    store_cache::remove(store_url)
}

/// List the direct children of a prefix in a store.
///
/// Returns a named list with `keys` and `prefixes`, both relative to
/// `prefix` and without a trailing `/`. Used by `IcechunkStore$listdir()`,
/// so it is compiled only with the `icechunk` feature, but it lists any
/// listable store.
///
/// # Errors
///
/// Returns an R error if the store cannot be opened or listed, or in a
/// build without the `icechunk` feature.
/// @param store_url Filesystem path, URL or store identifier.
/// @param prefix Prefix within the store, `""` for the root.
/// @noRd
#[extendr]
fn zarrs_list_dir(store_url: &str, prefix: &str) -> extendr_api::Result<List> {
    #[cfg(feature = "icechunk")]
    {
        let fail = |reason: String| error::PizzarrError::StoreOpen {
            url: store_url.to_string(),
            reason,
        };
        let listable = store_open::open_store(store_url)?
            .as_listable()
            .ok_or_else(|| fail("store does not support listing".to_string()))?;
        let prefix = match prefix.trim_matches('/') {
            "" => String::new(),
            p => format!("{p}/"),
        };
        let store_prefix =
            zarrs_storage::StorePrefix::new(prefix.as_str()).map_err(|e| fail(e.to_string()))?;
        // Errors only on storage failures: the filesystem and Icechunk stores
        // list missing or unreadable prefixes as empty, so tests cannot reach it.
        let listing = listable
            .list_dir(&store_prefix)
            .map_err(|e| fail(e.to_string()))?;
        let relative = |s: &str| s[prefix.len()..].trim_end_matches('/').to_string();
        let keys: Vec<String> = listing
            .keys()
            .iter()
            .map(|k| relative(k.as_str()))
            .collect();
        let prefixes: Vec<String> = listing
            .prefixes()
            .iter()
            .map(|p| relative(p.as_str()))
            .collect();
        Ok(list!(keys = keys, prefixes = prefixes))
    }

    #[cfg(not(feature = "icechunk"))]
    {
        let _ = (store_url, prefix);
        Err(error::PizzarrError::FeatureNotCompiled {
            feature: "icechunk".to_string(),
        }
        .into())
    }
}

/// Open a read-only Icechunk session and cache it.
///
/// Opens the repository at `url`, starts a read-only session at the given
/// branch, tag or snapshot, and caches it under the returned store
/// identifier. Called by `IcechunkStore$new()`.
///
/// # Errors
///
/// Returns an R error for a bad URL, ref or options, an unknown ref, a
/// repository that cannot be opened, or a build without the `icechunk`
/// feature.
/// @param url Repository URL or local path.
/// @param ref_kind One of `"branch"`, `"tag"`, `"snapshot"`.
/// @param ref_value Branch or tag name, or snapshot id.
/// @param storage_options_json JSON object of storage options.
/// @param virtual_chunk_containers_json JSON object mapping container
///   prefixes to their options.
/// @noRd
#[extendr]
fn zarrs_icechunk_open(
    url: &str,
    ref_kind: &str,
    ref_value: &str,
    storage_options_json: &str,
    virtual_chunk_containers_json: &str,
) -> extendr_api::Result<String> {
    #[cfg(feature = "icechunk")]
    {
        Ok(icechunk_store::open_icechunk(
            url,
            ref_kind,
            ref_value,
            storage_options_json,
            virtual_chunk_containers_json,
        )?)
    }

    #[cfg(not(feature = "icechunk"))]
    {
        let _ = (
            url,
            ref_kind,
            ref_value,
            storage_options_json,
            virtual_chunk_containers_json,
        );
        Err(error::PizzarrError::FeatureNotCompiled {
            feature: "icechunk".to_string(),
        }
        .into())
    }
}

/// Open a zarrs array and return its metadata as an R list.
///
/// Returns a named list with `shape`, `chunks`, `dtype`, `r_type`,
/// `fill_value_json`, `zarr_format`, and `order`.
///
/// @param store_url Filesystem path or URL to the store root.
/// @param array_path Path to the array within the store.
/// @export
#[extendr]
fn zarrs_open_array_metadata(store_url: &str, array_path: &str) -> extendr_api::Result<List> {
    metadata::open_array_metadata(store_url, array_path)
}

/// Return runtime information about the zarrs backend.
///
/// Returns a named list with `codec_concurrent_target`,
/// `store_cache_entries`, and `compiled_features`.
/// @export
#[extendr]
fn zarrs_runtime_info() -> List {
    info::runtime_info()
}

/// Set the zarrs codec concurrent target.
///
/// Controls the number of concurrent codec operations zarrs uses
/// within a single array operation.
///
/// @param n Positive integer.
/// @export
#[extendr]
fn zarrs_set_codec_concurrent_target(n: i32) -> extendr_api::Result<()> {
    info::set_codec_concurrent_target(n)
}

/// Set the rayon thread pool size.
///
/// Initialises the rayon global thread pool with `n` threads. The pool
/// can only be initialised once per process; returns TRUE on success,
/// FALSE if the pool was already initialised.
///
/// @param n Positive integer.
/// @export
#[extendr]
fn zarrs_set_nthreads(n: i32) -> extendr_api::Result<bool> {
    info::set_nthreads(n)
}

/// Set whether new HTTP stores use batched range requests.
///
/// Controls multipart range request behaviour for HTTP stores created
/// after this call. Existing cached stores are not affected.
///
/// @param enable Logical scalar.
/// @export
#[extendr]
fn zarrs_set_http_batch_range_requests(enable: bool) {
    http_config::set_http_batch_range_requests(enable);
}

/// Get a contiguous subset of an array.
///
/// Returns a named list with `data` (numeric, integer, or logical vector)
/// and `shape` (integer vector). Ranges are 0-based, exclusive stop.
///
/// @param store_url Filesystem path or URL to the store root.
/// @param array_path Path to the array within the store.
/// @param ranges R list of length-2 integer vectors `c(start, stop)`.
/// @param concurrent_target Optional codec concurrency override.
/// @export
#[extendr]
fn zarrs_get_subset(
    store_url: &str,
    array_path: &str,
    ranges: List,
    concurrent_target: Nullable<i32>,
) -> extendr_api::Result<List> {
    retrieve::retrieve_subset(store_url, array_path, ranges, concurrent_target)
}

/// Set a contiguous subset of an array from R data.
///
/// Returns `true` on success. Ranges are 0-based, exclusive stop.
/// Data must be a flat vector in C-order (row-major).
///
/// @param store_url Filesystem path or URL to the store root.
/// @param array_path Path to the array within the store.
/// @param ranges R list of length-2 integer vectors `c(start, stop)`.
/// @param data R vector (numeric, integer, or logical).
/// @param concurrent_target Optional codec concurrency override.
/// @export
#[extendr]
fn zarrs_set_subset(
    store_url: &str,
    array_path: &str,
    ranges: List,
    data: Robj,
    concurrent_target: Nullable<i32>,
) -> extendr_api::Result<bool> {
    store::store_subset(store_url, array_path, ranges, data, concurrent_target)
}

/// Create a new zarr array and write its metadata to the store.
///
/// Returns the same metadata list as `zarrs_open_array_metadata`.
///
/// @param store_url Filesystem path to the store root.
/// @param array_path Path to the array within the store.
/// @param shape Integer vector of array dimensions.
/// @param chunks Integer vector of chunk dimensions.
/// @param dtype V3-style data type name (e.g., "float64", "int32").
/// @param codec_preset Compression preset: "none", "gzip", "blosc", or "zstd".
/// @param fill_value Scalar fill value (numeric, integer, logical, or NA).
/// @param attributes_json JSON string of array attributes.
/// @param zarr_format Integer: 2 for V2, 3 for V3.
/// @export
#[extendr]
fn zarrs_create_array(
    store_url: &str,
    array_path: &str,
    shape: &[i32],
    chunks: &[i32],
    dtype: &str,
    codec_preset: &str,
    fill_value: Robj,
    attributes_json: &str,
    zarr_format: i32,
) -> extendr_api::Result<List> {
    create::create_array(
        store_url,
        array_path,
        shape,
        chunks,
        dtype,
        codec_preset,
        &fill_value,
        attributes_json,
        zarr_format,
    )
    .map_err(extendr_api::Error::from)
}

/// Convenience wrapper around `ReadableStorageTraits::get`.
///
/// Extracts the readable storage from the cache entry and reads the key.
/// Maps the zarrs `StorageError` into a [`error::PizzarrError::ArrayOpen`]
/// with the given URL and path context.
fn store_get(
    store: &store_cache::StorageEntry,
    key: &zarrs_storage::StoreKey,
    store_url: &str,
    path: &str,
) -> std::result::Result<zarrs_storage::MaybeBytes, error::PizzarrError> {
    use zarrs_storage::ReadableStorageTraits;
    let readable = store.as_readable();
    readable.get(key).map_err(|e| error::PizzarrError::ArrayOpen {
        url: store_url.to_string(),
        path: path.to_string(),
        reason: e.to_string(),
    })
}

// Macro to generate exports.
// This ensures exported functions are registered with R.
// See corresponding C code in `entrypoint.c`.
extendr_module! {
    mod pizzarr;
    fn zarrs_compiled_features;
    fn zarrs_node_exists;
    fn zarrs_get_key;
    fn zarrs_close_store;
    fn zarrs_list_dir;
    fn zarrs_icechunk_open;
    fn zarrs_open_array_metadata;
    fn zarrs_runtime_info;
    fn zarrs_set_codec_concurrent_target;
    fn zarrs_set_nthreads;
    fn zarrs_set_http_batch_range_requests;
    fn zarrs_get_subset;
    fn zarrs_set_subset;
    fn zarrs_create_array;
}
