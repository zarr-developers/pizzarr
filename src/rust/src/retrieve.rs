//! Retrieve array subsets via zarrs.
//!
//! Implements the hot-path read function: open an array, convert R-side
//! ranges to an `ArraySubset`, dispatch on the stored data type, retrieve
//! elements, transpose from C-order to F-order, widen to R-compatible
//! types, and return `list(data, shape)`.

use std::ops::Range;

use extendr_api::prelude::*;
use extendr_api::{rtype_to_sxp, AsTypedSlice};
use zarrs::array::ArraySubset;
use zarrs_codec::CodecOptions;

use crate::array_open;
use crate::dtype_dispatch::{self, RTypeFamily};
use crate::error::PizzarrError;
use crate::transpose;

/// Retrieve a contiguous subset of an array as an R list.
///
/// # Arguments
///
/// * `store_url` - Filesystem path or URL to the store root.
/// * `array_path` - Path to the array within the store.
/// * `ranges` - R list of length-2 integer vectors `c(start, stop)`,
///   0-based, exclusive stop.
/// * `concurrent_target` - Optional codec concurrency override.
///
/// # Returns
///
/// A named list with:
/// - `data`: numeric, integer, or logical vector (F-order)
/// - `shape`: integer vector (one element per dimension)
///
/// # Errors
///
/// Returns an R error if the store/array cannot be opened, the dtype
/// is unsupported, or the retrieve operation fails.
pub(crate) fn retrieve_subset(
    store_url: &str,
    array_path: &str,
    ranges: List,
    concurrent_target: Nullable<i32>,
) -> extendr_api::Result<List> {
    let array = array_open::open_array_at_path(store_url, array_path)?;

    // Convert R list of c(start, stop) to Vec<Range<u64>>.
    let ranges_vec = parse_ranges(&ranges, store_url, array_path)?;

    // Compute output shape from ranges (each dim: stop - start).
    let shape: Vec<u64> = ranges_vec.iter().map(|r| r.end - r.start).collect();

    let subset = ArraySubset::new_with_ranges(&ranges_vec);

    // Build CodecOptions if concurrent_target is provided.
    let opts = match concurrent_target {
        Nullable::NotNull(n) => {
            CodecOptions::default().with_concurrent_target(n as usize)
        }
        Nullable::Null => CodecOptions::default(),
    };

    // Classify dtype and dispatch retrieval.
    let dt = array.data_type();
    let family = dtype_dispatch::dtype_family(dt).ok_or_else(|| PizzarrError::DTypeUnsupported {
        dtype: dt.to_string(),
    })?;

    let data = dispatch_retrieve(&array, &subset, &opts, family, &shape, store_url, array_path)?;

    let shape_i32: Vec<i32> = shape.iter().map(|&s| s as i32).collect();
    Ok(list!(data = data, shape = shape_i32))
}

/// Parse R list of `c(start, stop)` into `Vec<Range<u64>>`.
fn parse_ranges(
    ranges: &List,
    store_url: &str,
    array_path: &str,
) -> std::result::Result<Vec<Range<u64>>, PizzarrError> {
    let mut out = Vec::with_capacity(ranges.len());
    for (_, robj) in ranges.iter() {
        let pair: Vec<i32> = robj
            .as_integer_slice()
            .ok_or_else(|| PizzarrError::Retrieve {
                url: store_url.to_string(),
                path: array_path.to_string(),
                reason: "each range must be an integer vector of length 2".to_string(),
            })?
            .to_vec();
        if pair.len() != 2 {
            return Err(PizzarrError::Retrieve {
                url: store_url.to_string(),
                path: array_path.to_string(),
                reason: format!("range has length {}, expected 2", pair.len()),
            });
        }
        out.push(pair[0] as u64..pair[1] as u64);
    }
    Ok(out)
}

/// Helper: retrieve elements as `Vec<T>` using the current API.
///
/// The generic parameter is the *output container* (`Vec<T>`), not
/// the element type. `Vec<T>: FromArrayBytes` requires `T: ElementOwned`.
fn retrieve_with_opts<T: zarrs::array::ElementOwned>(
    array: &zarrs::array::Array<dyn zarrs_storage::ReadableStorageTraits>,
    subset: &ArraySubset,
    opts: &CodecOptions,
    store_url: &str,
    array_path: &str,
) -> std::result::Result<Vec<T>, PizzarrError> {
    array
        .retrieve_array_subset_opt::<Vec<T>>(subset, opts)
        .map_err(|e| PizzarrError::Retrieve {
            url: store_url.to_string(),
            path: array_path.to_string(),
            reason: e.to_string(),
        })
}

/// Dispatch retrieval based on R type family, widening as needed.
///
/// Each arm retrieves as the stored type, then transposes from C-order
/// to F-order, then converts to the R-compatible type before crossing
/// the FFI boundary.
fn dispatch_retrieve(
    array: &zarrs::array::Array<dyn zarrs_storage::ReadableStorageTraits>,
    subset: &ArraySubset,
    opts: &CodecOptions,
    family: RTypeFamily,
    shape: &[u64],
    store_url: &str,
    array_path: &str,
) -> std::result::Result<Robj, PizzarrError> {
    // Macro: retrieve as the stored type, then write it into a freshly
    // allocated R vector in one fused, parallel pass that does both the
    // C-order to F-order transpose and the widening to the R type. The R
    // vector is allocated on this (the R main) thread; the rayon workers
    // only write into its data slice and never call the R API.
    macro_rules! retrieve_into_r {
        ($t:ty, $rtype:expr, $slice:ident, $conv:expr) => {{
            let raw: Vec<$t> = retrieve_with_opts(array, subset, opts, store_url, array_path)?;
            let mut robj = Robj::alloc_vector(rtype_to_sxp($rtype), raw.len());
            let out = robj.$slice().expect("freshly allocated R vector");
            transpose::c_to_f_into(&raw, shape, out, $conv);
            Ok(robj)
        }};
    }
    macro_rules! retrieve_as_double {
        ($t:ty) => {
            retrieve_into_r!($t, Rtype::Doubles, as_real_slice_mut, |v: $t| v as f64)
        };
    }
    macro_rules! retrieve_as_integer {
        ($t:ty) => {
            retrieve_into_r!($t, Rtype::Integers, as_integer_slice_mut, |v: $t| v as i32)
        };
    }

    match family {
        RTypeFamily::Double => retrieve_as_double!(f64),
        RTypeFamily::Float32AsDouble => retrieve_as_double!(f32),
        RTypeFamily::Integer => retrieve_as_integer!(i32),
        RTypeFamily::Int16AsInteger => retrieve_as_integer!(i16),
        RTypeFamily::Int8AsInteger => retrieve_as_integer!(i8),
        RTypeFamily::Uint8AsInteger => retrieve_as_integer!(u8),
        RTypeFamily::Uint16AsInteger => retrieve_as_integer!(u16),
        RTypeFamily::Uint32AsDouble => retrieve_as_double!(u32),
        RTypeFamily::Int64AsDouble => retrieve_as_double!(i64),
        RTypeFamily::Uint64AsDouble => retrieve_as_double!(u64),
        RTypeFamily::Logical => {
            let raw: Vec<bool> = retrieve_with_opts(array, subset, opts, store_url, array_path)?;
            let mut robj = Robj::alloc_vector(rtype_to_sxp(Rtype::Logicals), raw.len());
            let out: &mut [Rbool] = robj.as_typed_slice_mut().expect("freshly allocated R vector");
            transpose::c_to_f_into(&raw, shape, out, Rbool::from);
            Ok(robj)
        }
    }
}
