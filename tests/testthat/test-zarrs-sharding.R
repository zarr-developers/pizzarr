# --- sharded V3 arrays through the ordinary API (issue #198) ---

# Write zarr.json for a 2D int16 array of shape (8, 6) in shards of (4, 6)
# holding inner chunks of (2, 3).
write_sharded_meta <- function(d) {
  dir.create(d)
  meta <- list(
    zarr_format = 3L,
    node_type = "array",
    shape = c(8L, 6L),
    data_type = "int16",
    chunk_grid = list(name = "regular",
                      configuration = list(chunk_shape = c(4L, 6L))),
    chunk_key_encoding = list(name = "default",
                              configuration = list(separator = "/")),
    fill_value = 0L,
    codecs = list(list(
      name = "sharding_indexed",
      configuration = list(
        chunk_shape = c(2L, 3L),
        codecs = list(
          list(name = "bytes", configuration = list(endian = "little")),
          list(name = "gzip", configuration = list(level = 5L))
        ),
        index_codecs = list(
          list(name = "bytes", configuration = list(endian = "little")),
          list(name = "crc32c")
        ),
        index_location = "end"
      )
    )),
    attributes = setNames(list(), character(0))
  )
  writeLines(jsonlite::toJSON(meta, auto_unbox = TRUE),
             file.path(d, "zarr.json"))
}

test_that("sharded array writes and reads through zarr_open", {
  skip_if(!.pizzarr_env$zarrs_available, "zarrs backend not available")
  skip_if(!("sharding" %in% pizzarr_compiled_features()) &&
            !("s3" %in% pizzarr_compiled_features()),
          "sharding not compiled")
  d <- tempfile("zarrs_shard_")
  write_sharded_meta(d)
  data <- array(1:48, dim = c(8L, 6L))

  z <- zarr_open_array(d, mode = "r+")
  z$set_item("...", data)
  # Two shards along the first dimension, one file each.
  expect_true(file.exists(file.path(d, "c", "0", "0")))
  expect_true(file.exists(file.path(d, "c", "1", "0")))
  expect_false(file.exists(file.path(d, "c", "2", "0")))

  z2 <- zarr_open(d, mode = "r")
  expect_equal(z2$get_item("...")$data, data)
  # slice() is 1-based inclusive; a bare integer index is 0-based.
  sub <- z2$get_item(list(slice(3L, 6L), 2L))$data
  expect_equal(as.vector(sub), data[3:6, 3])

  zarrs_close_store(d)
  unlink(d, recursive = TRUE)
})

test_that("sharded array stops on selections zarrs cannot take", {
  skip_if(!.pizzarr_env$zarrs_available, "zarrs backend not available")
  skip_if(!("sharding" %in% pizzarr_compiled_features()) &&
            !("s3" %in% pizzarr_compiled_features()),
          "sharding not compiled")
  d <- tempfile("zarrs_shard_step_")
  write_sharded_meta(d)
  z <- zarr_open_array(d, mode = "r")
  expect_error(z$get_item(list(slice(1L, 8L, 2L), slice(1L, 6L))),
               "sharded arrays are read and written through zarrs only")
  expect_error(z$resize(10L, 6L), "sharded array")
  zarrs_close_store(d)
  unlink(d, recursive = TRUE)
})

test_that("sharded array without zarrs names the missing backend", {
  d <- tempfile("zarrs_shard_none_")
  write_sharded_meta(d)
  old <- .pizzarr_env$zarrs_available
  .pizzarr_env$zarrs_available <- FALSE
  on.exit(.pizzarr_env$zarrs_available <- old, add = TRUE)
  expect_error(zarr_open_array(d, mode = "r"),
               "sharding_indexed requires the zarrs backend")
  unlink(d, recursive = TRUE)
})
