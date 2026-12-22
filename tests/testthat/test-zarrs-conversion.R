# Regression tests for the zarrs read conversion (retrieve.rs +
# transpose::c_to_f_into): zarrs reads must match the R-native reader value
# for value, for every dtype the bridge carries and for 1D to 4D shapes,
# length-1 axes and selections that cross chunk boundaries.

# Read `sel` from the array at `d` with the zarrs backend on or off.
read_with <- function(d, sel, zarrs) {
  old <- .pizzarr_env$zarrs_available
  .pizzarr_env$zarrs_available <- zarrs
  on.exit(.pizzarr_env$zarrs_available <- old)
  z <- zarr_open_array(store = d, mode = "r")
  out <- z$get_item(sel)
  if (inherits(out, "NestedArray")) out$data else out
}

# Write `data` with the R-native writer, so the expected values do not depend
# on the zarrs code being tested.
write_r_native <- function(data, dtype, chunks) {
  d <- tempfile("zarrs_conv_")
  old <- .pizzarr_env$zarrs_available
  .pizzarr_env$zarrs_available <- FALSE
  on.exit(.pizzarr_env$zarrs_available <- old)
  z <- zarr_create(store = d, shape = dim(data), chunks = chunks,
                   dtype = dtype, compressor = NA)
  z$set_item("...", data)
  d
}

# Values and dims must match. The R type is checked separately: for uint32
# the bridge returns double where the R-native reader returns integer.
expect_same_read <- function(d, sel, info) {
  via_zarrs <- read_with(d, sel, TRUE)
  via_r <- read_with(d, sel, FALSE)
  expect_identical(dim(via_zarrs), dim(via_r), info = info)
  if (is.logical(via_r)) {
    expect_identical(as.vector(via_zarrs), as.vector(via_r), info = info)
  } else {
    expect_identical(as.double(via_zarrs), as.double(via_r), info = info)
  }
  invisible(via_zarrs)
}

test_that("zarrs reads match the R-native reader for every bridged dtype", {
  skip_if(!.pizzarr_env$zarrs_available, "zarrs backend not available")
  shape <- c(7L, 6L, 5L)
  n <- prod(shape)
  # Values chosen to be exact in every dtype, with negatives where signed.
  # Each entry also gives the R type the zarrs bridge returns.
  dtypes <- list(
    "<f8" = list((seq_len(n) - 60) / 4, "double"),
    "<f4" = list((seq_len(n) - 60) / 4, "double"),
    "<i4" = list(seq_len(n) - 100L, "integer"),
    "<i2" = list(seq_len(n) - 100L, "integer"),
    "|i1" = list((seq_len(n) %% 200L) - 100L, "integer"),
    "|u1" = list(seq_len(n) %% 250L, "integer"),
    "<u2" = list(seq_len(n) * 3L, "integer"),
    "<u4" = list(seq_len(n) * 1000L, "double"),
    "|b1" = list(seq_len(n) %% 3L == 0L, "logical")
  )
  for (dt in names(dtypes)) {
    data <- array(dtypes[[dt]][[1]], dim = shape)
    d <- write_r_native(data, dt, chunks = c(3L, 4L, 2L))
    info <- paste("dtype", dt)
    expect_same_read(d, list(slice(1, 7), slice(1, 6), slice(1, 5)), info)
    expect_same_read(d, list(slice(2, 6), slice(3, 6), slice(2, 4)), info)
    # Exact values against the source array, not only against the R reader.
    via_zarrs <- read_with(d, list(slice(1, 7), slice(1, 6), slice(1, 5)), TRUE)
    expect_type(via_zarrs, dtypes[[dt]][[2]])
    expect_identical(dim(via_zarrs), shape, info = info)
    if (is.logical(data)) {
      expect_identical(as.vector(via_zarrs), as.vector(data), info = info)
    } else {
      expect_identical(as.double(via_zarrs), as.double(data), info = info)
    }
    unlink(d, recursive = TRUE)
  }
})

test_that("zarrs reads match the R-native reader for 1D to 4D shapes", {
  skip_if(!.pizzarr_env$zarrs_available, "zarrs backend not available")
  cases <- list(
    list(shape = 23L, chunks = 5L),
    list(shape = c(9L, 13L), chunks = c(4L, 5L)),
    list(shape = c(5L, 7L, 11L), chunks = c(2L, 3L, 4L)),
    list(shape = c(4L, 3L, 5L, 6L), chunks = c(3L, 2L, 2L, 4L)),
    # Length-1 axes, which c_to_f_into drops before transposing.
    list(shape = c(1L, 9L, 1L), chunks = c(1L, 4L, 1L)),
    list(shape = c(6L, 1L, 1L), chunks = c(4L, 1L, 1L)),
    list(shape = c(1L, 1L, 8L), chunks = c(1L, 1L, 3L))
  )
  for (cs in cases) {
    data <- array(as.double(seq_len(prod(cs$shape))), dim = cs$shape)
    d <- write_r_native(data, "<f8", chunks = cs$chunks)
    info <- paste("shape", paste(cs$shape, collapse = "x"))
    full <- lapply(cs$shape, function(s) slice(1, s))
    expect_same_read(d, full, info)
    expect_equal(as.vector(read_with(d, full, TRUE)), as.vector(data),
                 info = info)
    # A sub-box that starts and ends inside chunks.
    inner <- lapply(cs$shape, function(s) slice(min(2L, s), max(1L, s - 1L)))
    expect_same_read(d, inner, info)
    unlink(d, recursive = TRUE)
  }
})

test_that("zarrs reads match the R-native reader with dropped dims", {
  skip_if(!.pizzarr_env$zarrs_available, "zarrs backend not available")
  data <- array(as.double(seq_len(5 * 7 * 11)), dim = c(5L, 7L, 11L))
  d <- write_r_native(data, "<f8", chunks = c(2L, 3L, 4L))
  # Integer indices drop dims (IntDimIndexer); zarrs reads them as
  # length-1 ranges and get_selection() reshapes.
  expect_same_read(d, list(3L, slice(1, 7), slice(1, 11)), "int first")
  expect_same_read(d, list(slice(1, 5), 4L, slice(2, 10)), "int middle")
  expect_same_read(d, list(slice(1, 5), slice(1, 7), 6L), "int last")
  expect_same_read(d, list(2L, 3L, slice(1, 11)), "two ints")
  unlink(d, recursive = TRUE)
})
