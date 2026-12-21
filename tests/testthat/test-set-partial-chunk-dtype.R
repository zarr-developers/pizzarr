# Writing double values into an integer dtype through a partial (edge) chunk
# must store the integers, not float32 bit patterns (R-native writer).

roundtrip_partial_chunk <- function(dt, zarrs) {
  old <- .pizzarr_env$zarrs_available
  .pizzarr_env$zarrs_available <- zarrs
  on.exit(.pizzarr_env$zarrs_available <- old)
  d <- tempfile("partial_chunk_")
  on.exit(unlink(d, recursive = TRUE), add = TRUE)
  z <- zarr_create(store = d, shape = c(4L, 4L), chunks = c(3L, 3L),
                   dtype = dt, compressor = NA)
  data <- array(as.double(1:16) * 7, dim = c(4L, 4L))
  z$set_item("...", data)
  got <- zarr_open_array(d, mode = "r")$get_item("...")$data
  list(got = as.double(got), want = as.double(data))
}

test_that("partial-chunk writes keep integer dtypes when given doubles", {
  modes <- if (.pizzarr_env$zarrs_available) c(FALSE, TRUE) else FALSE
  for (zarrs in modes) {
    for (dt in c("<i4", "<u4", "<i2", "<u2", "|i1", "|u1")) {
      r <- roundtrip_partial_chunk(dt, zarrs)
      expect_equal(r$got, r$want, info = paste(dt, "zarrs =", zarrs))
    }
  }
})
