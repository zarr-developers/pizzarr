# IcechunkStore: read-only Icechunk repositories through the zarrs backend.
#
# Fixtures: inst/extdata/fixtures/icechunk/icechunk.zip, written by
# generate-icechunk.py in the same directory. The expected values below
# follow the formulas in that script.

has_icechunk <- function() {
  isTRUE(.pizzarr_env$zarrs_available) &&
    "icechunk" %in% zarrs_compiled_features()
}

skip_if_no_icechunk <- function() {
  skip_if(!has_icechunk(), "icechunk feature not compiled")
}

ic_fixtures <- local({
  dir <- NULL
  function() {
    if (is.null(dir)) {
      zip <- system.file("extdata/fixtures/icechunk/icechunk.zip",
                         package = "pizzarr")
      dir <<- tempfile("icechunk_fixtures_")
      dir.create(dir)
      utils::unzip(zip, exdir = dir)
    }
    dir
  }
})

ic_path <- function(name) file.path(ic_fixtures(), name)

ic_basic <- function(...) IcechunkStore$new(ic_path("basic.icechunk"), ...)

ic_virtual <- function(...) IcechunkStore$new(ic_path("virtual.icechunk"), ...)

# Virtual chunk containers: one prefix mapped to its options.
vcc <- function(prefix, ...) stats::setNames(list(list(...)), prefix)

# A file:// URL for a local directory, ending in "/". Works on Windows too
# (file:///C:/...).
file_url <- function(path) {
  path <- normalizePath(path, winslash = "/")
  paste0("file:///", sub("^/", "", path), "/")
}

# The file:// prefix virtual-source/ was unzipped to.
virtual_source <- function() file_url(ic_path("virtual-source"))

# Read a whole array through the zarrs path only (no R-native fallback).
zarrs_read_all <- function(store, path) {
  id <- store$get_store_identifier()
  meta <- zarrs_open_array_metadata(id, path)
  ranges <- lapply(meta$shape, function(n) c(0L, as.integer(n)))
  res <- zarrs_get_subset(id, path, ranges, NULL)
  array(res$data, dim = res$shape)
}

read_all <- function(store, path) {
  zarr_open_array(store, path = path)$get_item("...")$data
}

base_2d <- outer(0:5 * 10, 0:4, "+")

# --- Without the icechunk feature ---------------------------------------

test_that("IcechunkStore errors clearly without the zarrs backend", {
  orig <- .pizzarr_env$zarrs_available
  on.exit(.pizzarr_env$zarrs_available <- orig)
  .pizzarr_env$zarrs_available <- FALSE
  expect_error(
    IcechunkStore$new(tempdir()),
    "FeatureNotCompiled\\(icechunk\\).*r-universe"
  )
})

test_that("zarrs_icechunk_open errors in a zarrs build without icechunk", {
  skip_if(!.pizzarr_env$zarrs_available, "zarrs backend not available")
  skip_if(has_icechunk(), "icechunk feature compiled")
  expect_error(IcechunkStore$new(tempdir()),
               "FeatureNotCompiled\\(icechunk\\)")
  expect_error(zarrs_icechunk_open(tempdir(), "branch", "main", "{}", "{}"),
               "FeatureNotCompiled")
  expect_error(zarrs_list_dir(tempdir(), ""), "FeatureNotCompiled")
})

# --- Opening and reading --------------------------------------------------

test_that("icechunk is listed in compiled features", {
  skip_if_no_icechunk()
  expect_true("icechunk" %in% pizzarr_compiled_features())
})

test_that("IcechunkStore opens a group with zarr_open and zarr_open_group", {
  skip_if_no_icechunk()
  store <- ic_basic()
  expect_s3_class(store, "IcechunkStore")
  expect_match(store$get_store_identifier(),
               "^icechunk\\+.*basic\\.icechunk@branch:main#[0-9]+$")
  expect_false(store$is_writeable())
  expect_false(store$is_erasable())
  expect_output(print(store), "<IcechunkStore> .*basic.icechunk @ branch main")

  g <- zarr_open(store)
  expect_s3_class(g, "ZarrGroup")
  expect_equal(g$get_attrs()$to_list()$title, "pizzarr icechunk fixture")
  expect_output(print(g), "IcechunkStore")

  sub <- zarr_open_group(store, path = "sub")
  expect_equal(sub$get_attrs()$to_list()$level, 1)
  expect_equal(as.vector(read_all(store, "sub/arr")), c(7L, 8L, 9L))
})

test_that("IcechunkStore gets, finds and lists keys", {
  skip_if_no_icechunk()
  store <- ic_basic()
  expect_type(store$get_item("zarr.json"), "raw")
  expect_true(store$contains_item("sub/zarr.json"))
  expect_false(store$contains_item("nope/zarr.json"))
  expect_error(store$get_item("nope/zarr.json"), "KeyError")

  root <- store$listdir()
  expect_true(all(c("zarr.json", "sub", "sharded", "int32_zstd") %in% root))
  expect_false(is.unsorted(root))
  expect_equal(store$listdir("sub"), c("arr", "zarr.json"))
  expect_equal(store$listdir("sub/"), c("arr", "zarr.json"))
  expect_error(store$listdir("nope"), "KeyError: nope")
})

test_that("IcechunkStore fetches a key once for contains_item then get_item", {
  skip_if_no_icechunk()
  store <- ic_basic()
  fetches <- 0L
  real <- zarrs_get_key
  local_mocked_bindings(zarrs_get_key = function(...) {
    fetches <<- fetches + 1L
    real(...)
  })
  expect_true(store$contains_item("zarr.json"))
  expect_type(store$get_item("zarr.json"), "raw")
  expect_equal(fetches, 1L)
  # The remembered value is used once, and only for the same key.
  expect_type(store$get_item("zarr.json"), "raw")
  expect_equal(fetches, 2L)
  expect_false(store$contains_item("nope/zarr.json"))
  expect_type(store$get_item("sub/zarr.json"), "raw")
  expect_equal(fetches, 4L)
})

test_that("IcechunkStore cannot be cloned", {
  skip_if_no_icechunk()
  store <- ic_basic()
  # A clone would share the session, and its finalizer would close it.
  expect_null(store$clone)
})

test_that("zarrs_list_dir lists any listable store", {
  skip_if_no_icechunk()
  dir <- withr::local_tempdir()
  zarr_create_group(DirectoryStore$new(dir))
  expect_equal(zarrs_list_dir(dir, ""),
               list(keys = c(".zgroup"), prefixes = character(0)))
  expect_error(zarrs_list_dir("https://example.com/data.zarr", ""),
               "does not support listing")
})

test_that("IcechunkStore reads every dtype and codec", {
  skip_if_no_icechunk()
  store <- ic_basic()
  cases <- list(
    int8_plain = list(type = "integer", add = 0),
    int16_gzip = list(type = "integer", add = 0),
    int32_zstd = list(type = "integer", add = 0),
    int64_blosc = list(type = "double", add = 0, int64 = TRUE),
    uint8_plain = list(type = "integer", add = 0),
    uint16_gzip = list(type = "integer", add = 0),
    uint32_zstd = list(type = "double", add = 0),
    uint64_blosc = list(type = "double", add = 0, int64 = TRUE),
    float32_zstd = list(type = "double", add = 0.5),
    float64_gzip = list(type = "double", add = 0.5)
  )
  for (name in names(cases)) {
    expected <- base_2d + cases[[name]]$add
    # uint64 warns that bit64 is signed; the fixture values are small.
    x <- suppressWarnings(read_all(store, name))
    expect_type(x, cases[[name]]$type)
    expect_equal(dim(x), c(6L, 5L), info = name)
    if (isTRUE(cases[[name]]$int64) && requireNamespace("bit64", quietly = TRUE)) {
      # 8-byte integers take the R-native path and come back as integer64;
      # as.vector() would drop the class and expose the raw bits.
      expect_s3_class(x, "integer64")
      x <- as.numeric(x)
    }
    expect_equal(as.vector(x), as.vector(expected), info = name)
    expect_equal(as.vector(zarrs_read_all(store, name)), as.vector(expected),
                 info = name)
  }

  expect_equal(as.vector(read_all(store, "bool")), (0:6) %% 3 == 0)
  # pizzarr's R-level metadata parser does not know crc32c, so read this one
  # through zarrs directly.
  expect_equal(zarrs_read_all(store, "float64_bigendian_crc32c"),
               matrix(0:11 / 4, 4, 3, byrow = TRUE))
  expect_equal(read_all(store, "int32_transpose"),
               matrix(0:23, 4, 6, byrow = TRUE), ignore_attr = TRUE)
})

test_that("IcechunkStore reads slices and falls back for strided selections", {
  skip_if_no_icechunk()
  a <- zarr_open_array(ic_basic(), path = "int32_zstd")
  expect_equal(a$get_item(list(slice(2, 4), slice(1, 3)))$data,
               base_2d[2:4, 1:3], ignore_attr = TRUE)
  # step > 1 is not eligible for zarrs: read key by key in R.
  expect_equal(a$get_item(list(slice(1, 6, 2), "..."))$data,
               base_2d[c(1, 3, 5), ], ignore_attr = TRUE)
})

test_that("IcechunkStore reads missing chunks as the fill value", {
  skip_if_no_icechunk()
  store <- ic_basic()
  expected <- matrix(-1L, 8, 8)
  expected[1:4, 1:4] <- matrix(0:15, 4, 4, byrow = TRUE)
  expect_equal(zarrs_read_all(store, "missing"), expected)
  expect_equal(read_all(store, "missing"), expected, ignore_attr = TRUE)
})

test_that("IcechunkStore reads sharded arrays, including sparse shards", {
  skip_if_no_icechunk()
  store <- ic_basic()
  expect_equal(zarrs_read_all(store, "sharded"),
               matrix(as.double(0:63), 8, 8, byrow = TRUE))
  id <- store$get_store_identifier()
  part <- zarrs_get_subset(id, "sharded", list(c(1L, 3L), c(5L, 7L)), NULL)
  expect_equal(array(part$data, part$shape),
               matrix(as.double(0:63), 8, 8, byrow = TRUE)[2:3, 6:7])

  sparse <- matrix(NaN, 8, 8)
  sparse[1:2, 1:2] <- matrix(c(1, 2, 3, 4), 2, 2, byrow = TRUE)
  expect_equal(zarrs_read_all(store, "sharded_sparse"), sparse)
  # Part of a written shard, and part of a never-written shard: partial
  # reads that must give the fill value for missing inner chunks.
  p1 <- zarrs_get_subset(id, "sharded_sparse", list(c(1L, 3L), c(1L, 3L)), NULL)
  expect_equal(array(p1$data, p1$shape), sparse[2:3, 2:3])
  p2 <- zarrs_get_subset(id, "sharded_sparse", list(c(5L, 7L), c(4L, 6L)), NULL)
  expect_true(all(is.nan(p2$data)))
})

# --- Versions -------------------------------------------------------------

test_that("IcechunkStore reads a branch, a tag and a snapshot", {
  skip_if_no_icechunk()
  refs <- jsonlite::read_json(ic_path("refs.json"))
  version_at <- function(...) as.vector(read_all(ic_basic(...), "version"))
  expect_equal(version_at(), rep(2L, 4))
  expect_equal(version_at(branch = "main"), rep(2L, 4))
  expect_equal(version_at(branch = "dev"), rep(3L, 4))
  expect_equal(version_at(tag = "v1"), rep(1L, 4))
  expect_equal(version_at(snapshot = refs$v1), rep(1L, 4))
  expect_equal(version_at(snapshot = refs$dev), rep(3L, 4))

  expect_match(ic_basic(tag = "v1")$get_store_identifier(), "@tag:v1#")
  expect_match(ic_basic(snapshot = refs$v1)$get_store_identifier(),
               paste0("@snapshot:", refs$v1, "#"))
})

test_that("every IcechunkStore has its own session", {
  skip_if_no_icechunk()
  a <- ic_basic()
  b <- ic_basic()
  expect_false(a$get_store_identifier() == b$get_store_identifier())
  b$close()
  expect_equal(as.vector(zarrs_read_all(a, "version")), rep(2L, 4))
})

test_that("IcechunkStore errors on unknown or invalid refs", {
  skip_if_no_icechunk()
  expect_error(ic_basic(branch = "nope"),
               "IcechunkRefNotFound\\(.*\\): branch \"nope\" not found")
  expect_error(ic_basic(tag = "nope"), "IcechunkRefNotFound.*tag \"nope\"")
  expect_error(ic_basic(snapshot = "AAAAAAAAAAAAAAAAAAAA"),
               "IcechunkRefNotFound.*snapshot")
  expect_error(ic_basic(snapshot = "not-a-snapshot"),
               "\"not-a-snapshot\" is not a valid snapshot id")
  expect_error(ic_basic(branch = "main", tag = "v1"),
               "ValueError\\(give at most one of branch, tag or snapshot\\)")
  expect_error(ic_basic(tag = c("a", "b")),
               "TypeError\\(tag must be a single string\\)")
  expect_error(ic_basic(branch = NA_character_),
               "branch must be a single string")
  expect_error(zarrs_icechunk_open(ic_path("basic.icechunk"), "commit", "x",
                                   "{}", "{}"),
               "unknown ref kind \"commit\"")
})

test_that("IcechunkStore reads an Icechunk format 1 repository", {
  skip_if_no_icechunk()
  v1 <- ic_path("v1.icechunk")
  expect_equal(as.vector(read_all(IcechunkStore$new(v1), "x")), 1:3)
  expect_equal(as.vector(read_all(IcechunkStore$new(v1, tag = "t"), "x")),
               1:3)
})

test_that("IcechunkStore reports errors starting a session", {
  skip_if_no_icechunk()
  # Format 1 refs are JSON files. A corrupt tag ref leaves the repository
  # (whose main branch is fine) openable, but a session at that tag fails.
  repo <- file.path(withr::local_tempdir(), "v1.icechunk")
  dir.create(repo)
  file.copy(list.files(ic_path("v1.icechunk"), full.names = TRUE), repo,
            recursive = TRUE)
  writeLines("{not json", file.path(repo, "refs", "tag.t", "ref.json"))
  expect_s3_class(IcechunkStore$new(repo), "IcechunkStore")
  expect_error(IcechunkStore$new(repo, tag = "t"),
               "IcechunkOpen\\(.*\\): cannot serialize ref json")
})

# --- Bad locations and options ---------------------------------------------

test_that("IcechunkStore errors on bad URLs and options", {
  skip_if_no_icechunk()
  expect_error(IcechunkStore$new(1),
               "TypeError\\(url must be a single string\\)")
  expect_error(IcechunkStore$new("ftp://host/repo"),
               "IcechunkOpen\\(ftp://host/repo\\): unsupported URL scheme")
  # Errors from the zarrs backend do not show the internal call.
  err <- tryCatch(IcechunkStore$new("ftp://host/repo"), error = identity)
  expect_null(conditionCall(err))
  expect_error(IcechunkStore$new("https://[::1"),
               "IcechunkOpen\\(https://\\[::1\\): error parsing URL")
  empty <- withr::local_tempdir()
  expect_error(IcechunkStore$new(empty), "IcechunkOpen")
  expect_error(IcechunkStore$new(paste0("file://", empty)), "IcechunkOpen")
  expect_error(ic_basic(storage_options = list(regoin = "x")),
               "invalid storage_options: unknown field `regoin`")
  expect_error(ic_basic(storage_options = list(anonymous = "yes")),
               "invalid storage_options")
  expect_error(ic_basic(storage_options = list("x")),
               "invalid storage_options")
  expect_error(ic_basic(storage_options = list(region = "us-east-1")),
               "option\\(s\\) region do not apply to file:// locations")
  expect_error(ic_basic(storage_options = list(name = "x", anonymous = TRUE)),
               "option\\(s\\) anonymous, name do not apply")
  expect_error(IcechunkStore$new("file://[bad/repo"),
               "is not a valid file:// URL")
})

test_that("IcechunkStore opens file:// URLs", {
  skip_if_no_icechunk()
  url <- file_url(ic_path("basic.icechunk"))
  expect_equal(as.vector(read_all(IcechunkStore$new(url), "version")),
               rep(2L, 4))
})

test_that("IcechunkStore keeps URL query strings out of ids and messages", {
  skip_if_no_icechunk()
  url <- paste0(file_url(ic_path("basic.icechunk")), "?token=secret")
  store <- IcechunkStore$new(url)
  expect_false(grepl("secret", store$get_store_identifier()))
  expect_false(any(grepl("secret", capture.output(print(store)))))
  err <- tryCatch(IcechunkStore$new("ftp://host/repo?token=secret"),
                  error = conditionMessage)
  expect_match(err, "IcechunkOpen\\(ftp://host/repo\\)")
  expect_false(grepl("secret", err))
})

# --- Read-only ------------------------------------------------------------

test_that("IcechunkStore is read-only", {
  skip_if_no_icechunk()
  store <- ic_basic()
  expect_error(store$set_item("x", as.raw(1)), "ReadOnlyError")
  expect_error(store$delete_item("zarr.json"), "NotImplementedError")
  expect_error(store$rmdir("sub"), "not erasable")
  expect_false(can_use_zarrs_write(NULL, store))
  expect_false(can_use_zarrs_create(store, Dtype$new("<i4")))

  # Opened read-only by default ...
  a <- zarr_open_array(store, path = "int32_zstd")
  expect_error(a$set_item("...", base_2d), "ReadOnlyError")
  # ... and still read-only when asked for write access.
  a <- zarr_open_array(store, path = "int32_zstd", mode = "r+")
  expect_error(a$set_item("...", base_2d), "ReadOnlyError")
  expect_error(zarr_create(c(2, 2), store = store, path = "new"),
               "ReadOnlyError")

  # The zarrs backend refuses writes to the session too.
  id <- store$get_store_identifier()
  expect_error(
    zarrs_set_subset(id, "int32_zstd", list(c(0L, 1L), c(0L, 1L)), 1L, NULL),
    "StoreReadOnly"
  )
  expect_error(
    zarrs_create_array(id, "new", c(2L, 2L), c(2L, 2L), "int32", "none", 0L,
                       "{}", 3L),
    "StoreReadOnly"
  )
  expect_equal(as.vector(zarrs_read_all(store, "int32_zstd")),
               as.vector(base_2d))
})

# --- Virtual chunks ---------------------------------------------------------

test_that("IcechunkStore reads virtual chunks from an authorized location", {
  skip_if_no_icechunk()
  store <- ic_virtual(
    virtual_chunk_containers = vcc(virtual_source(), name = "fixtures")
  )
  expect_equal(as.vector(zarrs_read_all(store, "v")), 0:7 * 1.5)
  expect_equal(as.vector(read_all(store, "v")), 0:7 * 1.5)
})

test_that("IcechunkStore refuses unauthorized virtual chunk locations", {
  skip_if_no_icechunk()
  store <- ic_virtual()
  expect_error(read_all(store, "v"), "authorize the virtual chunk container")
  expect_error(zarrs_read_all(store, "v"),
               "authorize the virtual chunk container")

  # A name must be one of the repository's containers: authorizing another
  # location does not add a container.
  other <- file_url(withr::local_tempdir())
  expect_error(
    ic_virtual(virtual_chunk_containers = vcc(other, name = "elsewhere")),
    "no virtual chunk container named \"elsewhere\""
  )
})

test_that("IcechunkStore authorizes containers the repository declares", {
  skip_if_no_icechunk()
  # The fixture's "fixtures" container is saved with a placeholder prefix,
  # so authorizing it works but its chunks are not there to read.
  store <- ic_virtual(virtual_chunk_containers = vcc(
    "file:///pizzarr-fixtures/virtual-source/"
  ))
  expect_error(read_all(store, "v"), "error fetching virtual reference")

  expect_error(
    ic_virtual(virtual_chunk_containers = vcc(virtual_source())),
    "declares no virtual chunk container .*give the `name` of one of its"
  )
})

test_that("IcechunkStore checks virtual chunk containers", {
  skip_if_no_icechunk()
  # A declared container takes only `anonymous`: its store settings come from
  # the repository.
  declared <- "s3://pizzarr-fixtures-declared/"
  expect_s3_class(
    ic_virtual(virtual_chunk_containers = vcc(declared, anonymous = TRUE)),
    "IcechunkStore"
  )
  expect_error(
    ic_virtual(virtual_chunk_containers = vcc(declared, region = "us-east-1")),
    "only `anonymous` applies to the declared virtual chunk container"
  )
  dup <- c(vcc(virtual_source(), name = "fixtures"),
           vcc(virtual_source(), name = "fixtures"))
  expect_error(ic_virtual(virtual_chunk_containers = dup),
               "ValueError\\(duplicate virtual_chunk_containers prefix")
  # Each supported scheme can redefine a named container.
  for (prefix in c("s3://bucket/data/", "gs://bucket/data/")) {
    expect_s3_class(
      ic_virtual(virtual_chunk_containers = vcc(prefix, name = "fixtures",
                                                anonymous = TRUE)),
      "IcechunkStore"
    )
  }
  expect_s3_class(
    ic_virtual(virtual_chunk_containers = vcc("https://example.com/data/",
                                              name = "fixtures")),
    "IcechunkStore"
  )
  expect_error(
    ic_virtual(virtual_chunk_containers = vcc("https://example.com/data/",
                                              name = "fixtures",
                                              anonymous = TRUE)),
    "option\\(s\\) anonymous do not apply to https:// locations"
  )
  expect_error(
    ic_virtual(virtual_chunk_containers = vcc("/data/", name = "fixtures")),
    "unsupported virtual chunk container prefix \"/data/\""
  )
  expect_error(
    ic_virtual(virtual_chunk_containers = vcc("ftp://host/data/")),
    "unsupported virtual chunk container prefix \"ftp://host/data/\""
  )
  expect_error(
    ic_virtual(virtual_chunk_containers = vcc(virtual_source(), name = "a/b")),
    "no virtual chunk container named \"a/b\""
  )
  expect_error(
    ic_virtual(virtual_chunk_containers = vcc(virtual_source(), nmae = "x")),
    "invalid virtual_chunk_containers: unknown field `nmae`"
  )
  expect_error(
    ic_virtual(virtual_chunk_containers = list(list(name = "fixtures"))),
    "invalid virtual_chunk_containers"
  )
})

# --- Session lifetime ---------------------------------------------------------

test_that("IcechunkStore$close releases the session", {
  skip_if_no_icechunk()
  store <- ic_basic()
  id <- store$get_store_identifier()
  store$close()
  expect_error(zarrs_get_key(id, "zarr.json"), "no open Icechunk session")
  expect_error(store$get_item("zarr.json"), "no open Icechunk session")
  expect_false(zarrs_close_store(id))
})

test_that("a garbage-collected IcechunkStore releases its session", {
  skip_if_no_icechunk()
  id <- ic_basic()$get_store_identifier()
  invisible(gc())
  expect_false(zarrs_close_store(id))
})

# --- Remote repositories (network) ------------------------------------------

test_that("IcechunkStore reads a public repository on S3", {
  skip_if_no_icechunk()
  skip_on_cran()
  skip_if_offline()
  url <- "s3://icechunk-public-data/v1/era5_weatherbench2"
  store <- IcechunkStore$new(
    url, storage_options = list(region = "us-east-1", anonymous = TRUE)
  )
  lat <- read_all(store, "1x721x1440/latitude")
  expect_length(lat, 721)
  expect_equal(range(lat), c(-90, 90))

  # Environment credentials are used unless anonymous is set: bogus ones
  # are refused.
  withr::local_envvar(c(AWS_ACCESS_KEY_ID = "AKIAEXAMPLE",
                        AWS_SECRET_ACCESS_KEY = "not-a-secret",
                        AWS_REGION = "us-east-1"))
  expect_error(IcechunkStore$new(url), "IcechunkOpen")
})

test_that("IcechunkStore reaches GCS and HTTP repositories", {
  skip_if_no_icechunk()
  skip_on_cran()
  skip_if_offline()
  # GCS bucket names may not contain "google", so nobody can create this
  # one; the request still reaches GCS and fails with "not found".
  gcs_url <- "gs://pizzarr-google-no-such-bucket/repo"
  expect_error(
    IcechunkStore$new(gcs_url,
                      storage_options = list(anonymous = TRUE)),
    "IcechunkOpen"
  )
  withr::local_envvar(c(GOOGLE_SERVICE_ACCOUNT_KEY = "not json"))
  expect_error(IcechunkStore$new(gcs_url),
               "IcechunkOpen")
  expect_error(IcechunkStore$new("https://example.com/no-such-repo/"),
               "IcechunkOpen")
})
