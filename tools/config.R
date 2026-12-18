# Note: Any variables prefixed with `.` are used for text
# replacement in the Makevars.in and Makevars.win.in

# ---- WebR/Wasm short-circuit -------------------------------------
# The r-universe Wasm tier ships pizzarr as pure R: the zarrs Rust
# backend does not compile on wasm32 (reqwest::blocking, tokio,
# rayon, object_store are incompatible). Skip msrv.R + Rust build
# entirely and install a stub Makevars that only builds the no-op
# C entrypoint. is_zarrs_available() handles the runtime dispatch.
webr_target <- "wasm32-unknown-emscripten"
is_wasm <- identical(R.version$platform, webr_target)

if (is_wasm) {
  message("Building for WebR: pure-R tier (skipping Rust compilation).")

  copy_template <- function(src, dst) {
    if (!file.exists(src)) stop("Expected template not found: ", src)
    if (file.exists(dst)) {
      message("Cleaning previous `", dst, "`.")
      invisible(file.remove(dst))
    }
    con <- file(dst, open = "wb")
    writeLines(readLines(src), con, sep = "\n")
    close(con)
    message("Wrote `", dst, "`.")
  }

  # Replace the Rust-calling entrypoint with a no-op so that the .so
  # only exposes a stub R_init_pizzarr. (R auto-compiles every src/*.c,
  # so the stub lives in tools/ and is copied in on wasm only.)
  copy_template("tools/entrypoint-wasm.c", "src/entrypoint.c")
  copy_template("src/Makevars.wasm", "src/Makevars")

  message("`tools/config.R` has finished.")
  quit(save = "no", status = 0)
}

# check the packages MSRV first
source("tools/msrv.R")

# check DEBUG, NOT_CRAN, and PIZZARR_FEATURES environment variables
env_debug <- Sys.getenv("DEBUG")
env_not_cran <- Sys.getenv("NOT_CRAN")
env_features <- Sys.getenv("PIZZARR_FEATURES")

# check if the vendored zip file exists
vendor_exists <- file.exists("src/rust/vendor.tar.xz")

is_not_cran <- env_not_cran != ""
is_debug <- env_debug != ""

if (is_debug) {
  # if we have DEBUG then we set not cran to true
  # CRAN is always release build
  is_not_cran <- TRUE
  message("Creating DEBUG build.")
}

if (!is_not_cran) {
  message("Building for CRAN.")
}

# we set cran flags only if NOT_CRAN is empty and if
# the vendored crates are present.
.cran_flags <- ifelse(
  !is_not_cran && vendor_exists,
  "-j 2 --offline",
  ""
)

# when DEBUG env var is present we use `--debug` build
.profile <- ifelse(is_debug, "", "--release")

# PIZZARR_FEATURES env var enables extra Cargo features. When unset, default
# to "s3,gcs,icechunk" so every Rust build ships with cloud store + blosc +
# sharding support and IcechunkStore. icechunk needs a newer rustc than the
# rest of the package (tools/msrv.R); with an older rustc the default drops it
# rather than failing. The CRAN tier is the pure-R tarball produced by
# tools/cran-build.sh (src/ stripped), so this default never reaches CRAN — it
# only affects builds that actually compile Rust (r-universe binaries, local
# source installs).
if (!nzchar(env_features)) {
  if (rust_supports_icechunk) {
    env_features <- "s3,gcs,icechunk"
  } else {
    env_features <- "s3,gcs"
    message(
      "rustc ", current_rust_version, " is older than ", icechunk_msrv,
      ", which the icechunk feature needs: building without IcechunkStore."
    )
  }
  message("Defaulting PIZZARR_FEATURES to '", env_features, "'.")
}

# "none" is an escape hatch: build with Cargo's default features only.
if (identical(env_features, "none")) {
  env_features <- ""
  message("PIZZARR_FEATURES='none': using default Cargo features only.")
}

.cargo_features <- ifelse(
  nzchar(env_features),
  paste0("--features ", env_features),
  ""
)
if (nzchar(env_features)) {
  message("Extra Cargo features: ", env_features)
}
# Only clean the build cache for CRAN builds (vendored, offline).
# Development builds (NOT_CRAN or DEBUG) keep the target dir for
# incremental compilation — avoids 5-minute full rebuilds.
.clean_targets <- ifelse(!is_not_cran && vendor_exists, "$(TARGET_DIR)", "")

# We specify this target when building for webR
webr_target <- "wasm32-unknown-emscripten"

# here we check if the platform we are building for is webr
is_wasm <- identical(R.version$platform, webr_target)

# print to terminal to inform we are building for webr
if (is_wasm) {
  message("Building for WebR")
}

# we check if we are making a debug build or not
# if so, the LIBDIR environment variable becomes:
# LIBDIR = $(TARGET_DIR)/{wasm32-unknown-emscripten}/debug
# this will be used to fill out the LIBDIR env var for Makevars.in
target_libpath <- if (is_wasm) "wasm32-unknown-emscripten" else NULL
cfg <- if (is_debug) "debug" else "release"

# used to replace @LIBDIR@
.libdir <- paste(c(target_libpath, cfg), collapse = "/")

# use this to replace @TARGET@
# we specify the target _only_ on webR
# there may be use cases later where this can be adapted or expanded
.target <- ifelse(is_wasm, paste0("--target=", webr_target), "")

# add panic exports only for WASM builds
.panic_exports <- ifelse(
  is_wasm,
  "CARGO_PROFILE_DEV_PANIC=\"abort\" CARGO_PROFILE_RELEASE_PANIC=\"abort\" ",
  ""
)

# read in the Makevars.in file checking
is_windows <- .Platform[["OS.type"]] == "windows"

# On Linux, zarrs_http links OpenSSL via reqwest/native-tls.
# macOS uses Security.framework (handled by Rust build scripts).
# Use pkg-config to get the right flags; fall back to -lssl -lcrypto.
is_linux <- Sys.info()[["sysname"]] == "Linux"
.pkg_libs_extra <- ""
if (is_linux) {
  openssl_libs <- tryCatch(
    system2("pkg-config", c("--libs", "openssl"), stdout = TRUE, stderr = FALSE),
    error = function(e) NULL,
    warning = function(w) NULL
  )
  if (!is.null(openssl_libs) && length(openssl_libs) > 0) {
    .pkg_libs_extra <- paste(openssl_libs, collapse = " ")
    message("OpenSSL found via pkg-config: ", .pkg_libs_extra)
  } else {
    .pkg_libs_extra <- "-lssl -lcrypto"
    message("pkg-config not found or no openssl; using default: ", .pkg_libs_extra)
  }
}

# if windows we replace in the Makevars.win.in
mv_fp <- ifelse(
  is_windows,
  "src/Makevars.win.in",
  "src/Makevars.in"
)

# set the output file
mv_ofp <- ifelse(
  is_windows,
  "src/Makevars.win",
  "src/Makevars"
)

# delete the existing Makevars{.win/.wasm}
if (file.exists(mv_ofp)) {
  message("Cleaning previous `", mv_ofp, "`.")
  invisible(file.remove(mv_ofp))
}

# read as a single string
mv_txt <- readLines(mv_fp)

# replace placeholder values
new_txt <- gsub("@CRAN_FLAGS@", .cran_flags, mv_txt) |>
  gsub("@PROFILE@", .profile, x = _) |>
  gsub("@CLEAN_TARGET@", .clean_targets, x = _) |>
  gsub("@LIBDIR@", .libdir, x = _) |>
  gsub("@TARGET@", .target, x = _) |>
  gsub("@PANIC_EXPORTS@", .panic_exports, x = _) |>
  gsub("@CARGO_FEATURES@", .cargo_features, x = _) |>
  gsub("@PKG_LIBS_EXTRA@", .pkg_libs_extra, x = _)

message("Writing `", mv_ofp, "`.")
con <- file(mv_ofp, open = "wb")
writeLines(new_txt, con, sep = "\n")
close(con)

message("`tools/config.R` has finished.")
