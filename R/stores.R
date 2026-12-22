#' Abstract store for Zarr
#' @title Store Class
#' @docType class
#' @description
#' Class representing an abstract store
#'
#' @format [R6::R6Class]
#' @family Store classes
#' @rdname Store
#' @export
Store <- R6::R6Class("Store",
   private = list(
      readable = NULL,
      writeable = NULL,
      erasable = NULL,
      listable = NULL,
      store_version = NULL,
      zmetadata = NULL,
      #' @keywords internal
      listdir_from_keys = function(path) {
        stop("NotImplementedError(listdir_from_keys)")
      },
      #' @keywords internal
      rename_from_keys = function(src_path, dst_path) {
        stop("NotImplementedError(rename_from_keys)")
      },
      #' @keywords internal
      rmdir_from_keys = function(path) {
        stop("NotImplementedError(rmdir_from_keys)")
      }
   ),
   public = list(
    #' @field metadata_class The metadata encoder/decoder for this store.
    #' @keywords internal
    metadata_class = NULL,
    #' @description 
    #' Create a `Store` object 
    initialize = function() {
      private$readable <- TRUE
      private$writeable <- TRUE
      private$erasable <- TRUE
      private$listable <- TRUE
      private$store_version <- 2
      self$metadata_class <- Metadata2$new()
    },
    #' @description
    #' Test if Store is readable.
    #' @return Logical.
    is_readable = function() {
      return(private$readable)
    },
    #' @description
    #' Test if Store is writeable.
    #' @return Logical.
    is_writeable = function() {
      return(private$writeable)
    },
    #' @description
    #' Test if Store is eraseable.
    #' @return Logical.
    is_erasable = function() {
      return(private$erasable)
    },
    #' @description
    #' Test if Store is listable.
    #' @return Logical.
    is_listable = function() {
      return(private$listable)
    },
    #' @description
    #' Close the store.
    #' @return `NULL`.
    close = function() {
      # Do nothing by default
    },
    #' @description
    #' List the store directory.
    #' @param path character path.
    #' @return Character vector of keys.
    listdir = function(path=NA) {
      if(is.na(path)) {
        path <- ""
      }
      path <- normalize_storage_path(path)
      return(private$listdir_from_keys(path))
    },
    #' @description
    #' Rename a Store path.
    #' @param src_path character source path.
    #' @param dst_path character destination path.
    #' @return `NULL` (called for side effects).
    rename = function(src_path, dst_path) {
      if(!self$is_erasable()) {
        stop("Store is not erasable, cannot call 'rename'")
      }
      private$rename_from_keys(src_path, dst_path)
    },
    #' @description
    #' Remove a path within a Store.
    #' @param path character path.
    #' @return `NULL` (called for side effects).
    rmdir = function(path) {
      if(!self$is_erasable()) {
        stop("Store is not erasable, cannot call 'rmdir'")
      }
      path <- normalize_storage_path(path)
      private$rmdir_from_keys(path)
    },
     #' @description
     #' Get an item from the store.
     #' @param key The item key.
     #' @return The item data in a vector of type raw.
     get_item = function(key) {

     },
     #' @description
     #' Set an item in the store.
     #' @param key The item key.
     #' @param value The item value as a vector of type raw.
     #' @return `NULL` (called for side effects).
     set_item = function(key, value) {

     },
     #' @description
     #' Determine whether the store contains an item.
     #' @param key The item key.
     #' @return A boolean value.
     contains_item = function(key) {

     },
    #' @description
    #' Delete an item from the store.
    #' @param key The item key.
    #' @return `NULL` (called for side effects).
    delete_item = function(key) {
      stop("NotImplementedError(delete_item)")
    },
    #' @description
    #' Get consolidated metadata if it exists.
    #' @return A list or `NULL`.
    get_consolidated_metadata = function() {
      return(private$zmetadata)
    },
    #' @description
    #' Return a store identifier for zarrs dispatch.
    #'
    #' Subclasses override this to return a filesystem path or URL.
    #' Returns `NULL` by default (signals: use R-native path).
    #' @return A character string or `NULL`.
    get_store_identifier = function() {
      NULL
    },
    #' @description
    #' Print a human-readable summary of the store.
    #' @param ... Ignored.
    #' @return `self` (invisibly).
    print = function(...) {
      cat(paste0("<", class(self)[1], ">\n"))
      invisible(self)
    }
   )
)

# Reference: https://github.com/zarr-developers/zarr_implementations/blob/c0bd932/generate_data/js/src/fsstore.js#L7

#' DirectoryStore for Zarr
#' @title DirectoryStore Class
#' @docType class
#' @description
#' Store class using directories and files on a standard file system.
#'
#' @format [R6::R6Class] inheriting from [Store].
#' @family Store classes
#' @rdname DirectoryStore
#' @export
DirectoryStore <- R6::R6Class("DirectoryStore",
  inherit = Store,
  public = list(
    #' @field root The path to the root of the store.
    #' @keywords internal
    root = NULL,
    #' @description
    #' Create a new file system store.
    #' @param root The path to the root of the store.
    #' @return A new `DirectoryStore` object.
    initialize = function(root) {
      super$initialize()
      self$root <- root
      if(!dir.exists(root)) {
        dir.create(root, recursive = TRUE, showWarnings = FALSE)
      }
    },
    #' @description
    #' Get an item from the store.
    #' @param key The item key.
    #' @return The item data in a vector of type raw.
    get_item = function(key) {
      fp <- file.path(self$root, key)
      if(!file.exists(fp)) {
        stop("KeyError: ", key)
      }
      fp_size <- file.info(fp)$size
      fp_pointer <- file(fp, "rb")
      on.exit(close(fp_pointer), add = TRUE)
      fp_data <- readBin(fp_pointer, what = "raw", n = fp_size)
      return(fp_data)
    },
    #' @description
    #' Set an item in the store.
    #' @param key The item key.
    #' @param value The item value as a vector of type raw.
    #' @return `NULL` (called for side effects).
    set_item = function(key, value) {
      fp <- file.path(self$root, key)
      dir.create(dirname(fp), recursive = TRUE, showWarnings = FALSE)
      fp_pointer <- file(fp, "wb")
      on.exit(close(fp_pointer), add = TRUE)
      writeBin(value, fp_pointer)
    },
    #' @description
    #' Determine whether the store contains an item.
    #' @param key The item key.
    #' @return A boolean value.
    contains_item = function(key) {
      fp <- file.path(self$root, key)
      return(file.exists(fp))
    },
    #' @description
    #' Delete an item from the store.
    #' @param key The item key.
    #' @return `NULL` (called for side effects).
    delete_item = function(key) {
      fp <- file.path(self$root, key)
      if(file.exists(fp)) {
        file.remove(fp)
      }
    },
    #' @description
    #' Remove a path within a Store.
    #' @param path Character path.
    #' @return `NULL` (called for side effects).
    rmdir = function(path=NA) {
      path <- normalize_storage_path(path)
      dir_path <- self$root
      if(!is.na(path)) {
        dir_path <- file.path(self$root, path)
      }
      if(dir.exists(dir_path)) {
        unlink(dir_path, recursive = TRUE)
      }
    },
    #' @description
    #' List the store directory.
    #' @param path Character path.
    #' @return `character()` vector of entries.
    listdir = function(path=NA) {
      if(is_na(path)) {
        dir_path <- self$root
      } else {
        dir_path <- file.path(self$root, path)
      }
      if(!dir.exists(dir_path)) {
        stop("KeyError: ", path)
      }
      dir_list <- sort(list.files(dir_path, full.names = FALSE, all.files = TRUE, include.dirs = TRUE))
      dir_list <- dir_list[!dir_list %in% c(".", "..")]
      return(dir_list)
    },
    #' @description
    #' Print a human-readable summary of the store.
    #' @description
    #' Return the absolute filesystem path for zarrs dispatch.
    #' @return A character string.
    get_store_identifier = function() {
      normalizePath(self$root, mustWork = FALSE)
    },
    #' @param ... Ignored.
    #' @return `self` (invisibly).
    print = function(...) {
      cat(paste0("<DirectoryStore> file://", self$root, "\n"))
      invisible(self)
    }
  )
)


# Reference: https://github.com/zarr-developers/zarr-python/blob/a5dfc3b4/zarr/storage.py#L512

#' MemoryStore for Zarr
#' @title MemoryStore Class
#' @docType class
#' @description
#' Store class that uses a hierarchy of list objects,
#' thus all data will be held in main memory.
#'
#' @format [R6::R6Class] inheriting from [Store].
#' @family Store classes
#' @rdname MemoryStore
#' @export
MemoryStore <- R6::R6Class("MemoryStore",
   inherit = Store,
   public = list(
     #' @field root The root list for the store.
     #' @keywords internal
     root = NULL,
     #' @description
     #' Create a new memory store.
     #' @return A new `MemoryStore` object.
     initialize = function() {
      super$initialize()
       self$root <- obj_list()
     },
     #' @description
     #' Get the parent of an item.
     #' @keywords internal
     #' @param item The item key.
     #' @return A list with the keys `parent` and `key`.
     get_parent = function(item) {
       parent <- self$root
       segments <- strsplit(item, "/")[[1]]
       if (length(segments) > 1) {
         for(k in segments[1:(length(segments)-1)]) {
           parent <- parent[[k]]
           if(!is.list(parent)) {
             stop("KeyError: ", item)
           }
         }
       }
       return(list(parent = parent, key = segments[length(segments)]))
     },
     #' @description
     #' Get an item from the store.
     #' @param item The item key.
     #' @return The item data in a vector of type raw.
     get_item = function(item=NA) {
       if(is_na(item)) {
        return(self$root)
       }
       parent_and_key <- self$get_parent(item)
       parent <- parent_and_key$parent
       key <- parent_and_key$key

       if(key %in% names(parent)) {
         value <- parent[[key]]
       } else {
         stop("KeyError: ", item)
       }
       return(value)
     },
     #' @description
     #' Set an item in the store.
     #' @param item The item key.
     #' @param value The item value as a vector of type raw.
     #' @return `NULL` (called for side effects).
     set_item = function(item, value) {
       segments <- strsplit(item, "/")[[1]]
       if(length(segments) > 1) {
         for(i in 1:(length(segments)-1)) {
           k <- segments[i]
           if(i == 1 && k %in% names(self$root)) {
             if(!is.list(self$root[[k]])) {
               stop("KeyError: ", item)
             }
           } else if(i > 1 && k %in% names(self$root[[segments[1:(i-1)]]])) {
             if(!is.list(self$root[[segments[1:i]]])) {
               stop("KeyError: ", item)
             }
           } else {
             self$root[[segments[1:i]]] <- obj_list()
           }
         }
       }
       self$root[[segments]] <- value
     },
     #' @description
     #' Determine whether the store contains an item.
     #' @param item The item key.
     #' @return A boolean value.
     contains_item = function(item) {
       result <- tryCatch({
         parent_and_key <- self$get_parent(item)
         parent <- parent_and_key$parent
         key <- parent_and_key$key
         if(key %in% names(parent)) {
           value <- parent[[key]]
           return(!is.list(value))
         } else {
           return(FALSE)
         }
       }, error = function(e) {
         return(FALSE)
       })
       return(result)
     },
     #' @description
     #' List the store directory.
     #' @param path Character path.
     #' @return `character()` vector of entries.
     listdir = function(path=NA) {
      item <- self$get_item(path)
      if(!is.list(item)) {
        stop("KeyError: ", path)
      }
      return(sort(names(item)))
     },
     #' @description
     #' Delete an item from the store.
     #' @param key The item key.
     #' @return `NULL` (called for side effects).
     delete_item = function(key) {
      self$set_item(key, NULL)
     },
     #' @description
     #' Remove a path within a Store.
     #' @param item Character item.
     #' @return `NULL` (called for side effects).
     rmdir = function(item) {
      if(is_na(item) || item == "") {
        self$root <- obj_list()
      } else {
        self$set_item(item, NULL)
      }
     },
     #' @description
     #' Print a human-readable summary of the store.
     #' @param ... Ignored.
     #' @return `self` (invisibly).
     print = function(...) {
       cat("<MemoryStore>\n")
       invisible(self)
     }
   )
)

#' @keywords internal
item_to_key <- function(item) {
  # Remove leading slash if necessary.
  if(substr(item, 1, 1) == "/") {
    key <- substr(item, 2, length(item))
  } else {
    key <- item
  }
  key
}

# Reference: https://github.com/manzt/zarrita.js/blob/main/packages/storage/src/fetch.ts

#' @title HttpStore Class
#' @docType class
#' @description
#' Store class that uses HTTP requests.
#' Read-only. Depends on the `crul` package.
#'
#' @details
#' This is also the way to read an **S3-compatible bucket over plain HTTPS**.
#' Most public object stores — MinIO, Ceph, Open Storage Network pods,
#' Cloudflare R2, and Google Cloud Storage — expose their objects at a URL,
#' so an `s3://bucket/key` address with endpoint `https://host` becomes:
#'
#' \preformatted{https://host/bucket/key}
#'
#' Unlike [S3Store] and [GcsStore], `HttpStore` works on both distribution
#' tiers: it falls back to the R-native `crul` code path when the zarrs
#' backend is not compiled in, and uses parallel chunk decode when it is.
#' It needs no credentials and no environment configuration.
#'
#' When the store publishes consolidated metadata (V2 `.zmetadata` or
#' V3 inline metadata in the root `zarr.json`),
#' `listdir()` reports its members; without it, HTTP stores cannot be listed
#' and you must address arrays by name.
#'
#' @format [R6::R6Class] inheriting from [Store].
#' @family Store classes
#' @seealso [S3Store] for `s3://` URLs via the zarrs backend.
#'   `vignette("remote-stores")` for worked examples.
#' @examples
#' \dontrun{
#' # USGS gridMET on an Open Storage Network pod, addressed over HTTPS.
#' store <- HttpStore$new("https://usgs.osn.mghpcc.org/mdmf/gdp/gridMET.zarr")
#' g <- zarr_open(store)
#' store$listdir()
#' }
#' @rdname HttpStore
#' @importFrom memoise memoise timeout
#' @export
HttpStore <- R6::R6Class("HttpStore",
  inherit = Store,
  private = list(
    url = NULL,
    base_path = NULL,
    domain = NULL,
    options = NULL,
    headers = NULL,
    client = NULL,
    zmetadata = NULL,
    make_request_memoized = NULL,
    cache_enabled = NULL,
    cache_time_seconds = NULL,
    make_request = function(item) {
      key <- item_to_key(item)
      path <- paste(private$base_path, key, sep="/")

      tryCatch(private$client$get(path = path),
               error = function(e) {
                 warning("Can't proceed, web request failed for '", key,
                         "'. Error was: ", conditionMessage(e))
                 NULL
               })
    },
    memoize_make_request = function() {
      if(private$cache_enabled) {
        private$make_request_memoized <-  memoise(
          function(key) private$make_request(key), 
          ~timeout(private$cache_time_seconds)
        )
      } else {
        private$make_request_memoized <- private$make_request
      }
    },
    get_zmetadata = function() {
      res <- private$make_request(".zmetadata")
      
      if(!is.null(res$status_code) && res$status_code == 200) {
        out <- try_fromJSON(res$parse("UTF-8"))
      } else if(!is.null(res)) {
        out <- private$get_zmetadata_v3()
      } else out <- NULL
      
      return(out)
    },
    # V3 puts consolidated metadata in the root zarr.json.
    # Reshape it to match .zmetadata.
    get_zmetadata_v3 = function() {
      # memoized so opening the root group doesn't fetch zarr.json twice
      res <- private$make_request_memoized(ZARR_JSON)

      if(is.null(res$status_code) || res$status_code != 200) return(NULL)

      root <- try_fromJSON(res$parse("UTF-8"))
      consolidated <- root$consolidated_metadata
      metadata <- consolidated$metadata

      if(!identical(consolidated$kind, "inline") || !is.list(metadata)) return(NULL)

      if(length(metadata) > 0) {
        names(metadata) <- paste0(names(metadata), "/", ZARR_JSON)
      }
      metadata[[ZARR_JSON]] <- root

      return(list(metadata = metadata))
    }
  ),
  public = list(
    #' @description
    #' Create a `HttpStore` object
    #' @param url (`character(1)`)\cr
    #'   URL of the store.
    #' @param options (`list()` or `NA`)\cr
    #'   Options passed to crul.
    #' @param headers (`list()` or `NA`)\cr
    #'   Headers passed to crul.
    #' @return A new `HttpStore` object.
    initialize = function(url, options = NA, headers = NA) {
      super$initialize()
      # Remove trailing slash if necessary.
      if(substr(url, nchar(url), nchar(url)) == "/") {
        private$url <- substr(url, 1, nchar(url)-1)
      } else {
        private$url <- url
      }
      private$options <- options
      private$headers <- headers

      segments <- stringr::str_split(private$url, "/")[[1]]
      private$domain <- paste(segments[1:3], collapse="/")

      # Support both cases in which the store is located at the root
      # of the domain, or located under some base_path.

      private$base_path <- ifelse(length(segments) == 3, "", 
                                  paste(segments[4:length(segments)], collapse="/"))
      
      if(!requireNamespace("crul", quietly = TRUE)) {
        stop("HttpStore requires the crul package")
      }

      private$client <- crul::HttpClient$new(
        url = private$domain,
        opts = private$options,
        headers = private$headers
      )

      private$cache_time_seconds <- getOption("pizzarr.http_store_cache_time_seconds")
      private$cache_enabled <- private$cache_time_seconds > 0

      private$memoize_make_request()
      
      private$zmetadata <- private$get_zmetadata()
    },
    #' @description
    #' Get an item from the store.
    #' @param item The item key.
    #' @return The item data in a vector of type raw.
    get_item = function(item) {
      meta <- try_from_zmeta(item_to_key(item), self)
      if(!is.null(meta)) {
        # consolidated nodes are already parsed, callers expect bytes
        return(charToRaw(jsonlite::toJSON(meta, auto_unbox = TRUE,
                                        null = "null", digits = 17)))
      }
      res <- private$make_request_memoized(item)
      return(res$content)
    },
    #' @description
    #' Determine whether the store contains an item.
    #' @param item The item key.
    #' @return A boolean value.
    contains_item = function(item) {
      # use consolidated metadata if it exists
      if(!is.null(try_from_zmeta(item_to_key(item), self))) {
        return(TRUE)
      } else if(!is.null(self$get_consolidated_metadata()) &&
                basename(item_to_key(item)) %in%
                c(ARRAY_META_KEY, GROUP_META_KEY, ATTRS_KEY, ZARR_JSON)) {
        # consolidated metadata lists metadata files, not chunks
        return(FALSE)
      } else {
        res <- private$make_request_memoized(item)
        
        return(!is.null(res$status_code) && res$status_code == 200)        
      }

    },
    #' @description
    #' Fetches .zmetadata from the store evaluates its names
    #' @param path character path to list within, or `NA` for the store root.
    #' @return Character vector of unique member names, or `NULL` if
    #'   consolidated metadata is unavailable.
    listdir = function(path=NA) {

      if(!is.null(private$zmetadata)) {
        tryCatch({
          keys <- names(private$zmetadata$metadata)

          path <- normalize_storage_path(path)
          if(nchar(path) > 0) {
            prefix <- paste0(path, "/")
            keys <- keys[startsWith(keys, prefix)] |>
              substring(nchar(prefix) + 1)
          }

          # metadata files at this level are not members
          out <- keys |>
            stringr::str_subset("/") |>
            stringr::str_split("/") |>
            vapply(\(x) head(x, 1), "") |>
            unique()
        }, error = \(e) warning("\n\nError parsing .zmetadata:\n\n", e))
      } else {
        out <- NULL
        message("Consolidated metadata not found for this http store. Can't listdir")
      }

      return(out)

    },
    #' @description
    #' Get cache time of http requests.
    #' @return `numeric(1)`.
    get_cache_time_seconds = function() {
      return(private$cache_time_seconds)
    },
    #' @description
    #' Set cache time of http requests.
    #' @param seconds Number of seconds until cache is invalid -- 0 for no cache.
    #' @return `NULL` (called for side effects).
    set_cache_time_seconds = function(seconds) {
      private$cache_time_seconds <- seconds
      # We need to re-memoize.
      private$memoize_make_request()
    },
    #' @description
    #' Print a human-readable summary of the store.
    #' @description
    #' Return the store URL for zarrs dispatch.
    #' @return A character string.
    get_store_identifier = function() {
      private$url
    },
    #' @param ... Ignored.
    #' @return `self` (invisibly).
    print = function(...) {
      cat(paste0("<HttpStore> ", private$url, "\n"))
      invisible(self)
    }
  )
)

#' @title S3Store Class
#' @docType class
#' @description
#' Marks an `s3://` URL for the zarrs Rust backend. All I/O is delegated to
#' `object_store`, so this class requires the `s3` compiled feature
#' (r-universe tier).
#'
#' @details
#' `S3Store` is a dispatch marker, not a full store: it carries a URL and
#' implements no key-level I/O of its own. Reads go through
#' [zarrs_open_array_metadata()] and [zarrs_get_subset()], which take the
#' `s3://` URL directly. Calling `get_item()`, `contains_item()` or
#' `listdir()` on this object raises an error pointing at those functions and
#' at [HttpStore].
#'
#' The S3 client is configured with environment variables, read by
#' `object_store` when the store is first opened. These mirror the
#' `storage_options` that `fsspec` and `xarray` users pass in Python:
#'
#' \describe{
#'   \item{`AWS_ENDPOINT`}{Alternate endpoint, e.g. MinIO, Ceph, or an
#'     Open Storage Network pod. Equivalent to fsspec
#'     `client_kwargs = list(endpoint_url = ...)`.}
#'   \item{`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN`}{
#'     Credentials. When none are set, requests are unsigned, so public
#'     buckets work with no configuration (fsspec `anon = TRUE`).}
#'   \item{`AWS_REGION`}{Region. Often unnecessary for non-AWS endpoints.}
#'   \item{`AWS_ALLOW_HTTP`}{Set to `"true"` to permit plain-HTTP endpoints.}
#'   \item{`AWS_VIRTUAL_HOSTED_STYLE_REQUEST`}{Set to `"false"` for
#'     path-style addressing.}
#'   \item{`AWS_SKIP_SIGNATURE`}{Force anonymous (`"true"`) or signed
#'     (`"false"`) requests regardless of the credentials present.}
#' }
#'
#' Store handles are cached by URL on the Rust side, so changing any of these
#' variables has no effect on an already-open store until you call
#' [zarrs_close_store()].
#'
#' Writes to S3 are not supported.
#'
#' @format [R6::R6Class]
#' @family Store classes
#' @seealso [HttpStore] for reading an S3-compatible endpoint over plain
#'   HTTPS, which works on both distribution tiers.
#'   `vignette("remote-stores")` for worked examples.
#' @examples
#' \dontrun{
#' # Public bucket on an Open Storage Network pod (USGS gridMET).
#' Sys.setenv(AWS_ENDPOINT = "https://usgs.osn.mghpcc.org")
#'
#' url <- "s3://mdmf/gdp/gridMET.zarr"
#' zarrs_open_array_metadata(url, "lat")
#' zarrs_get_subset(url, "lat", list(c(0L, 5L)), NULL)
#' zarrs_close_store(url)
#' }
#' @rdname S3Store
#' @export
S3Store <- R6::R6Class("S3Store",
  inherit = Store,
  private = list(
    url = NULL,
    #' @keywords internal
    not_implemented = function(method) {
      stop(
        "S3Store$", method, "() is not implemented. S3Store marks a URL for ",
        "the zarrs backend; it has no key-level I/O of its own.\n",
        "  Read with zarrs_get_subset(\"", private$url, "\", ...), or open the ",
        "bucket's HTTPS endpoint with HttpStore.\n",
        "  See vignette(\"remote-stores\")."
      )
    }
  ),
  public = list(
    #' @description
    #' Create an `S3Store`.
    #' @param url Character. S3 URL (e.g., `"s3://bucket/prefix"`).
    initialize = function(url) {
      super$initialize()
      if (!grepl("^s3://", url)) {
        stop("S3Store requires an s3:// URL, got: ", url)
      }
      private$url <- url
      private$writeable <- FALSE
      private$erasable <- FALSE
      private$listable <- FALSE
    },
    #' @description
    #' Not implemented. Raises an error naming the supported read paths.
    #' @param key The item key.
    #' @return Never returns.
    get_item = function(key) {
      private$not_implemented("get_item")
    },
    #' @description
    #' Not implemented. Writes to S3 are not supported.
    #' @param key The item key.
    #' @param value The item value as a vector of type raw.
    #' @return Never returns.
    set_item = function(key, value) {
      private$not_implemented("set_item")
    },
    #' @description
    #' Not implemented. Raises an error naming the supported read paths.
    #' @param key The item key.
    #' @return Never returns.
    contains_item = function(key) {
      private$not_implemented("contains_item")
    },
    #' @description
    #' Not implemented. Raises an error naming the supported read paths.
    #' @param path character path.
    #' @return Never returns.
    listdir = function(path = NA) {
      private$not_implemented("listdir")
    },
    #' @description
    #' Return the S3 URL for zarrs dispatch.
    #' @return A character string.
    get_store_identifier = function() {
      private$url
    },
    #' @description
    #' Print a human-readable summary of the store.
    #' @param ... Ignored.
    #' @return `self` (invisibly).
    print = function(...) {
      cat(paste0("<S3Store> ", private$url, "\n"))
      invisible(self)
    }
  )
)

#' @title GcsStore Class
#' @docType class
#' @description
#' Marks a `gs://` URL for the zarrs Rust backend. All I/O is delegated to
#' `object_store`, so this class requires the `gcs` compiled feature
#' (r-universe tier).
#'
#' @details
#' `GcsStore` is a dispatch marker, not a full store: it carries a URL and
#' implements no key-level I/O of its own. Reads go through
#' [zarrs_open_array_metadata()] and [zarrs_get_subset()], which take the
#' `gs://` URL directly. Calling `get_item()`, `contains_item()` or
#' `listdir()` on this object raises an error pointing at those functions and
#' at [HttpStore].
#'
#' Configuration mirrors [S3Store], with `GOOGLE_` variables:
#'
#' \describe{
#'   \item{`GOOGLE_SKIP_SIGNATURE`}{Set to `"true"` for anonymous access to a
#'     public bucket. Unlike S3, GCS does not infer this from the absence of
#'     credentials — without it, a world-readable bucket still fails.}
#'   \item{`GOOGLE_APPLICATION_CREDENTIALS`, `GOOGLE_SERVICE_ACCOUNT`,
#'     `GOOGLE_SERVICE_ACCOUNT_KEY`}{Credentials. The GCE metadata server is
#'     used when none are set.}
#'   \item{`GOOGLE_BASE_URL`}{Alternate endpoint, e.g. a local
#'     `fake-gcs-server` instance.}
#' }
#'
#' Public GCS data is also reachable over HTTPS at
#' `https://storage.googleapis.com/bucket/path` using [HttpStore], which needs
#' no configuration and works on both distribution tiers.
#'
#' Store handles are cached by URL on the Rust side, so changing credentials
#' has no effect on an already-open store until you call [zarrs_close_store()].
#'
#' Writes to GCS are not supported.
#'
#' @format [R6::R6Class]
#' @family Store classes
#' @seealso [HttpStore] for public GCS data over HTTPS, which works on both
#'   distribution tiers. `vignette("remote-stores")` for worked examples.
#' @examples
#' \dontrun{
#' # Public bucket, no credentials. Requires the gcs feature.
#' Sys.setenv(GOOGLE_SKIP_SIGNATURE = "true")
#'
#' url <- "gs://pangeo-data/ECCO_basins.zarr"
#' zarrs_open_array_metadata(url, "basin_mask")
#' zarrs_close_store(url)
#'
#' # Public GCS data needs no credentials over HTTPS:
#' z <- zarr_open(HttpStore$new(
#'   "https://storage.googleapis.com/pangeo-data/ECCO_basins.zarr"
#' ))
#' }
#' @rdname GcsStore
#' @export
GcsStore <- R6::R6Class("GcsStore",
  inherit = Store,
  private = list(
    url = NULL,
    #' @keywords internal
    not_implemented = function(method) {
      stop(
        "GcsStore$", method, "() is not implemented. GcsStore marks a URL for ",
        "the zarrs backend; it has no key-level I/O of its own.\n",
        "  Read with zarrs_get_subset(\"", private$url, "\", ...), or open the ",
        "bucket's HTTPS endpoint with HttpStore.\n",
        "  See vignette(\"remote-stores\")."
      )
    }
  ),
  public = list(
    #' @description
    #' Create a `GcsStore`.
    #' @param url Character. GCS URL (e.g., `"gs://bucket/prefix"`).
    initialize = function(url) {
      super$initialize()
      if (!grepl("^gs://", url)) {
        stop("GcsStore requires a gs:// URL, got: ", url)
      }
      private$url <- url
      private$writeable <- FALSE
      private$erasable <- FALSE
      private$listable <- FALSE
    },
    #' @description
    #' Not implemented. Raises an error naming the supported read paths.
    #' @param key The item key.
    #' @return Never returns.
    get_item = function(key) {
      private$not_implemented("get_item")
    },
    #' @description
    #' Not implemented. Writes to GCS are not supported.
    #' @param key The item key.
    #' @param value The item value as a vector of type raw.
    #' @return Never returns.
    set_item = function(key, value) {
      private$not_implemented("set_item")
    },
    #' @description
    #' Not implemented. Raises an error naming the supported read paths.
    #' @param key The item key.
    #' @return Never returns.
    contains_item = function(key) {
      private$not_implemented("contains_item")
    },
    #' @description
    #' Not implemented. Raises an error naming the supported read paths.
    #' @param path character path.
    #' @return Never returns.
    listdir = function(path = NA) {
      private$not_implemented("listdir")
    },
    #' @description
    #' Return the GCS URL for zarrs dispatch.
    #' @return A character string.
    get_store_identifier = function() {
      private$url
    },
    #' @description
    #' Print a human-readable summary of the store.
    #' @param ... Ignored.
    #' @return `self` (invisibly).
    print = function(...) {
      cat(paste0("<GcsStore> ", private$url, "\n"))
      invisible(self)
    }
  )
)

#' @title IcechunkStore Class
#' @docType class
#' @description
#' Reads an [Icechunk](https://icechunk.io) repository at a branch, tag or
#' snapshot through the zarrs Rust backend. The store is read-only.
#'
#' @details
#' `IcechunkStore` needs the zarrs backend with the `icechunk` Cargo
#' feature. The r-universe binaries include it, and so does a source build
#' with rustc >= 1.95; the CRAN and WebR builds (pure R) do not. Check with
#' `"icechunk" %in% pizzarr_compiled_features()`. There is no pure-R
#' fallback, so on other installations `$new()` raises an error.
#'
#' Creating the store opens a read-only session. A branch is resolved to
#' its tip at that moment, and the store keeps reading that snapshot; create
#' a new store to see later commits. Array reads go through the zarrs fast
#' path; metadata and selections the fast path does not handle are read key
#' by key through the same session.
#'
#' `url` is a local path, or a `file://`, `s3://`, `gs://` or `https://`
#' URL. `storage_options` is a named list. All entries are optional, and an
#' entry that does not apply to the scheme of `url` is an error:
#'
#' \describe{
#'   \item{`anonymous`}{`TRUE` for unsigned requests to a public bucket
#'     (`s3://` and `gs://`).}
#'   \item{`region`, `endpoint_url`, `allow_http`}{S3 client settings.
#'     `endpoint_url` selects an S3-compatible service; `allow_http` allows
#'     an `http://` endpoint.}
#' }
#'
#' Unless `anonymous` is set, credentials come from the environment, as for
#' [S3Store] (`AWS_*` variables, profiles, instance metadata) and [GcsStore]
#' (`GOOGLE_*` variables).
#'
#' Virtual chunks are read only from the locations you authorize.
#' `virtual_chunk_containers` is a named list whose names are URL prefixes
#' ending in `/` (`"s3://bucket/data/"`, `"gs://bucket/"`, `"file:///data/"`
#' or `"https://host/path/"`) and whose values are option lists, as for
#' `storage_options`. Each prefix may appear once and must be a virtual chunk
#' container the repository declares; only `anonymous` applies to it, because
#' its store settings (endpoint, region) are saved in the repository.
#' Authorizing such a container sends your environment credentials (unless
#' `anonymous = TRUE`) to the endpoint the repository configures, so only
#' authorize containers of repositories you trust. Alternatively, an option
#' list with `name` points the repository's container of that name (which
#' resolves relative `vcc://name/...` references) at the prefix, with the
#' given options; the repository must have a container with that name.
#'
#' @format [R6::R6Class] inheriting from [Store]. Not cloneable: each store
#'   owns one session.
#' @family Store classes
#' @seealso `vignette("zarrs-backend")` for a worked example.
#' @examples
#' if ("icechunk" %in% pizzarr_compiled_features()) {
#'   # The repositories pizzarr's tests use.
#'   dir <- tempfile()
#'   zip <- system.file("extdata/fixtures/icechunk/icechunk.zip",
#'                      package = "pizzarr")
#'   utils::unzip(zip, exdir = dir)
#'   repo <- file.path(dir, "basic.icechunk")
#'
#'   store <- IcechunkStore$new(repo, tag = "v1")
#'   g <- zarr_open_group(store)
#'   g$get_item("version")$get_item("...")$data
#'
#'   # Read virtual chunks from virtual-source/, pointing the repository's
#'   # "fixtures" container there.
#'   chunk_dir <- normalizePath(file.path(dir, "virtual-source"),
#'                              winslash = "/")
#'   containers <- list(list(name = "fixtures"))
#'   names(containers) <- paste0("file:///", sub("^/", "", chunk_dir), "/")
#'   store <- IcechunkStore$new(
#'     file.path(dir, "virtual.icechunk"),
#'     virtual_chunk_containers = containers
#'   )
#'   zarr_open_array(store, path = "v")$get_item("...")$data
#' }
#' \dontrun{
#' # A public repository on S3.
#' store <- IcechunkStore$new(
#'   "s3://icechunk-public-data/v1/era5_weatherbench2",
#'   storage_options = list(region = "us-east-1", anonymous = TRUE)
#' )
#' zarr_open_group(store, path = "1x721x1440")
#' }
#' @rdname IcechunkStore
#' @export
IcechunkStore <- R6::R6Class("IcechunkStore",
  inherit = Store,
  cloneable = FALSE,
  private = list(
    url = NULL,
    ref = NULL,
    id = NULL,
    # The value contains_item() fetched, so a following get_item() of the
    # same key does not fetch it again.
    last = NULL,
    #' @keywords internal
    finalize = function() {
      if (!is.null(private$id)) zarrs_close_store(private$id)
    }
  ),
  public = list(
    #' @description
    #' Open a read-only session on an Icechunk repository.
    #' @param url (`character(1)`)\cr
    #'   Local path, or `file://`, `s3://`, `gs://` or `https://` URL of the
    #'   repository.
    #' @param branch,tag,snapshot (`character(1)`)\cr
    #'   The version to read: a branch, a tag or a snapshot id. Give at most
    #'   one; the default is `branch = "main"`.
    #' @param storage_options (`list()`)\cr
    #'   Named list of storage options. See Details.
    #' @param virtual_chunk_containers (`list()`)\cr
    #'   Named list mapping virtual chunk URL prefixes to option lists. See
    #'   Details.
    initialize = function(url, branch = NULL, tag = NULL, snapshot = NULL,
                          storage_options = list(),
                          virtual_chunk_containers = list()) {
      super$initialize()
      has_icechunk <- .pizzarr_env$zarrs_available &&
        "icechunk" %in% zarrs_compiled_features()
      if (!has_icechunk) {
        stop(
          "FeatureNotCompiled(icechunk): IcechunkStore needs the zarrs ",
          "backend with the 'icechunk' feature, which this installation ",
          "lacks.\n",
          "  Install pizzarr from r-universe (see pizzarr_upgrade()), or ",
          "build it from source with rustc >= 1.95;\n",
          "  see vignette(\"zarrs-backend\").",
          call. = FALSE
        )
      }
      ref <- Filter(Negate(is.null),
                    list(branch = branch, tag = tag, snapshot = snapshot))
      if (length(ref) > 1L) {
        stop("ValueError(give at most one of branch, tag or snapshot)",
             call. = FALSE)
      }
      if (length(ref) == 0L) ref <- list(branch = "main")
      check_single_string(url, "url")
      check_single_string(ref[[1L]], names(ref))
      prefixes <- names(virtual_chunk_containers)
      if (anyDuplicated(prefixes[nzchar(prefixes)])) {
        stop("ValueError(duplicate virtual_chunk_containers prefix: ",
             paste(unique(prefixes[duplicated(prefixes)]), collapse = ", "),
             ")", call. = FALSE)
      }
      containers <- lapply(virtual_chunk_containers, function(o) {
        if (length(o) == 0L) NULL else o  # encodes as {}, not []
      })
      private$url <- url
      private$ref <- ref
      private$writeable <- FALSE
      private$erasable <- FALSE
      private$id <- without_call(zarrs_icechunk_open(
        url, names(ref), ref[[1L]],
        icechunk_json(storage_options), icechunk_json(containers)
      ))
    },
    #' @description
    #' Get an item from the store.
    #' @param key (`character(1)`)\cr
    #'   The item key.
    #' @return The item data in a vector of type raw.
    get_item = function(key) {
      last <- private$last
      private$last <- NULL
      value <- if (!is.null(last) && identical(last$key, key)) {
        last$value
      } else {
        without_call(zarrs_get_key(private$id, key))
      }
      if (is.null(value)) stop("KeyError: ", key)
      value
    },
    #' @description
    #' Determine whether the store contains an item.
    #' @param key (`character(1)`)\cr
    #'   The item key.
    #' @return `TRUE` or `FALSE`.
    contains_item = function(key) {
      value <- without_call(zarrs_get_key(private$id, key))
      private$last <- list(key = key, value = value)
      !is.null(value)
    },
    #' @description
    #' Not supported: the store is read-only.
    #' @param key (`character(1)`)\cr
    #'   The item key.
    #' @param value (`raw()`)\cr
    #'   The item value.
    #' @return Never returns.
    set_item = function(key, value) {
      stop("ReadOnlyError(IcechunkStore)")
    },
    #' @description
    #' List the children of a path.
    #' @param path (`character(1)`)\cr
    #'   Path within the store, or `NA` for the root.
    #' @return Sorted character vector of child keys and prefixes.
    listdir = function(path = NA) {
      prefix <- if (is_na(path)) "" else normalize_storage_path(path)
      res <- without_call(zarrs_list_dir(private$id, prefix))
      entries <- sort(c(res$keys, res$prefixes))
      if (nzchar(prefix) && length(entries) == 0L) stop("KeyError: ", path)
      entries
    },
    #' @description
    #' Close the session. Reading from the store afterwards is an error.
    #' @return `NULL` (invisibly).
    close = function() {
      zarrs_close_store(private$id)
      invisible(NULL)
    },
    #' @description
    #' Return the identifier the zarrs backend knows the session by.
    #' @return A character string.
    get_store_identifier = function() {
      private$id
    },
    #' @description
    #' Print a human-readable summary of the store.
    #' @param ... Ignored.
    #' @return `self` (invisibly).
    print = function(...) {
      # Drop any query string: it can hold credentials.
      url <- sub("\\?.*$", "", private$url)
      cat(paste0("<IcechunkStore> ", url, " @ ", names(private$ref), " ",
                 private$ref[[1L]], "\n"))
      invisible(self)
    }
  )
)

# Re-raise an error from the zarrs backend without the internal call, so
# users see the message rather than e.g. `zarrs_icechunk_open(url, ...)`.
without_call <- function(expr) {
  tryCatch(expr, error = function(e) stop(conditionMessage(e), call. = FALSE))
}

check_single_string <- function(x, name) {
  if (!is.character(x) || length(x) != 1L || is.na(x)) {
    stop("TypeError(", name, " must be a single string)", call. = FALSE)
  }
}

# Encode IcechunkStore options as a JSON object for the zarrs backend.
icechunk_json <- function(x) {
  if (length(x) == 0L) return("{}")
  as.character(jsonlite::toJSON(x, auto_unbox = TRUE))
}
