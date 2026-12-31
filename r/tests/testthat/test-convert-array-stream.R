# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

test_that("convert array stream works", {
  stream0 <- basic_array_stream(list(), schema = na_struct(list(x = na_int32())))
  expect_identical(convert_array_stream(stream0), data.frame(x = integer()))

  stream1 <- basic_array_stream(list(data.frame(x = 1:5)))
  expect_identical(convert_array_stream(stream1), data.frame(x = 1:5))

  stream2 <- basic_array_stream(
    list(
      data.frame(x = 1:5),
      data.frame(x = 6:10)
    )
  )
  expect_identical(convert_array_stream(stream2), data.frame(x = 1:10))

  stream3 <- basic_array_stream(list(), schema = na_int32())
  expect_identical(convert_array_stream(stream3), integer())
})

test_that("convert array stream with explicit size works", {
  stream0 <- basic_array_stream(list(), schema = na_struct(list(x = na_int32())))
  expect_identical(
    convert_array_stream(stream0, size = 0),
    data.frame(x = integer())
  )

  stream1 <- basic_array_stream(list(data.frame(x = 1:5)))
  expect_identical(
    convert_array_stream(stream1, size = 5),
    data.frame(x = 1:5)
  )

  stream2 <- basic_array_stream(
    list(
      data.frame(x = 1:5),
      data.frame(x = 6:10)
    )
  )
  expect_identical(
    convert_array_stream(stream2, size = 10),
    data.frame(x = 1:10)
  )
})

test_that("convert array stream with functional ptype works", {
  skip_if_not_installed("tibble")

  tibble_or_bust <- function(array, ptype) {
    if (is.data.frame(ptype)) {
      ptype <- tibble::as_tibble(ptype)
      ptype[] <- Map(tibble_or_bust, list(NULL), ptype)
    }

    ptype
  }

  df_nested_df <- as.data.frame(
    tibble::tibble(a = 1L, b = "two", c = data.frame(a = 3))
  )
  stream_nested <- as_nanoarrow_array_stream(df_nested_df)
  expect_identical(
    convert_array_stream(stream_nested, tibble_or_bust),
    tibble::tibble(a = 1L, b = "two", c = tibble::tibble(a = 3))
  )
})

test_that("convert array stream works for nested data.frames", {
  skip_if_not_installed("tibble")

  tbl_nested_df <- tibble::tibble(a = 1L, b = "two", c = data.frame(a = 3))

  stream_nested <- as_nanoarrow_array_stream(tbl_nested_df)
  expect_identical(
    convert_array_stream(stream_nested, tbl_nested_df),
    tbl_nested_df
  )

  stream_nested <- as_nanoarrow_array_stream(tbl_nested_df)
  expect_identical(
    convert_array_stream(stream_nested, size = 1L),
    as.data.frame(tbl_nested_df)
  )

  stream_nested <- as_nanoarrow_array_stream(tbl_nested_df)
  expect_identical(
    convert_array_stream(stream_nested, tbl_nested_df, size = 1L),
    tbl_nested_df
  )
})

test_that("convert array stream works for struct-style vectors", {
  raw_posixlt <- as.data.frame(
    unclass(as.POSIXlt("2021-01-01", tz = "America/Halifax")),
    stringsAsFactors = FALSE
  )

  stream <- as_nanoarrow_array_stream(raw_posixlt)
  expect_identical(
    convert_array_stream(stream),
    raw_posixlt
  )

  stream <- as_nanoarrow_array_stream(raw_posixlt)
  expect_identical(
    convert_array_stream(stream, as.POSIXlt("2021-01-01", tz = "America/Halifax")),
    as.POSIXlt("2021-01-01", tz = "America/Halifax")
  )

  # Check with fixed size since this takes a different code path
  stream <- as_nanoarrow_array_stream(raw_posixlt)
  expect_identical(
    convert_array_stream(stream, size = 1L),
    raw_posixlt
  )

  stream <- as_nanoarrow_array_stream(raw_posixlt)
  expect_identical(
    convert_array_stream(
      stream,
      as.POSIXlt("2021-01-01", tz = "America/Halifax"),
      size = 1
    ),
    as.POSIXlt("2021-01-01", tz = "America/Halifax")
  )
})

test_that("convert array stream works for fixed_size_list_of() -> matrix()", {
  mat <- matrix(1:6, ncol = 2, byrow = TRUE)
  array <- as_nanoarrow_array(mat)
  stream <- basic_array_stream(list(array, array))
  expect_identical(
    convert_array_stream(stream, matrix(integer(), ncol = 2)),
    rbind(mat, mat)
  )

  # Check with non-default ptype
  stream <- basic_array_stream(list(array, array))
  expect_identical(
    convert_array_stream(stream, matrix(double(), ncol = 2)),
    rbind(
      matrix(as.double(1:6), ncol = 2, byrow = TRUE),
      matrix(as.double(1:6), ncol = 2, byrow = TRUE)
    )
  )
})

test_that("convert array stream works for empty fixed_size_list_of() -> matrix()", {
  stream <- basic_array_stream(list(), schema = na_fixed_size_list(na_int32(), 2))
  expect_identical(
    convert_array_stream(stream, matrix(integer(), ncol = 2)),
    matrix(integer(), ncol = 2)
  )
})

test_that("convert array stream works for nested fixed_size_list_of() -> matrix()", {
  df <- data.frame(x = 1:3)
  df$mat <- matrix(1:6, ncol = 2, byrow = TRUE)

  expected <- df[c(1:3, 1:3),]
  row.names(expected) <- 1:6

  array <- as_nanoarrow_array(df)
  stream <- basic_array_stream(list(array, array))
  expect_identical(
    convert_array_stream(stream, df[integer(0),]),
    expected
  )
})

test_that("convert array stream works for fixed_size_list_of() with non-zero offsets -> matrix() ", {
  mat <- matrix(1:6, ncol = 2, byrow = TRUE)

  # Non-zero parent offset
  array <- as_nanoarrow_array(mat)
  array <- nanoarrow_array_modify(array, list(offset = 1, length = 2))
  stream <- basic_array_stream(list(array, array))
  expect_identical(
    convert_array_stream(stream, matrix(integer(), ncol = 2)),
    rbind(mat[2:3, ], mat[2:3, ])
  )


  # Non-zero child offset
  array <- as_nanoarrow_array(mat)
  array <- nanoarrow_array_modify(
    array,
    list(
      length = 2,
      children = list(
        nanoarrow_array_modify(array$children[[1]], list(offset = 2, length = 4))
      )
    )
  )
  stream <- basic_array_stream(list(array, array))
  expect_identical(
    convert_array_stream(stream, matrix(integer(), ncol = 2)),
    rbind(mat[2:3, ], mat[2:3, ])
  )

  # Non-zero child offset and non-zero parent offset
  array <- nanoarrow_array_modify(
    array,
    list(
      offset = 1,
      length = 1,
      children = list(
        nanoarrow_array_modify(array$children[[1]], list(offset = 2, length = 4))
      )
    )
  )
  stream <- basic_array_stream(list(array, array))
  expect_identical(
    convert_array_stream(stream, matrix(integer(), ncol = 2)),
    rbind(mat[3, ], mat[3, ])
  )
})

test_that("convert array stream works for fixed_size_list_of() with parent nulls -> matrix()", {
  mat <- matrix(1:6, ncol = 2, byrow = TRUE)
  array <- as_nanoarrow_array(mat)
  array <- nanoarrow_array_modify(
    array,
    list(
      null_count = 1,
      buffers = list(
        as_nanoarrow_array(c(TRUE, TRUE, FALSE))$buffers[[2]]
      )
    )
  )

  stream <- basic_array_stream(list(array, array))
  expect_identical(
    convert_array_stream(stream, matrix(integer(), ncol = 2)),
    rbind(mat[c(1, 2, NA), ], mat[c(1, 2, NA), ])
  )
})

test_that("complex nested struct/map combination can be read", {
  skip_if_not_installed("arrow")
  skip_if_not_installed("vctrs")

  complex_map_file <- system.file("test-data/complex-map.arrows", package = "nanoarrow")
  df_from_arrow <- as.data.frame(arrow::read_ipc_stream(complex_map_file))
  df_from_nanoarrow <- as.data.frame(read_nanoarrow(complex_map_file))

  expect_identical(
    df_from_nanoarrow$idx,
    as.double(df_from_arrow$idx)
  )

  expect_identical(
    df_from_nanoarrow$names$primary,
    df_from_arrow$names$primary
  )

  expect_identical(
    df_from_nanoarrow$names$common[[3000]],
    as.data.frame(df_from_arrow$names$common[[3000]])
  )

  expect_identical(
    lengths(df_from_nanoarrow$names$rules),
    lengths(df_from_arrow$names$rules)
  )

  expect_identical(
    df_from_nanoarrow$names$rules[[4238]][c("variant", "language", "value")],
    as.data.frame(df_from_arrow$names$rules[[4238]][c("variant", "language", "value")])
  )
})

test_that("convert array stream respects the value of n", {
  batches <- list(
    data.frame(x = 1:5),
    data.frame(x = 6:10),
    data.frame(x = 11:15)
  )

  stream3 <- basic_array_stream(batches)
  expect_identical(
    convert_array_stream(stream3, n = 0),
    data.frame(x = integer())
  )

  stream3 <- basic_array_stream(batches)
  expect_identical(
    convert_array_stream(stream3, n = 1),
    data.frame(x = 1:5)
  )

  stream3 <- basic_array_stream(batches)
  expect_identical(
    convert_array_stream(stream3, n = 2),
    data.frame(x = 1:10)
  )
})

test_that("fixed-size convert array stream respects the value of n", {
  batches <- list(
    data.frame(x = 1:5),
    data.frame(x = 6:10),
    data.frame(x = 11:15)
  )

  stream3 <- basic_array_stream(batches)
  expect_identical(
    convert_array_stream(stream3, n = 0, size = 0),
    data.frame(x = integer())
  )

  stream3 <- basic_array_stream(batches)
  expect_identical(
    convert_array_stream(stream3, n = 1, size = 5),
    data.frame(x = 1:5)
  )

  stream3 <- basic_array_stream(batches)
  expect_identical(
    convert_array_stream(stream3, n = 2, size = 10),
    data.frame(x = 1:10)
  )
})

test_that("fixed-size stream conversion errors when the output has insufficient size", {
  stream <- as_nanoarrow_array_stream(data.frame(x = 1:100))
  expect_error(
    convert_array_stream(stream, size = 2),
    "Expected to materialize 100 values in batch 1 but materialized 2"
  )
})

test_that("convert array stream works for dictionaries of structs of dictionaries", {
  skip_if_not_installed("arrow")
  skip_if_not_installed("tibble")

  # Create a record batch with a dictionary inside a struct. Use tibble
  # for slightly easier nested data frame construction.
  df <- tibble::tibble(
    idx = 1:26,
    letter = letters,
    nested = data.frame(idx2 = 1:26, LETTER = LETTERS)
  )

  schema <- arrow::schema(
    idx = arrow::int32(),
    letter = arrow::utf8(),
    nested = arrow::struct(
      idx2 = arrow::int32(),
      LETTER = arrow::dictionary(
        index_type = arrow::int32(),
        value_type = arrow::large_utf8()
      )
    )
  )

  batch <- arrow::record_batch(df)$cast(schema)

  # Modify the batch so that the inner struct is the values member of a dict
  na_batch <- as_nanoarrow_array(batch)
  na_batch$children$nested <- nanoarrow_array_modify(
    nanoarrow_array_init(
      as_nanoarrow_schema(
        arrow::dictionary(
          index_type = arrow::int32(),
          value_type = arrow::struct(
            idx2 = arrow::int32(),
            LETTER = arrow::dictionary(
              index_type = arrow::int8(),
              value_type = arrow::large_utf8()
            )
          )
        )
      )
    ),
    list(
      length = 26,
      null_count = 0,
      buffers = list(
        NULL,
        0:25
      ),
      dictionary = na_batch$children$nested
    ),
  )

  # Split into multiple batches (first 13 rows and last 13 rows)
  batch_with_nested_dictionary <- arrow::as_record_batch(na_batch)
  batch1 <- batch_with_nested_dictionary$Take(0:12)
  batch2 <- batch_with_nested_dictionary$Take(13:25)

  # Create a stream with multiple batches
  stream <- basic_array_stream(
    list(
      as_nanoarrow_array(batch1),
      as_nanoarrow_array(batch2)
    )
  )

  # Ensure the stream converts back to the original
  expect_identical(
    convert_array_stream(stream),
    as.data.frame(df)
  )

  # Also test with reversed batches
  reversed_batch1 <- batch_with_nested_dictionary$Take(12:0)
  reversed_batch2 <- batch_with_nested_dictionary$Take(25:13)

  reversed_stream <- basic_array_stream(
    list(
      as_nanoarrow_array(reversed_batch1),
      as_nanoarrow_array(reversed_batch2)
    )
  )

  expected_reversed <- rbind(
    as.data.frame(df[13:1, ]),
    as.data.frame(df[26:14, ])
  )
  row.names(expected_reversed) <- 1:26

  expect_identical(
    convert_array_stream(reversed_stream),
    expected_reversed
  )
})

test_that("convert array stream combines chunks with vctrs::vec_c()", {
  skip_if_not_installed("vctrs")

  # Like classes for spatial data: the coordinate reference system is that of the
  # data, and the range depends on all elements
  new_points <- function(x = double(), crs = NA) {
    range <- if (length(x) > 0) range(x) else c(NA_real_, NA_real_)
    structure(x, crs = crs, range = range, class = "some_points")
  }
  s3_register(
    "nanoarrow::convert_array",
    "some_points",
    function(array, to, ...) new_points(convert_array(array, double()), "EPSG:4326")
  )
  s3_register(
    "vctrs::vec_restore",
    "some_points",
    function(x, to, ...) new_points(as.double(x), attr(to, "crs"))
  )
  s3_register(
    "vctrs::vec_ptype2",
    "some_points.some_points",
    function(x, y, ...) {
      if (!identical(attr(x, "crs"), attr(y, "crs"))) {
        stop("CRS mismatch")
      }
      new_points(crs = attr(x, "crs"))
    }
  )
  s3_register(
    "vctrs::vec_cast",
    "some_points.some_points",
    function(x, to, ...) x
  )
  loadNamespace("vctrs")

  convert <- function(chunks, to = new_points(), ...) {
    stream <- basic_array_stream(chunks, schema = na_double())
    convert_array_stream(stream, to, ...)
  }
  expected <- new_points(c(3, 1, 2), "EPSG:4326")

  # `to` is only used if there are no elements
  expect_identical(convert(list()), new_points())
  expect_identical(convert(list(double(), double())), new_points())
  expect_identical(convert(list(), new_points(1, "a")), new_points(crs = "a"))

  expect_identical(convert(list(c(3, 1, 2))), expected)
  expect_identical(convert(list(c(3, 1, 2)), size = 3), expected)

  expect_identical(convert(list(c(3, 1), double(), 2)), expected)
  expect_identical(convert(list(c(3, 1), 2), size = 3), expected)
  expect_identical(convert(list(3, 1, 2, 4), n = 3), expected)
  expect_error(convert(list(c(3, 1), 2), size = 4), "Expected result of size 4 but got")
  expect_error(convert(list(), size = 1), "Expected result of size 1 but got")

  # Columns of a data.frame
  new_df <- function(x) {
    df <- data.frame(a = as.character(x))
    df$b <- x
    df$c <- data.frame(d = as.double(x))
    df$c$e <- x
    df
  }
  ptype <- new_df(new_points())
  stream <- basic_array_stream(list(new_df(c(3, 1)), new_df(2)))
  expect_identical(convert_array_stream(stream, ptype), new_df(expected))

  stream <- basic_array_stream(list(new_df(c(3, 1, 2))))
  result <- convert_array_stream(stream, ptype)
  expect_true(is_nanoarrow_altrep(result$a))
  expect_identical(result, new_df(expected))

  # The elements of a list are copied to match its ptype
  array <- as_nanoarrow_array(vctrs::list_of(c(3, 1, 2), NULL, 1))
  ptype <- vctrs::list_of(.ptype = new_points(crs = "a"))
  result <- convert_array_stream(basic_array_stream(list(array, array)), ptype)
  expect_identical(attr(result, "ptype"), new_points(crs = "a"))
  expect_identical(as.double(result[[4]]), c(3, 1, 2))
  expect_identical(attr(result[[4]], "crs"), "a")

  # The values of unions and of dictionaries of structs are copied
  union <- nanoarrow_array_modify(
    nanoarrow_array_init(na_sparse_union(list(a = na_int32(), b = na_double()))),
    list(
      length = 3L,
      null_count = 0L,
      buffers = list(as.raw(c(1, 0, 1))),
      children = list(1:3, c(3, 1, 2))
    )
  )
  ptype <- data.frame(a = integer())
  ptype$b <- new_points(crs = "a")
  result <- convert_array_stream(basic_array_stream(list(union, union)), ptype)
  expect_identical(result$a, c(NA, 2L, NA, NA, 2L, NA))
  expect_identical(as.double(result$b), c(3, NA, 2, 3, NA, 2))
  expect_identical(attr(result$b, "crs"), "a")

  dictionary <- data.frame(a = 1:2, b = c(3, 1))
  array <- nanoarrow_array_modify(
    nanoarrow_array_init(
      na_dictionary(infer_nanoarrow_schema(dictionary), na_int32())
    ),
    list(
      length = 3L,
      null_count = 0L,
      buffers = list(NULL, c(1L, 0L, 1L)),
      dictionary = dictionary
    )
  )
  result <- convert_array_stream(basic_array_stream(list(array, array)), ptype)
  expect_identical(as.double(result$b), c(1, 3, 1, 1, 3, 1))
  expect_identical(attr(result$b, "crs"), "a")

  # The same for a struct with an extension type, also if the ptype has rows
  register_nanoarrow_extension(
    "some_struct_ext",
    nanoarrow_extension_spec(subclass = "some_struct_ext_cls")
  )
  on.exit(unregister_nanoarrow_extension("some_struct_ext"))
  s3_register(
    "nanoarrow::convert_array_extension",
    "some_struct_ext_cls",
    function(extension_spec, array, to, ...) dictionary
  )
  array <- as_nanoarrow_array(dictionary)
  nanoarrow_array_set_schema(
    array,
    na_extension(infer_nanoarrow_schema(array), "some_struct_ext")
  )
  ptype <- data.frame(a = 1L)
  ptype$b <- new_points(1, crs = "a")
  result <- convert_array_stream(basic_array_stream(list(array, array)), ptype)
  expect_identical(as.double(result$b), c(3, 1, 3, 1))
  expect_identical(attr(result$b, "crs"), "a")
})

test_that("convert array stream uses a single chunk as-is", {
  skip_if_not_installed("vctrs")

  s3_register(
    "nanoarrow::convert_array",
    "some_single_class",
    function(array, to, ...) {
      structure(convert_array(array, double()), class = "some_single_class", a = 1)
    }
  )
  s3_register(
    "vctrs::vec_restore",
    "some_single_class",
    function(x, to, ...) stop("vec_restore() must not be called")
  )
  loadNamespace("vctrs")

  ptype <- structure(double(), class = "some_single_class")
  stream <- basic_array_stream(list(c(1, 2)))
  expect_identical(
    convert_array_stream(stream, ptype, size = 2),
    structure(c(1, 2), class = "some_single_class", a = 1)
  )
})

test_that("convert array stream keeps chunks of nanoarrow_vctr subclasses", {
  skip_if_not_installed("vctrs")
  s3_register("vctrs::vec_restore", "some_vctr_subclass", function(x, to, ...) x)
  loadNamespace("vctrs")

  ptype <- nanoarrow_vctr(na_string(), subclass = "some_vctr_subclass")
  stream <- basic_array_stream(list(c("a", "b"), "c"))
  result <- convert_array_stream(stream, ptype)
  expect_s3_class(result, "some_vctr_subclass")
  expect_length(attr(result, "chunks"), 2)
  expect_identical(convert_array_stream(as_nanoarrow_array_stream(result)), c("a", "b", "c"))
})

test_that("convert array stream passes on errors when combining chunks", {
  skip_if_not_installed("vctrs")

  # The method for convert_array() is an attribute of the prototype
  s3_register(
    "nanoarrow::convert_array",
    "some_vctrs_class",
    function(array, to, ...) attr(to, "convert")(convert_array(array, double()))
  )
  s3_register("vctrs::vec_restore", "some_vctrs_class", function(x, to, ...) {
    attributes(x) <- attributes(to)
    x
  })
  loadNamespace("vctrs")

  convert <- function(convert) {
    ptype <- data.frame(a = double())
    ptype$a <- structure(double(), class = "some_vctrs_class", convert = convert)
    stream <- basic_array_stream(list(data.frame(a = c(1, 2)), data.frame(a = 3)))
    convert_array_stream(stream, ptype)
  }

  # Chunks with different attributes
  expect_error(
    convert(function(x) structure(x, class = "some_vctrs_class", first = x[1])),
    "Can't combine `a[[1]]`",
    fixed = TRUE
  )
  expect_error(convert(as.integer), "Unexpected type or length")
  expect_error(convert(function(x) x[1][-1]), "Unexpected type or length")
})

test_that("convert array stream copies chunks if vctrs is not loaded", {
  skip_on_cran()
  skip_if_not_installed("vctrs")
  # The new process needs an installed version, not one from pkgload::load_all()
  path <- getNamespaceInfo("nanoarrow", "path")
  skip_if_not(file.exists(file.path(path, "Meta", "package.rds")))

  code <- bquote({
    .libPaths(.(unique(c(dirname(path), .libPaths()))))
    register <- function(generic, method, package) {
      registerS3method(generic, "some_class", method, envir = asNamespace(package))
    }
    new <- function(x, text) structure(x, text = text, class = "some_class")
    register(
      "convert_array",
      function(array, to, ...) {
        x <- nanoarrow::convert_array(array, double())
        new(x, as.character(x))
      },
      "nanoarrow"
    )
    convert <- function() {
      stream <- nanoarrow::basic_array_stream(list(c(1, 2), 3))
      result <- nanoarrow::convert_array_stream(stream, new(double(), character()))
      paste(attr(result, "text"), collapse = " ")
    }

    cat("not loaded:", convert(), isNamespaceLoaded("vctrs"), "\n")
    register(
      "vec_proxy",
      function(x, ...) vctrs::data_frame(x = as.double(x), text = attr(x, "text")),
      "vctrs"
    )
    cat("loaded, no method:", convert(), isNamespaceLoaded("vctrs"), "\n")
    register("vec_restore", function(x, to, ...) new(x$x, x$text), "vctrs")
    cat("loaded:", convert(), isNamespaceLoaded("vctrs"), "\n")
  })
  script <- tempfile(fileext = ".R")
  on.exit(unlink(script))
  writeLines(deparse(code), script)

  output <- system2(
    file.path(R.home("bin"), "Rscript"),
    c("--vanilla", shQuote(script)),
    stdout = TRUE
  )
  expect_identical(
    trimws(output),
    c(
      "not loaded:  FALSE",
      "loaded, no method:  TRUE",
      "loaded: 1 2 3 TRUE"
    )
  )
})

test_that("convert array stream copies chunks of classes without vec_restore()", {
  skip_if_not_installed("vctrs")
  loadNamespace("vctrs")

  expect_copied <- function(class) {
    s3_register("nanoarrow::convert_array", class[1], function(array, to, ...) {
      x <- convert_array(array, double())
      structure(x, text = as.character(x), class = class)
    })

    ptype <- structure(double(), text = "ptype", class = class)
    expect_identical(
      convert_array_stream(basic_array_stream(list(c(1, 2), 3)), ptype),
      structure(c(1, 2, 3), text = "ptype", class = class)
    )
  }

  expect_copied("some_class_without_methods")
  expect_copied(c("some_vctr_without_methods", "vctrs_vctr"))

  s3_register(
    "base::c",
    "some_class_with_c",
    function(...) stop("c() must not be called")
  )
  expect_copied("some_class_with_c")
})

test_that("has_vec_restore() finds methods in the same order as vctrs", {
  skip_if_not_installed("vctrs")
  loadNamespace("vctrs")

  expect_false(has_vec_restore(vctrs::new_vctr(1)))
  expect_false(has_vec_restore(I(1)))

  ptype <- structure(double(), class = c("some_class", "some_global_class"))
  expect_false(has_vec_restore(ptype))

  method <- "vec_restore.some_global_class"
  assign(method, function(x, to, ...) x, envir = globalenv())
  on.exit(rm(list = method, envir = globalenv()))
  expect_true(has_vec_restore(ptype))

  class(ptype) <- c("vctrs_vctr", "some_global_class")
  expect_false(has_vec_restore(ptype))
})
