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

test_that("convert array stream combines chunks of classes that implement vctrs", {
  skip_if_not_installed("vctrs")

  # A class with an attribute that has one item for each element
  new_text_number <- function(text = character()) {
    structure(as.double(text), text = text, class = "text_number")
  }
  convert_array.text_number <- function(array, to, ...) {
    new_text_number(convert_array(array, character()))
  }
  vec_proxy.text_number <- function(x, ...) {
    vctrs::data_frame(text = attr(x, "text"))
  }
  vec_restore.text_number <- function(x, to, ...) {
    new_text_number(x$text)
  }
  s3_register(
    "nanoarrow::convert_array",
    "text_number",
    convert_array.text_number
  )
  s3_register("vctrs::vec_proxy", "text_number", vec_proxy.text_number)
  s3_register("vctrs::vec_restore", "text_number", vec_restore.text_number)
  loadNamespace("vctrs")

  ptype <- new_text_number()
  convert <- function(chunks, ...) {
    stream <- basic_array_stream(chunks, schema = na_string())
    convert_array_stream(stream, ptype, ...)
  }

  expect_identical(convert(list()), ptype)
  expect_identical(convert(list(), size = 0), ptype)
  expect_identical(convert(list(character(), character())), ptype)

  expect_identical(convert(list("1.50")), new_text_number("1.50"))
  expect_identical(convert(list("1.50"), size = 1), new_text_number("1.50"))

  chunks <- list(c("1.50", NA), character(), "3.0", c("4", "5.000"))
  expected <- new_text_number(c("1.50", NA, "3.0", "4", "5.000"))
  expect_identical(convert(chunks), expected)
  expect_identical(convert(chunks, size = 5), expected)
  expected <- new_text_number(c("1.50", NA, "3.0"))
  expect_identical(convert(chunks, n = 3), expected)
  expect_identical(convert(chunks, size = 3, n = 3), expected)

  expect_error(convert(chunks, size = 6), "Expected result of size 6 but got")
  expect_error(convert(chunks, size = 4), "Expected to materialize 2 values")

  # Columns of a data.frame
  new_df <- function(x) {
    df <- data.frame(a = seq_along(x))
    df$b <- x
    df$c <- data.frame(d = seq_along(x))
    df$c$e <- x
    df
  }
  stream <- basic_array_stream(
    list(new_df(c("1.50", "2")), new_df(character()), new_df("3.0"))
  )
  expected <- new_df(new_text_number(c("1.50", "2", "3.0")))
  expected$a <- expected$c$d <- c(1L, 2L, 1L)
  expect_identical(convert_array_stream(stream, new_df(ptype)), expected)

  stream <- basic_array_stream(list(), schema = infer_nanoarrow_schema(new_df("")))
  expect_identical(convert_array_stream(stream, new_df(ptype)), new_df(ptype))

  # Elements of a list
  list_ptype <- vctrs::list_of(.ptype = ptype)
  chunk1 <- vctrs::list_of(c("1.50", "2"), NULL, character(), .ptype = character())
  chunk2 <- vctrs::list_of("3.0", .ptype = character())
  expected <- vctrs::new_list_of(
    list(new_text_number(c("1.50", "2")), NULL, ptype, new_text_number("3.0")),
    ptype = ptype
  )
  expect_identical(
    convert_array(as_nanoarrow_array(chunk1), list_ptype),
    expected[1:3]
  )
  stream <- basic_array_stream(list(chunk1, chunk2))
  expect_identical(convert_array_stream(stream, list_ptype), expected)

  # Columns of a data.frame in a list
  item <- as_nanoarrow_array(new_df(c("1.50", "2", "3.0")))
  chunk <- nanoarrow_array_modify(
    nanoarrow_array_init(na_list(infer_nanoarrow_schema(item))),
    list(
      length = 2L,
      null_count = 0L,
      buffers = list(NULL, c(0L, 2L, 3L)),
      children = list(item)
    )
  )
  stream <- basic_array_stream(list(chunk, chunk))
  result <- convert_array_stream(stream, vctrs::list_of(.ptype = new_df(ptype)))
  expect_identical(result[[1]], new_df(new_text_number(c("1.50", "2"))))
  expect_identical(result[[4]]$b, new_text_number("3.0"))
  expect_identical(result[[4]]$c$e, new_text_number("3.0"))

  # Children of a union
  ptype <- data.frame(int = integer())
  ptype$chr <- new_text_number()
  new_union <- function(int, chr) {
    type_ids <- as.raw(ifelse(is.na(chr), 0L, 1L))
    nanoarrow_array_modify(
      nanoarrow_array_init(
        na_sparse_union(list(int = na_int32(), chr = na_string()))
      ),
      list(
        length = length(int),
        null_count = 0L,
        buffers = list(type_ids),
        children = list(int, chr)
      )
    )
  }
  union_int <- new_union(1:2, c(NA_character_, NA_character_))
  union_chr <- new_union(c(NA, NA), c("1.50", "2"))
  union_mixed <- new_union(c(NA, 1L, 2L, NA, 3L), c("3.0", NA, NA, "4.00", NA))

  result <- convert_array(union_chr, ptype)
  expect_identical(result$chr, new_text_number(c("1.50", "2")))

  result <- convert_array(union_int, ptype)
  expect_identical(result$int, 1:2)
  expect_identical(result$chr, new_text_number(c(NA_character_, NA_character_)))

  stream <- basic_array_stream(list(union_int, union_chr, union_mixed))
  result <- convert_array_stream(stream, ptype)
  expect_identical(result$int, c(1:2, NA, NA, NA, 1:2, NA, 3L))
  expect_identical(
    result$chr,
    new_text_number(c(NA, NA, "1.50", "2", "3.0", NA, NA, "4.00", NA))
  )

  union_dense <- nanoarrow_array_modify(
    nanoarrow_array_init(
      na_dense_union(list(int = na_int32(), chr = na_string()))
    ),
    list(
      length = 6L,
      null_count = 0L,
      buffers = list(as.raw(c(1, 1, 0, 1, 0, 0)), c(0L, 1L, 0L, 3L, 1L, 2L)),
      children = list(1:3, c("3.0", "4.00", "unused", "5"))
    )
  )
  stream <- basic_array_stream(list(union_dense, union_dense))
  result <- convert_array_stream(stream, ptype)
  expect_identical(result$int, rep(c(NA, NA, 1L, NA, 2L, 3L), 2))
  expect_identical(
    result$chr,
    new_text_number(rep(c("3.0", "4.00", NA, "5", NA, NA), 2))
  )

  # Elements of a list with differing numbers of missing values
  union_list <- nanoarrow_array_modify(
    nanoarrow_array_init(na_list(infer_nanoarrow_schema(union_mixed))),
    list(
      length = 3L,
      null_count = 0L,
      buffers = list(NULL, c(0L, 1L, 3L, 5L)),
      children = list(union_mixed)
    )
  )
  result <- convert_array(union_list, vctrs::list_of(.ptype = ptype))
  expect_identical(result[[1]]$chr, new_text_number("3.0"))
  expect_identical(result[[2]]$chr, new_text_number(c(NA_character_, NA_character_)))
  expect_identical(result[[3]]$chr, new_text_number(c("4.00", NA)))

  # A dictionary of structs is converted as a whole
  dictionary <- data.frame(int = 1:2, chr = c("1.50", "2"))
  dictionary_array <- nanoarrow_array_modify(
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
  result <- convert_array(dictionary_array, ptype)
  expect_identical(result$int, c(2L, 1L, 2L))
  expect_identical(result$chr, new_text_number(c("2", "1.50", "2")))

  stream <- basic_array_stream(list(dictionary_array, dictionary_array))
  result <- convert_array_stream(stream, ptype)
  expect_identical(
    result$chr,
    new_text_number(c("2", "1.50", "2", "2", "1.50", "2"))
  )
})

test_that("convert array stream checks chunks of classes that implement vctrs", {
  skip_if_not_installed("vctrs")

  # The attributes of the prototype hold the functions
  convert_array.some_vctrs_class <- function(array, to, ...) {
    attr(to, "convert")(convert_array(array, double()), to)
  }
  vec_restore.some_vctrs_class <- function(x, to, ...) {
    attr(to, "restore")(x, to)
  }
  s3_register(
    "nanoarrow::convert_array",
    "some_vctrs_class",
    convert_array.some_vctrs_class
  )
  s3_register(
    "vctrs::vec_restore",
    "some_vctrs_class",
    vec_restore.some_vctrs_class
  )
  loadNamespace("vctrs")

  set_attributes <- function(x, to) {
    attributes(x) <- attributes(to)
    x
  }
  convert <- function(convert = set_attributes, restore = set_attributes) {
    ptype <- structure(
      double(),
      class = "some_vctrs_class",
      convert = convert,
      restore = restore
    )
    convert_array_stream(basic_array_stream(list(c(1, 2), 3)), ptype)
  }

  result <- convert()
  expect_s3_class(result, "some_vctrs_class")
  expect_identical(as.double(result), c(1, 2, 3))

  expect_error(convert(function(x, to) as.integer(x)), "Unexpected type")
  expect_error(convert(function(x, to) 1), "of size 2 but got size 1")
  expect_error(convert(function(x, to) x), "Can't convert")
  expect_error(
    convert(restore = function(x, to) set_attributes(x[0], to)),
    "of size 3 but got size 0"
  )
})

test_that("convert array stream casts chunks of classes that implement vctrs", {
  skip_if_not_installed("vctrs")

  # The unit is always that of the data
  new_length <- function(x = double(), unit = "m") {
    structure(x, unit = unit, class = "some_length")
  }
  s3_register(
    "nanoarrow::convert_array",
    "some_length",
    function(array, to, ...) new_length(convert_array(array, double()), "cm")
  )
  s3_register(
    "vctrs::vec_restore",
    "some_length",
    function(x, to, ...) new_length(as.double(x), attr(to, "unit"))
  )
  loadNamespace("vctrs")

  new_df <- function(x) {
    df <- data.frame(a = seq_along(x))
    df$b <- x
    df
  }

  # The result must not depend on the number of chunks
  convert_all <- function(to) {
    one <- basic_array_stream(list(c(1, 2)))
    one_size <- basic_array_stream(list(c(1, 2)))
    two <- basic_array_stream(list(1, 2))
    df_one <- basic_array_stream(list(new_df(c(1, 2))))
    df_two <- basic_array_stream(list(new_df(1), new_df(2)))
    list_array <- as_nanoarrow_array(vctrs::list_of(c(1, 2)))
    list(
      function() convert_array_stream(one, to),
      function() convert_array_stream(one_size, to, size = 2),
      function() convert_array_stream(two, to),
      function() convert_array_stream(df_one, new_df(to))$b,
      function() convert_array_stream(df_two, new_df(to))$b,
      function() convert_array(list_array, vctrs::list_of(.ptype = to))[[1]]
    )
  }

  for (convert in convert_all(new_length(unit = "cm"))) {
    expect_identical(convert(), new_length(c(1, 2), "cm"))
  }

  for (convert in convert_all(new_length(unit = "m"))) {
    expect_error(convert(), "to the class of `to` <some_length>.*same metadata")
  }
  stream <- basic_array_stream(list(new_df(1), new_df(2)))
  expect_error(convert_array_stream(stream, new_df(new_length())), "convert `b` to")

  # A single array is not cast
  array <- as_nanoarrow_array(1)
  expect_identical(convert_array(array, new_length()), new_length(1, "cm"))

  s3_register("vctrs::vec_cast", "some_length.some_length", function(x, to, ...) {
    if (attr(x, "unit") == "cm" && attr(to, "unit") == "m") {
      new_length(as.double(x) / 100)
    } else {
      x
    }
  })
  for (convert in convert_all(new_length(unit = "m"))) {
    expect_equal(convert(), new_length(c(0.01, 0.02)))
  }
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

test_that("convert array stream copies chunks of classes that don't implement vctrs", {
  skip_if_not_installed("vctrs")
  loadNamespace("vctrs")

  # Uses the attributes of the prototype for the values of all chunks
  expect_copied <- function(class) {
    convert_array_method <- function(array, to, ...) {
      x <- convert_array(array, double())
      structure(x, text = as.character(x), class = class)
    }
    s3_register("nanoarrow::convert_array", class[1], convert_array_method)

    ptype <- structure(double(), text = "ptype", class = class)
    expect_false(implements_vctrs(ptype))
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

  s3_register(
    "vctrs::vec_proxy",
    "some_class_with_proxy",
    function(x, ...) stop("vec_proxy() must not be called")
  )
  expect_copied("some_class_with_proxy")
})

test_that("implements_vctrs() finds methods for vec_restore()", {
  skip_if_not_installed("vctrs")
  loadNamespace("vctrs")

  expect_false(implements_vctrs(1))
  expect_false(implements_vctrs(factor("a")))
  expect_false(implements_vctrs(Sys.Date()))
  expect_false(implements_vctrs(vctrs::new_vctr(1)))
  expect_false(implements_vctrs(vctrs::list_of(1)))
  expect_false(implements_vctrs(I(1)))

  # Global environment
  ptype <- structure(double(), class = c("some_class", "some_global_class"))
  df <- data.frame(a = 1:2)
  df$b <- data.frame(c = 1:2)
  df$b$c <- structure(c(1, 2), class = class(ptype))
  expect_false(implements_vctrs(ptype))
  expect_false(implements_vctrs(df))

  method <- "vec_restore.some_global_class"
  assign(method, function(x, to, ...) x, envir = globalenv())
  on.exit(rm(list = method, envir = globalenv()))
  expect_true(implements_vctrs(ptype))
  expect_true(implements_vctrs(df))

  # The first method counts, as in vctrs
  class(ptype) <- c("some_global_class", "vctrs_vctr")
  expect_true(implements_vctrs(ptype))
  class(ptype) <- c("vctrs_vctr", "some_global_class")
  expect_false(implements_vctrs(ptype))

  # Converted internally or as record-style classes
  class(ptype) <- c("some_global_class", "Date")
  expect_false(implements_vctrs(ptype))
  rcrd <- structure(list(a = double()), class = "some_global_class")
  expect_false(implements_vctrs(rcrd))
})
