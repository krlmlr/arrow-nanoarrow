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

# A double() with a "text" attribute that has one item for each element. The
# registered methods outlive a test, so use another class for another `combine`.
new_text_number <- function(text = character(), class = "text_number") {
  structure(as.double(text), text = text, class = class)
}

combine_text_number <- function(chunks, to, ...) {
  text <- unlist(lapply(chunks, attr, "text", exact = TRUE))
  new_text_number(text, class = class(to))
}

register_text_number <- function(class = "text_number", combine = combine_text_number) {
  s3_register(
    "nanoarrow::convert_array",
    class,
    function(array, to, ...) {
      new_text_number(convert_array(array, character()), class = class(to))
    }
  )

  if (!is.null(combine)) {
    s3_register("nanoarrow::convert_array_combine", class, combine)
  }

  new_text_number(class = class)
}
