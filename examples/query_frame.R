# Run from the repository root. See the README for setup and a sample query.
query_frame <- function(sql, python = "python3") {
  if (!requireNamespace("arrow", quietly = TRUE)) {
    stop("Install the R package 'arrow' before running a query.", call. = FALSE)
  }
  path <- tempfile(fileext = ".parquet")
  on.exit(unlink(path))

  # Keep SQL out of the shell and the client's diagnostics out of the data.
  output <- suppressWarnings(system2(
    python, c("examples/query_frame.py", shQuote(path)),
    input = enc2utf8(sql), stdout = TRUE, stderr = TRUE
  ))
  details <- paste(output, collapse = "\n")
  if (!is.null(attr(output, "status"))) {
    message <- "Couldn't retrieve the query result."
    if (nzchar(details)) message <- paste(message, details)
    stop(message, call. = FALSE)
  }
  if (length(output)) warning(details, call. = FALSE)
  as.data.frame(arrow::read_parquet(path))
}
