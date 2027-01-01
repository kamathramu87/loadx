// The docs used to be one page. Send its section links, which the PyPI page of 0.2.0
// and other sites still use, to the page that holds each section now.
(function () {
  const moved = {
    "installation": "installation/",
    "quick-start": "quickstart/",
    "incremental-load": "guides/transform/#get-the-next-changes",
    "load-directly-into-a-delta-table": "load/scd2/",
    "generate-sql": "guides/generate-sql/",
    "history-load": "guides/history-load/",
    "target-contract": "guides/transform/#target-contract",
    "source-type": "load/scd2/#partial-snapshots",
    "latest-record-flag": "load/scd2/#flag-the-latest-version",
    "hash-compatibility": "guides/transform/#stored-hashes",
    "upsert-without-history-scd1": "load/scd1/",
    "load-several-snapshots-in-one-call": "load/scd1/#load-several-snapshots-at-once",
    "replace-a-table-or-part-of-it-overwrite": "load/overwrite/",
    "apply-a-change-feed-cdc": "load/cdc/",
    "declare-a-table": "load/declare/",
    "new-source-columns": "guides/new-columns/",
    "api-reference": "api/scd2/loader/",
    "scd2loaderspark_sessionnone": "api/scd2/loader/",
    "scd2loaderload": "load/scd2/#options",
    "scd1loaderload": "load/scd1/#options",
    "overwriteloaderload": "load/overwrite/#options",
    "cdcloaderload_scd1-and-cdcloaderload_scd2": "load/cdc/#options",
    "scd2loadertransform": "guides/transform/#options",
    "output-columns": "reference/output-columns/",
    "input-validation": "reference/input-validation/",
    "common-problems": "reference/common-problems/",
    "snapshots-and-dates": "reference/common-problems/#snapshots-and-dates",
    "keys-and-duplicates": "reference/common-problems/#keys-and-duplicates",
    "columns-and-options": "reference/common-problems/#columns-and-options",
    "spark-and-tables": "reference/common-problems/#spark-and-tables",
    "exceptions": "api/exceptions/",
  };
  // Only the home page had these sections.
  if (!document.querySelector("[data-loadx-home]")) return;
  const page = moved[window.location.hash.slice(1)];
  if (page) window.location.replace(new URL(page, window.location.href.split("#")[0]));
})();
