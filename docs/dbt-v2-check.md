# dbt 2: will this project run on it?

Checked on 27 December 2026, with dbt 1.12.8. Its `--use-v2-parser` flag hands parsing to dbt 2's
own parser, which came with dbt-core: `dbt-core-experimental-parser` 2.0.15, Apache-2.0. dbt's
documentation calls it "a low-risk way to test compatibility with v2 from within dbt v1.12".

    scripts/dbt parse --use-v2-parser

## What was found

| Check | dbt 1.12 | dbt 2's parser | What to do |
| :--- | :--- | :--- | :--- |
| The project, on the `dev` target (Databricks) | Parses | Parses, with the same 61 nodes: 17 models, 2 snapshots, 6 sources, 35 data tests, 1 unit test | Nothing |
| The `local` target (`type: spark`, `method: session`) | Works: the tests use it | Refused: "method: unknown variant `session`, expected one of `thrift`, `http`, `livy`, `spark-connect`" | The tests' way of running dbt doesn't carry over. Before moving, run the tests' Spark as a Spark Connect server, or test against a warehouse |
| A generic test's inputs without `arguments:` | A warning: `MissingArgumentsPropertyInGenericTestDeprecation` | An error, with the file and line | Always nest them under `arguments:`. This project does |
| Deprecation warnings | None | | Keep it at none: dbt says "All deprecation warnings must be resolved before upgrading to the new engine." |

## What wasn't checked

- **Running the project on dbt 2.** That needs the `dbt` package itself. Its licence on PyPI is
  `LicenseRef-Proprietary`, and a bank adopts no tool before its licence has been reviewed. The
  Apache-2.0 build, `dbt-oss`, leaves out dbt 2's SQL comprehension and static analysis.
- **Packages.** This project uses none.

## Decision

Stay on dbt 1.12, which has active support until 15 July 2027. Run this check again with each new
1.12 release, and plan the move, starting with the local target, before mid-2027.
