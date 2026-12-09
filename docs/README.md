# Aperçu CLI — module map

Aperçu gives each pull request a preview copy of the production database, runs the PR's migrations against it, and reports what those migrations would do to production: which locks they take, how long they would hold them, and how much that matters given production's size and traffic.

The `preview` run, end to end:

1. [database](database.md) creates or reuses the preview branch.
2. [migration](migration.md) runs the user's migration tool in Docker, with its traffic going through [pgproxy](pgproxy.md).
3. [metrics](metrics.md) captures the database before and after, and feeds the recorded SQL to the analysis core.
4. The analysis core: [pgparse](pgparse.md) → [pgclassify](pgclassify.md) (built from [rules](pgclassify-rules.md), [session](pgclassify-session.md), [shadow](pgclassify-shadow.md), [validate](pgclassify-validate.md)) over [pgcatalog](pgcatalog.md), all using the shared vocabulary in [pgcontract](pgcontract.md).
5. [seeding](seeding.md) loads test data.
6. [warning](warning.md) compares this run's warnings with the previous run's, and [output](output.md) renders the report.

Supporting modules: [commands](commands.md), [config](config.md), [anonymization](anonymization.md), [repository](repository.md), [helper](helper.md).
