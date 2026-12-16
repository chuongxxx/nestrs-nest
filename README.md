# Nestrust framework

Rust port of the NestJS v12.6.3 framework. Framework crates live under packages/.

## Use from crates.io

Run `cargo add nestrs-nest`. The package exposes the `nest_core` Rust crate.
Follow the [quickstart](packages/core/README.md) for a runnable HTTP example.
Use `cargo add nestrs-common` for shared validation pipes and HTTP exceptions.

## Develop from source

The sibling nestrs-* directories contain independently versioned ecosystem and macro repositories.
Local Cargo path dependencies refer to those sibling repositories and retain registry versions.

integration/ contains the existing CRUD, DTO and Core integration crates.
sample/ contains runnable example sources. tools/ and reports/ contain the upstream audit sources and records.
The procedural macro crate is in the sibling nestrs-nest-macros repository.

## Publishing (maintainers)

The [release workflow](https://github.com/nestrust/nestrs-nest/actions/workflows/release.yml)
tests pull requests and pushes to `main`. Only upstream `main` can publish.
In crates.io **Settings → Trusted Publishing** for
[nestrs-common](https://crates.io/crates/nestrs-common/settings) and [nestrs-nest](https://crates.io/crates/nestrs-nest/settings),
register GitHub organization `nestrust`, repository `nestrs-nest`, and workflow
file `release.yml`. Leave the GitHub environment blank. No long-lived token
is needed.

Bump the version in `Cargo.toml` for a release and update the lockfile when
it changes. Existing versions are skipped; a yanked version needs a new version.
If an upstream dependency release is pending, wait for its version on crates.io,
then rerun the workflow on `main` with **Run workflow**.
A passing pull request never publishes a crate.
