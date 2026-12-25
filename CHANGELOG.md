# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.1.7](https://github.com/SunDoge/artim/compare/v0.1.6...v0.1.7) - 2026-12-25

### Added

- group files into queryable artifacts and sync them by ID

## [0.1.6](https://github.com/SunDoge/artim/compare/v0.1.5...v0.1.6) - 2026-12-25

### Other

- update Cargo.toml dependencies

## [0.1.5](https://github.com/SunDoge/artim/compare/v0.1.4...v0.1.5) - 2026-12-15

### Added

- sync SQLite file repositories through append-only JSONL logs
- manage local files with SQLite and content-addressed BLAKE3 blobs
- use SQLite for staging and queries over segmented JSONL catalogs
- generalize the registry to typed artifacts

## [0.1.4](https://github.com/SunDoge/artim/compare/v0.1.3...v0.1.4) - 2026-12-08

### Added

- export catalog schemas and map installation paths
- add CAS HEAD locking and registry remove, compact, and gc
- *(cli)* browse models by properties in a terminal UI

### Other

- remove legacy Refnix names

## [0.1.3](https://github.com/SunDoge/artim/compare/v0.1.2...v0.1.3) - 2026-11-30

### Added

- publish registry updates incrementally with upload progress
- record publication times with Jiff

## [0.1.2](https://github.com/SunDoge/artim/compare/v0.1.1...v0.1.2) - 2026-11-29

### Added

- *(cli)* enable shell completions by default

## [0.1.1](https://github.com/SunDoge/artim/compare/v0.1.0...v0.1.1) - 2026-11-29

### Other

- Add cross-platform CLI releases and simplify publishing backends
