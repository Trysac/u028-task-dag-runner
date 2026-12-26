# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project
adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Fixed

- Outputs may nest at most 200 lists or dicts. The limit used to depend on the stack size of the machine.

### Added

- Added `task_dag_runner`: a dependency-graph task runner with deterministic order, cycle detection, bounded retries with injected sleep, JSON-normalised size-capped outputs and resume from an atomic JSON state file.
- Initial project structure from the factory utility template.
