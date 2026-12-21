# Change Log
All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [v0.4.0](https://github.com/fpagliughi/mqtt.rust.redis/compare/v0.3.2..v0.4.0) - 2026-12-20

- Updated to Paho Rust v0.14
- Updated to `redis` v0.32
- Set the minimum supported Rust version (MSRV) to 1.75.0, and fixed the misspelled `rust-version` key in Cargo.toml
- `put()` and `clear()` now return a `PersistenceError` on failure instead of panicking

## [v0.3.2](https://github.com/fpagliughi/mqtt.rust.redis/compare/v0.3.1..v0.3.2) - 2023-10-26

- Updated to Paho Rust v0.12
- Updated Rust Edition to 2021
- 

## [v0.3.1](https://github.com/fpagliughi/mqtt.rust.redis/compare/v0.3.0..v0.3.1) - 2022-01-25

- Updated to Paho Rust v0.10


## [v0.3.0](https://github.com/fpagliughi/mqtt.rust.redis/compare/v0.2.2..v0.3.0) - 2021-01-04

- Updated to use Paho Rust v0.9
- Updated Rust Edition to 2018
- Persistence callback now all use `&mut self` so that we can use the Redis client in safe mode all the time.
