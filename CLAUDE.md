# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

A Rust implementation of a Redis server, built as part of the [CodeCrafters "Build Your Own Redis" challenge](https://codecrafters.io/challenges/redis). The server binds to `127.0.0.1:6379`.

## Build and Run Commands

- **Build**: `cargo build`
- **Run locally**: `./your_program.sh` (compiles to `/tmp/codecrafters-build-redis-rust/release/` and runs)
- **Submit to CodeCrafters**: `git commit` and `git push` (CodeCrafters runs automated tests on push)

## Toolchain

- Rust 1.92, edition 2024 (specified in `codecrafters.yml` as `rust-1.92`)
- Async runtime: tokio (full features)
- Error handling: anyhow + thiserror
- Buffer management: bytes

## Architecture

Single-file implementation in `src/main.rs`. Currently a skeleton TCP server accepting connections. As the challenge progresses, this will expand to handle Redis protocol (RESP) parsing, command processing, and in-memory data storage.

## CodeCrafters Workflow

Stages are completed incrementally. Each stage adds functionality (e.g., PING response, ECHO, SET/GET). To submit a stage: commit changes and push to origin. The `.codecrafters/compile.sh` and `.codecrafters/run.sh` scripts control remote build/run behavior. `your_program.sh` is for local testing only and does not affect CodeCrafters.

## Testing and submitting

You can run the server-side tests by issuing this command: `codecrafters test`. You can submit by issuing `codecrafters submit`. Always do these after making codechanges for each stage.
