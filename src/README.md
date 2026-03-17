# Inside Tokio: The Anatomy of Rust's Async Runtime

This book is a deep dive into Tokio's architecture and internals. It is intended for contributors, runtime hackers, and curious engineers who want to understand *how* Tokio works under the hood -- from the high-level crate layout all the way down to bitfield state machines inside individual tasks.

Each chapter focuses on a single subsystem, explains the key data structures and algorithms, and points you to the exact source files where the implementation lives. Diagrams are provided throughout the chapters and in the `diagrams/` directory.

## Who This Book Is For

- Rust developers who use Tokio and want to understand what happens beneath the API surface
- Contributors looking to hack on the Tokio runtime itself
- Systems programmers curious about async runtime design in general

## How to Read This Book

The chapters are ordered from broad architecture down to specific subsystems. Chapter 1 gives you the big picture, and subsequent chapters zoom in on individual components. You can read them in order for a complete tour, or jump to any chapter that interests you.
