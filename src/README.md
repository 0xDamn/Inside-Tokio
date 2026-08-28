# Inside Tokio: The Anatomy of Rust's Async Runtime

## About the Author

I'm a full-time Rust backend developer with about five years of experience working with asynchronous Rust. I've always been fascinated by how things work under the hood — especially coroutine scheduling, network optimization, and system programming.

## About This Book

This book grew out of the notes I took while digging into the Tokio runtime, both at work and in my spare time. Over time, those scattered notes turned into something worth sharing. The formatting and illustrations were polished with the help of AI, but the heart of the content comes from hands-on exploration and curiosity.

If you're a Rust developer who wants to understand how async runtimes really tick, I hope you'll find these pages useful (and maybe even fun).

There might still be parts that aren't perfectly clear or technically complete — that's part of the learning journey! If you spot something off or have ideas to make it better, feel free to open a pull request or reach out.

This book isn't meant to be a "final word" on Tokio — it's a record of learning, experimenting, and sharing what I've discovered along the way.

## How to Read This Book

Each chapter focuses on a single subsystem, explains the key data structures and algorithms, and points you to the exact source files where the implementation lives. Diagrams are provided throughout the chapters.

The chapters are ordered from broad architecture down to specific subsystems. Chapter 1 gives you the big picture, and subsequent chapters zoom in on individual components. You can read them in order for a complete tour, or jump to any chapter that interests you.
