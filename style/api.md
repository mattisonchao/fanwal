# API conventions

How fanwal's public API is shaped. They build on [Google's Rust style guide](https://google.github.io/styleguide/rustguide.html) and the [Rust API guidelines](https://rust-lang.github.io/api-guidelines/naming.html).

## Getters

- Read a field: `foo(&self) -> &T`, or `-> T` if `T: Copy` (`entry.offset()`, `log.head()`).
- Mutable access: `foo_mut(&mut self) -> &mut T`.
- Boolean: `is_foo()` / `has_foo()`, named for the positive case.
- Optional: `foo(&self) -> Option<&T>`.
- No `get_` prefix. A getter never panics: return `Option` if the value can be missing, `Result` if reading can fail.

## Setters

- On a value: `set_foo(&mut self, value)`; take a value out: `take_foo(&mut self) -> Option<T>`.
- On a builder or options type: `foo(self, value) -> Self`, with no `set_`/`with_` prefix, so calls chain (`Options::default().memory_limit(64 << 20)`).
- Copy with a change, on value types that aren't builders: `with_foo(self, value) -> Self`.
- An optional setting takes `impl Into<Option<T>>`; durations are `Duration`; on/off is a `bool` argument, or an enum when a `bool` isn't clear.

## Constructors and conversions

- `new` is the main constructor; `try_new` when it can fail; `from_*` builds from another form; `builder()` returns a builder.
- `as_*` is a cheap borrow, `to_*` an expensive or owned copy, `into_*` consumes. Implement `From`/`TryFrom`/`FromStr` instead of look-alike methods.

## Fields

- Private fields with accessors by default.
- Public fields only on passive records, marked `#[non_exhaustive]`.
- No public tuple fields on types that may grow.

## Errors

- Each module's errors are a `thiserror` enum named `*Error`, marked `#[non_exhaustive]` and `#[must_use]`.
- Configuration mistakes return an error, never a panic.

## Module files

`lib.rs` and every `mod.rs` hold declarations only: the module's doc comment, `mod` and `pub use` lines, public trait definitions and type aliases. A type and its `impl` live in a file named after the module or the type.
