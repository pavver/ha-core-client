Domain-typed entity attribute structs and `AttributeSet` dispatch with untyped fallback.

Owns per-domain attribute schemas and lenient deserialization; does not own `State` or `Context`.

- `mod.rs` - `AttributeSet` enum, domain dispatch, accessors, and lenient deserialization
- `types.rs` - per-domain attribute structs, `WindBearing`, `Attrs` trait, and attribute macros
