`HAClient` and `WeakClient` handle APIs over the Tokio runner actor (gated by `runtime`).

Owns connection lifecycle, typed request/service RPCs, and subscription/stream constructors.

- `mod.rs` - `HAClient`, `WeakClient`, connection lifecycle, shutdown, and internal RPC dispatch
- `requests.rs` - state, history, service-call, and raw command RPC methods and history parsing
- `subscriptions.rs` - callback/stream subscription constructors, convenience shortcuts, and unsubscribe
