# Feed recovery

Toy market-data feed from [GUIDE.md](GUIDE.md): unicast UDP diffs, TCP retransmit, a snapshot cache, and a checker.

## Out of scope

- Matching engine, message bus or broker, chaos framework, ITCH parser
- Multicast, multiple hosts, publisher failover, persistence, TLS or auth
- Any link to the crypto dashboard, any UI, Docker or k8s
- A second language

## Architectural Notes & CPython Trade-offs

Sans-I/O State Machine (sub.py): All protocol logic—gap detection, pending buffer coalescing, epoch validation, and recovery transitions—is implemented as a pure, synchronous state machine (`step(state, event) -> (state, actions)`). Because CPython asyncio is cooperatively scheduled and never preempts between await points, keeping `step()` and `book.set_level()` free of await guarantees atomic state transitions with zero lock overhead and full property-based testability via Hypothesis.

Single-Choke-Point Incremental Hashing (book.py): Rather than hashing the diff stream (which breaks snapshot equivalence), the order book maintains a 64-bit modular sum of blake2b digests over active `(side, price, qty)` entries. Every mutation—live diff, snapshot load, and M8 ghost-level fault injection—is funneled through `set_level()`, while external readers access book state through a read-only MappingProxyType.

Zero-Reserialization Ring Buffer (pub.py): While CPython lists store object references rather than contiguous C structs, the publisher packs each tick's UDP datagram once into immutable bytes and stores that reference in a fixed-capacity circular buffer (`seq % ring_depth`). Under a 100-subscriber retransmit storm, ResendReq responses stream pre-packed buffers directly to TCP sockets with zero re-encoding overhead.
