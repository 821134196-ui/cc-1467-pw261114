"""bridge_lab: two granularity message services, a mapping bridge, and chaos tests.

Modules:
  durable   - fsynced JSONL logs / atomic JSON state / file locks
  model     - Entry / Segment dataclasses and identity helpers
  gate      - durable direction/epoch control plane and fencing tokens
  services  - PointwiseService (A, per-entry) and SegmentService (B, per-segment)
  journal   - append-only bridge progress journal (the bridge-side map)
  mapping   - pure recomputation of the pointwise<->segment progress map
  bridge    - the AB / BA bridge with idempotent crash recovery
  verify    - final invariant checks (no loss / no loop / no unexplained dup)
  chaos     - deterministic randomized crash campaign engine
  space_bench - space measurement for latency vs batch strategies
  cli       - command line entry point
"""

__version__ = "1.0.0"
