# Router connection scalability

The localhost router accepts up to 1,024 simultaneous clients by default.
`FASTKV_ROUTER_MAX_CLIENTS` sets the requested limit (1–4,096); the effective
limit is the lesser of that request and the process soft `RLIMIT_NOFILE` minus
128 descriptors of headroom for storage sockets, journals and other files.
The router prints its effective limit at startup. It does not change OS limits.
For a 1,000-client local test, use a shell with sufficient descriptor headroom:

```sh
ulimit -n 4096
cmake -S . -B build-release -DCMAKE_BUILD_TYPE=Release
cmake --build build-release -j4
python3 tests/test_router_scale.py ./build-release/cluster-manager ./build-release/fast-kv
```

The router accepts at most 64 connections and dispatches at most 128 ready
commands per loop iteration, rotating the starting client. This is a work
budget, not a guaranteed latency bound. Over-limit clients are disconnected;
existing clients retain their slots. Listener and accepted descriptors are
close-on-exec, so restarted or newly launched storage processes do not inherit
router sockets. Transient accept failures back off rather than spinning.

The test launches a fresh cluster in a temporary directory and refuses to run
if required local ports are occupied. It opens all clients before starting the
workload, verifies every response (one SET followed by four GETs per client),
checks final values on each primary and, when enabled, replica, and reconnects
after closing the clients. Setup and final verification are excluded from timed
throughput. It reports client-observed latency and sampled router RSS, CPU
(`ps` process CPU percentage; platform-dependent), and Linux descriptor counts.
These samples exclude storage-node processes and are not total cluster memory
or exact instantaneous CPU utilization. The default runs 10,000 operations.
For longer tests or a shard-count sweep, run one command at a time:

```sh
python3 tests/test_router_scale.py ./build-release/cluster-manager ./build-release/fast-kv --operations 1000000 --shards 2
python3 tests/test_router_scale.py ./build-release/cluster-manager ./build-release/fast-kv --operations 100000 --shards 4
```

Use `--replicas 0` for a non-replicated workload. No automatic retries are made
for timed operations. A test failure is not treated as a successful operation.
The workload uses small fixed-size values and distinct keys per client, not
arbitrary traffic or an availability benchmark during failover. The router
still uses `poll()` and bounded synchronous storage batches; large responses
and stalled storage calls may increase latency. Persistence and power-loss
durability are unchanged.
