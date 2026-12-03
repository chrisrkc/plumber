# 0024. Explicit shared-memory limit for the Postgres container

- Status: accepted
- Date: 2026-12-02
- Accepted: 2026-12-02, after preserving the existing database volume and completing the real cache-only pipeline with the explicit limit.

The `postgres` service sets `shm_size` (default 1 GiB, `POSTGRES_SHM_SIZE`) instead of relying on
Docker's 64 MiB `/dev/shm`.

## Context

Postgres keeps the dynamic shared memory of parallel queries (parallel hash joins, tuple queues)
in `/dev/shm` (`dynamic_shared_memory_type = posix`). Docker gives a container 64 MiB unless told
otherwise. The first full build of the persisted audit tables (ADR 0022) on real data volumes
failed in one large audit entries model after about two minutes:

    ERROR: could not resize shared memory segment "/PostgreSQL.<n>" to 1048576 bytes:
    No space left on device

The container had the 64 MiB default, with ample free disk and memory on the host: the limit was
`/dev/shm`, not storage, data or SQL semantics. The synthetic cases are too small to reach it.

## Options

1. **Disable parallel query** (`max_parallel_workers_per_gather = 0`), globally or per model.
   Hides the limit and slows every large build.
2. **`dynamic_shared_memory_type = mmap`.** Puts the segments on the data volume as file I/O;
   slower, and a server setting to maintain.
3. **Share the host's memory namespace** (`ipc: host`). Removes container isolation.
4. **Raise the container's `/dev/shm` limit** (chosen).

## Decision

Option 4: `shm_size: ${POSTGRES_SHM_SIZE:-1gb}` on the `postgres` service in `compose.yaml`, with
the variable in `.env.example`. The smoke stack inherits the default. Image, data volume, ports,
roles and Postgres settings (parallelism included) are unchanged.

## Consequences

- `/dev/shm` is tmpfs: 1 GiB is an upper limit, not a reservation. Pages in use count as memory,
  so the host (Docker's VM on Windows) needs that much free at peak.
- Applying or changing it recreates the `postgres` container (a short outage for its clients); the
  `pgdata` volume is kept. Restarting the existing container does not apply it. Run it when no
  build is in progress.
- 1 GiB is sixteen times the limit that failed, not a measured peak. Concurrent builds, more data
  or a higher `work_mem` can need more: the same error then means raise `POSTGRES_SHM_SIZE`.
- Whether 1 GiB is enough is confirmed by a full real-data build, not by synthetic tests.
