# Changelog

All notable changes to the Keewano Python SDK (`keewano-sdk`). The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project uses
[Semantic Versioning](https://semver.org/).

## [2.1.0] - 2026-12-13

The headline is the **entity id**: the SDK names what the data is about (a user, a device, a machine)
through `project_type` and `entity_id`, and the server-side SDK takes an `entity_id` where it took a
`user_id`. Two changes in this release are breaking for some callers (marked **Breaking** below).

### Added

- **`ProjectType`** (`GENERIC`, `ANALYTICS`, `GAME_ANALYTICS`) and the `KeewanoConfig` fields `project_type`
  (default `GENERIC`) and `entity_id`. On a generic project `entity_id` names what the data is about from the
  first batch on. `set_entity_id` doesn't replace it; `reset_entity` switches entity under a new install id, and a
  configured id different from the stored one replaces it under the same install id. On `ANALYTICS` and
  `GAME_ANALYTICS` projects it is ignored with an error logged.
- **`set_entity_id(entity_id)`** names the entity on every project type and writes the entity-id-assigned event on
  every call; the event carries no value, the stored id travels in the batch header. A call with a different id
  while one is set logs a warning naming `reset_entity`; the same id logs nothing.
- **`reset_entity(new_entity_id)`** switches entity: a new install id and data session with the given entity, and
  the launch events again (none on a generic project).
- **`reset_state()`** anonymizes the user, e.g. on logout: a new install id and data session with no
  entity id, and the launch burst again (none on a generic project). The pre-SDK report restarts; consent,
  the test-user marker and custom events are kept. Earlier events upload under the old identity; events
  reported while it runs are dropped.
  - Batch files carry their install id in their name, `<end>_<num>_<installIdHex>.kwub`; the first
    launch renames the ones an earlier version wrote. A downgrade to an earlier version leaves them
    unsent.
- `EntityId` and `ProjectType`, exported from `keewano_sdk`.

### Changed

- **Breaking: a generic project reports no launch burst**, at `initialize`, `reset_entity` or `reset_state`:
  its data follows the schema the app defines. `GENERIC` is the default `project_type`, so an app that doesn't set
  one no longer sends `APP_LAUNCH`, `PLATFORM`, `DEVICE_TYPE`, `OS`, `RAM_SIZE` or `SYSTEM_LANG`. Set `project_type`
  to `ANALYTICS` or `GAME_ANALYTICS` to keep them.
- **Breaking: the server-side first parameter `user_id` is now `entity_id`**, on every `server_sdk.report_*`
  call, on `log_error` and on `flush`, and on the `KeewanoServerCodegen` entry points. Callers that pass it
  positionally are unaffected; callers that pass `user_id=` by keyword must rename it. The type
  `UserId` is now `EntityId`. `UserId` remains as a deprecated alias of `EntityId` and will be removed in a
  future release.
- **A `429` or `503` from the ingress is throttling, never data loss.** Such a batch no longer counts
  toward the 10 refusals after which a batch is dropped; the SDK keeps it and sends nothing until the
  server's `Retry-After` has passed (1–300 s, plus up to 20 % random jitter so clients don't retry in
  lockstep), or 30 s when the header is missing or is an HTTP date. New events are still saved to disk
  meanwhile, but don't start an upload early. A throttled custom-event lookup or registration holds
  uploads the same way. Applies to both the client and the server-side mode, where one throttled
  upload holds every entity's uploads, and where `shutdown()` waits out a throttle that ends within its
  timeout before giving up on what is queued.
- **The launch burst reports the real device and OS** (on `ANALYTICS` and `GAME_ANALYTICS` projects), as
  the Android and iOS SDKs do:
  - `DEVICE_TYPE` is the manufacturer and model (e.g. `"LENOVO 20XW0055US"`, `"Apple MacBookPro18,3"`)
    instead of the CPU architecture (`"AMD64"`, `"x86_64"`). A home-built PC, whose firmware still says
    `"System Product Name"` or `"To Be Filled By O.E.M."`, reports its motherboard instead. It is
    omitted when the host exposes no model, as in WSL2 and Docker Desktop.
  - `OS` is the marketed name and version (e.g. `"Windows 11"`, `"macOS 14.5"`, `"Ubuntu 22.04"`)
    instead of the kernel release (`"macOS 23.5.0"`, `"Linux 6.8.0-45-generic"`). Windows 11 is no
    longer reported as Windows 10 on Python before 3.12.
- **`report_onboarding_milestone` sends the milestone name exactly as given**, as the server SDK
  does: a repeated milestone is no longer numbered `"x (#2)"`, `"x (#3)"`, …. An `onboarding.counters`
  file written by an earlier version stays on disk unread.
- The public documentation moved to <https://docs.keewano.com/sdks/python-sdk>, which the package's
  `Documentation` link now points to.
- Requests identify the SDK as `K-SDK: Python/2.1.0`.

### Deprecated

- **`set_user_id`** is deprecated in favor of `set_entity_id`; it still works and issues a
  `DeprecationWarning` on the first call in a process. Python's default filters hide that warning outside
  `__main__`; `-W default::DeprecationWarning` shows it.
- **`UserId`** is deprecated in favor of `EntityId` (see above).


## [2.0.0] - 2026-10-07

The headline is the **server-side SDK**: one backend process reporting on behalf of many end users.
The major version is for two client-visible breaking changes in the HTTP transport and in
custom-event codegen compatibility (see *Breaking changes*).

### Breaking changes

- **HTTP proxy environment variables are no longer used.** Uploads now go through `http.client`
  instead of `urllib`, so `HTTPS_PROXY` / `HTTP_PROXY` / `NO_PROXY` are ignored and the SDK connects
  to the endpoint directly. An app that relied on them to reach the ingress will need a direct route.
- **Custom-events files from the new codegen require SDK 2.0.0.** A file generated with server support
  imports `KeewanoServerCodegen` and `UserId`, which 1.x does not have, so it fails to import there.
  Upgrade the SDK before (or together with) regenerating.

### Added

- **Server-side SDK, `keewano_sdk.server_sdk`**, for backends (game servers, purchase-validation
  webhooks, Celery tasks) that report for many end users from one process. Every reporting call takes
  the end user's id first, e.g. `server_sdk.report_in_app_purchase(user_id, "gems_100",
  price_usd_cents=499)`. See the [server-side guide](https://docs.keewano.com/sdks/python-sdk/server-side).
  - Purchases, ads, subscriptions, item economy, install campaign, game language, onboarding
    milestones, A/B test assignment, `log_error` and custom events, each with the same validation as
    the client API.
  - `user_id` accepts a positive 64-bit `int`, a GUID `str` or a `uuid.UUID` (typed as
    `keewano_sdk.UserId`), mapped exactly like the client's `set_user_id`.
  - Each batch belongs to one user and carries the user id as its install id. Every user gets their
    own data session, with batch numbers starting at 0, kept while the user is active.
  - Events are aggregated per user and sealed by age (`flush_interval`), size (50 KiB), memory
    pressure, eviction, `flush(user_id)` or shutdown, so an active user produces a few full batches
    rather than one batch per event.
  - Bounded memory: `max_users` (least recently active users are evicted), `max_buffered_bytes`
    (oldest batches sealed early) and `max_pending_bytes` (oldest unsent batches replaced by a
    `BATCH_DROPPED` marker).
  - `persistent_storage`: keep unsent batches on disk across restarts, or (the default) in RAM only,
    for containers and read-only filesystems. Falls back to RAM if the data directory is unusable.
  - Several processes can share one `data_dir`: each leases its own `server/worker-N` directory, and
    batches left by a dead process are taken over and uploaded.
  - Multi-process servers: fork-safe for gunicorn (with or without `--preload`), Celery and
    `multiprocessing` — a forked child starts with an empty engine and its own connection, and the
    parent alone uploads what it had collected.
  - Shutdown (also run at exit) seals everything and makes a bounded attempt to upload it
    (`shutdown_timeout`).
  - A refused batch only holds back its own user; reporting calls never wait on disk or network I/O.
- `KeewanoServerConfig`, `KeewanoServerSDK`, `KeewanoServerCodegen` and `UserId`, exported from
  `keewano_sdk`.
- **Server-side custom events.** The codegen's Python output now has a
  `server_report_<name>(user_id, ...)` function next to every `report_<name>(...)`, backed by
  `KeewanoServerCodegen`. Contract: [docs-internal/custom-events.md](docs-internal/custom-events.md).
- `sample/server_main.py`: a runnable server-side example.

### Changed

- **Uploads reuse one kept-alive HTTPS connection** instead of opening a new connection (TCP + TLS
  handshake) for every batch. A connection idle for more than 30 s is replaced before use, and a
  reused connection the server had closed is retried once on a fresh one. Certificate verification is
  unchanged.
- After `fork()`, a child process drops the network connection it inherited, so it never interferes
  with the parent's connection (client and server SDK).
- An unusable endpoint URL (unknown scheme, invalid port) is now reported with an error at startup;
  previously every upload attempt failed silently.
- Requests identify the SDK as `K-SDK: Python/2.0.0`.

### Fixed

- **A tester name that cannot be sent as an HTTP header no longer stalls all uploads.**
  `mark_as_test_user` (and the server's `KeewanoServerConfig.test_user_name`) now rejects, with an
  error log, names outside Latin-1 or containing control characters (other than a tab), such as a line
  break. Previously such a name made every upload fail as if the ingress were unreachable, so batches
  piled up until the storage cap dropped them.

### Internal

- The byte layout of every event lives in one module (`internal/encoding.py`) shared by the client
  and server engines, which are checked byte-for-byte against each other in the tests.
- The package version has a single source, `keewano_sdk.__version__`, which `pyproject.toml` reads at
  build time.

## [1.0.0] - 2026-09-15

Initial release of the Keewano native Python SDK: a dependency-free client SDK for native Python
applications, writing the same `.kwub` batch format as every Keewano SDK.

- Single-call `initialize()` with a launch burst (platform, OS, device, RAM, language) and automatic
  reporting of uncaught exceptions on the main and worker threads.
- Monetization (in-app purchases, ad revenue, subscriptions, granted items), virtual economy,
  onboarding milestones, A/B tests, UI, lifecycle and connectivity events.
- Custom events through the Keewano codegen (`KeewanoCodegen`, `CustomEventSet`).
- GDPR/CCPA consent gating with durable, offline-first buffering (50 MB disk cap) and a background
  upload thread.
