---
name: keewano-python-sdk
description: Use when working with the Keewano Python SDK (`keewano-sdk` on PyPI, import `keewano_sdk`) — integrating it, auditing instrumentation, adding event reporting, configuring consent, tracking purchases/ads/subscriptions/items/windows/scenes/custom events, or wiring the server-side SDK (`keewano_sdk.server_sdk`) into a backend. Activates on imports from `keewano_sdk`, calls to `keewano_sdk.initialize` / `keewano_sdk.report_*` / `server_sdk.report_*`, `KeewanoConfig`, `KeewanoServerConfig`, `Item(...)`, `AdType`, or a codegen-produced `keewano_custom_events.py`. Use it even when the user only says "add analytics" in a desktop app, Python game (pygame, Kivy, Arcade, Tkinter, Qt) or backend (Django, FastAPI, Flask, Celery) that already depends on `keewano-sdk`. Teaches Claude to act as a proactive integration partner: survey the codebase, find gaps, propose small parameter-light events whose stream reads like a user-behavior story.
---

# Keewano Python SDK — Integration Guide

Dependency-free analytics SDK (stdlib only, Python 3.8+) that writes the same compact binary batches as every Keewano SDK. Persists batches to disk before sending, uploads on a background thread. Your job: leave an event stream that **tells the story** of what the user did, so an AI agent or analyst reading it later can reconstruct the journey from events alone.

For exact signatures: read the installed package (`python -c "import keewano_sdk; print(keewano_sdk.__file__)"`) — `sdk.py` is the client API, `server_sdk.py` the server API, `config.py` both configs. Full docs: <https://docs.keewano.com/sdks/python-sdk>. This skill covers what the signatures can't — which moments to report, what to name them, how the stream should read, and the Python-specific traps.

---

## Pick the mode first

One package, two entry points. They are **not** interchangeable.

| Project | Entry point | Config | Notes |
|---|---|---|---|
| App on one user's machine (desktop app, tool, game, long-running client) | `import keewano_sdk` | `KeewanoConfig` | One install, one user. Launch burst (not on a generic project) + uncaught-exception capture. Name the entity once (`entity_id=` in `KeewanoConfig` on a generic project, else `set_entity_id`). |
| Backend acting for many users (game server, webhook, economy service, Celery task) | `from keewano_sdk import server_sdk as keewano` | `KeewanoServerConfig` | `entity_id` is the **first argument of every call**. No UI, lifecycle, consent or device events. |
| Custom events (either) | `@keewano/codegen` (build-time tool on npm, run with `npx @keewano/codegen`; Node 20+) | — | `--target python`. Never ships inside the app. |

A game with a client **and** a backend usually wants both: the client SDK for behavior, the server SDK for server-authoritative money and economy events. Install once (`pip install keewano-sdk`), import whichever side you're on.

---

## Mental model

Keewano is **not** Firebase / Amplitude / GameAnalytics. Those require each event to carry its own context as metadata. Keewano works the opposite way: **events are small and parameter-light; the backend reconstructs context from the temporal sequence.** You don't tag the "buy" click with `window="shop"` — `report_window_open("shop")` fired earlier; Keewano joins them on the timeline. **The history is the context.**

Sessions, funnels, balances, retention, churn — all reconstructed from the raw stream. Reporting is thread-safe and hands work to a background thread. Fire events liberally.

- **Each action is its own event.** A level: enter → reset moves → 3× move-spent → win-reward. Five events, not one summary.
- **Don't pre-aggregate.** No `report_level_stats`, no `report_session_summary`. Backend computes.
- **Don't bundle unrelated transactions.** One `report_items_exchange` = one transaction.
- **Custom events are moments, not summaries.** `report_enemy_killed("dragon")` ✓. A combat summary carrying kills/damage/time ✗ (and impossible anyway — custom events carry one value).
- **State is derived, not sent.** Send deltas, not snapshots.

In doubt? Discrete action = discrete event.

---

## The stream is a story

Good:

```
button_click     "open_shop"
window_open      "shop"
button_click     "buy_crystal_pack"
items_exchange   loc="shop_purchase"   from=[coins 500]   to=[crystals 100]
button_click     "close_shop"
window_close     "shop"
scene_loaded     "level"
custom_event     level_start(5)
items_exchange   loc="level_entry"     from=[life 1]
items_reset      loc="level_start"     [moves 5]
items_exchange   loc="level_move"      from=[moves 1]     (×3)
items_exchange   loc="level_win"       to=[coins 200, xp 50]
custom_event     level_won(5)
```

Bad:

```
button_click     "button1"
window_open      "frame_3"
button_click     "Spielen"
scene_loaded     "level_5"
custom_event     result(1200)
```

Same data, no story — and `level_5` creates a new scene name per level.

### Naming

- **Action names, not widget names.** `"open_shop"` ✓, `"btn3"`, `"!frame2.!button"` ✗.
- **Consistent vocabulary.** `"shop"` everywhere; not `"shop"` here and `"store"` there.
- **Same item = same name.** `"coins"` always; never `"coins"` / `"Coins"` / `"gold_coins"`.
- **Specific over generic.** `report_player_died("fall")` vs `report_player_died("starvation")`.
- **One casing convention**, applied consistently. Match what the codebase already uses; for a fresh integration default to `snake_case` for labels and item names.
- **No interpolated strings in report calls.** `f"level_{n}_move"`, `"buy_" + sku`, `"enemy_%s_killed" % t`, `"{}_win".format(x)` create one unique string per value — fragments aggregation. Keep the string stable; put the variable into a custom event value (`report_level_start(5)`, `report_enemy_killed("dragon")`).
- **No personal data in any label.** Every string is a label you choose; never put emails, names, usernames, file paths with home dirs, or entity ids in them.
- **256-char truncation.** Every short label is truncated to 256 chars (not dropped). Put the distinguishing part first. `log_error` and deep links keep 8,192.

### Nothing is read from your UI — the string you pass *is* the name

Unlike the mobile/Unity/web SDKs, a native Python app has **no automatic button, window or screen tracking**. Nothing reads widget text or object names. That makes naming cleaner (no localized-label problem — you pass a literal), but also means **every UI event is a call you write**. Never pass `button.text()`, `widget.cget("text")`, `window.title()`, `str(widget)` or a translated string (`_("Play")`) as a name: that reintroduces one event name per language/state. Pass a stable literal.

### Scopes: openers + closers bracket what happens inside

Most gameplay happens *inside* something — screen, window, level, encounter, ad, purchase. Every scope needs both endpoints. (Tutorials work differently — see below.)

| Scope | Opener | Closer |
|---|---|---|
| Launch, uncaught exceptions | auto | — |
| Foreground / background (desktop) | `report_app_resume` | `report_app_pause` — manual |
| Screen / scene | `report_scene_loaded(name)` | `report_scene_unloaded(name)` — manual |
| Dialog / popup / overlay / panel | `report_window_open(name)` | `report_window_close(name)` — same name |
| Level / mission | custom `level_start(id)` | custom `level_won` / `level_lost` / `level_quit` |
| Encounter / quest | custom opener | custom outcome event |
| Ad opportunity | `report_ad_offered` | `report_ad_revenue` (+ `report_ad_items_granted`) or implicit decline |
| IAP | `report_in_app_purchase` | `report_in_app_purchase_items_granted` (may span time) |
| Subscription | `report_subscription_revenue` | next renewal / expiry |

- **Outcome = which closer fires**, not a parameter on one closer.
- **Match opener and closer by ID.** `report_level_start(5)` closes with `report_level_won(5)`; `report_window_open("shop")` with `report_window_close("shop")`; same `product_name`, `placement`, `package_name` on both ends.
- **Repetitions are auto-counted.** No `attempt`, `visit_count`, `times_opened` values.
- **One-sided scopes** (opener without closer) are the most common audit finding. Typical Python cause: close call placed after the body with no `try/finally`, so an exception or early `return` skips it; or a dialog dismissed by Esc / window-manager close button that bypasses the "close" handler. Propose the closer in a `finally` / context manager / `closeEvent` so every dismissal path is covered (see [Windows and scenes](#windows-and-scenes)).

**Tutorials are not scopes.** `report_onboarding_milestone(name)` is a milestone sequence; the funnel is built across the user base. Completion is just another milestone (`"tutorial_complete"`), not a closer. On the client and the server alike, a repeated name is sent exactly as given and **not** numbered. So fire each milestone once, at the moment it's first reached — that means *you* must dedupe (check a persisted "already reported" flag), or every request that touches the step re-fires it.

---

## Your role

You're sitting with a developer integrating Keewano. Default to **proactively finding instrumentation gaps and proposing concrete edits** — not waiting for API questions.

On first contact, or any open-ended ask:

1. **Identify the mode(s)** — client, server, or both — from `pyproject.toml` / `requirements*.txt` / imports, and the UI framework or web framework in use.
2. **Survey** using the [audit playbook](#integration-audit-playbook). Because nothing is automatic, the biggest gaps are usually **windows/screens and button clicks that are never reported at all**.
3. **Open with what's missing**, prioritized. Order: init & logging correctness → windows/scenes → IAP → FTUE → economy → custom events.
4. **Cite `path/file.py:line`.** Show the diff. Offer to apply.
5. **Read the stream back in your head.** Could a stranger follow it? If not: more events, better names.
6. **Flag anti-patterns** in existing code.
7. **Ask for context** the code can't tell you ("is the receipt validated on your backend?", "which dialogs are modal vs full screens?", "does this process fork?").
8. **Lean toward more events.** They're cheap.
9. **Check the SDK version.** `keewano_sdk.__version__` (or `pip show keewano-sdk`) vs `pip index versions keewano-sdk`. If newer, offer to upgrade — but see the version notes below first.

Stance: small, additive edits. Suggest one, get feedback, iterate.

**Version notes (2.0.0):** HTTP proxy env vars (`HTTPS_PROXY`, `NO_PROXY`, …) are **no longer honored** — the SDK connects directly. A user behind a proxy-only network upgrading from 1.x will lose delivery. Custom-event files generated with server support import `KeewanoServerCodegen` and `UserId`, which 1.x lacks; files from a codegen that annotates with `EntityId` need SDK 2.1.0 or later. Upgrade the SDK before (or together with) regenerating.

**Version notes (2.1.0):** `project_type` defaults to `GENERIC`, which sends **no launch burst** (`APP_LAUNCH`, `PLATFORM`, `DEVICE_TYPE`, `OS`, `RAM_SIZE`, `SYSTEM_LANG`). An app upgrading from 2.0.0 that wants them must set `project_type=ProjectType.ANALYTICS` or `GAME_ANALYTICS`. On the server side the first parameter is now `entity_id`: positional callers are unaffected, `user_id=` keyword callers must rename it. `set_user_id` and `UserId` still work but are deprecated in favor of `set_entity_id` and `EntityId`.

---

## Setup

### Client app

```python
import os
import keewano_sdk
from keewano_sdk import KeewanoConfig

keewano_sdk.initialize(KeewanoConfig(
    api_key=os.environ["KEEWANO_API_KEY"],
    app_version=APP_VERSION,          # no manifest to read it from — you must supply it
))
```

- Call `initialize()` **once, at startup**, before any report. It is idempotent (later calls are ignored), thread-safe, and **never raises** — a blank key or any internal failure leaves the SDK **inert and silent** apart from a log line.
- **Reports before `initialize()` are dropped** with a warning. Put `initialize` at the top of `main()` / the app entry point, not lazily in a screen.
- **`custom_event_set=` must be in this first call** — a later `initialize` is ignored.
- **Verify it started:** `keewano_sdk.get_install_id()` returns a GUID string, or `None` if the SDK is not running.
- **The SDK never throws, so mistakes are invisible unless logging is on.** Invalid arguments (blank name, negative count, bad A/B group, malformed entity id) are *dropped with a warning on the `keewano_sdk` logger*. If the app has no logging config, those warnings go nowhere useful. Make sure `logging.basicConfig(level=logging.WARNING)` (or equivalent) is in place at least in dev — it is the only feedback channel.
- Supply `app_version` from the build (`importlib.metadata.version("myapp")`, a `__version__` constant, PyInstaller-baked value) — otherwise the launch burst (sent on a project that is not generic) reports a blank version.
- **Exit flush:** `initialize` registers `atexit`, so a normal exit flushes. Short-lived scripts: call `keewano_sdk.flush()` or `keewano_sdk.shutdown()` at a known point. Anything not yet uploaded stays on disk and ships next run.
- **Data dir:** default is a per-user app-data dir, sub-keyed by API key. **Two processes on the same machine with the same API key collide** on it — give each its own `data_dir=`.
- Connectivity: the SDK uploads "whenever there is a network and data". It does not know about app pause; `report_app_pause/resume` are analytics events only.

### Server (many users per process)

```python
import os
from keewano_sdk import server_sdk as keewano, KeewanoServerConfig

keewano.initialize(KeewanoServerConfig(
    api_key=os.environ["KEEWANO_API_KEY"],
    persistent_storage=True,                    # only if data_dir survives restarts
    data_dir="/var/lib/<service>/keewano",
    custom_event_set=CUSTOM_EVENT_SET,          # if you use custom events
))

# in a handler, AFTER your own receipt validation:
keewano.report_in_app_purchase(entity_id, sku, price_usd_cents=499)
keewano.report_in_app_purchase_items_granted(entity_id, sku, [Item(...)])
```

- **`entity_id` first on every call.** Accepts a positive 64-bit `int`, a GUID/UUID `str`, or a `uuid.UUID`. `0`, negatives, `bool`, malformed strings and the all-zero GUID are rejected (and the event dropped).
- **It must be the *same id* the client passes to `set_entity_id`** (or `KeewanoConfig.entity_id`), mapped the same way — otherwise client and server events land on different users.
- `keewano.is_initialized()` is the health check.
- **`persistent_storage`:** `False` (default) for anything whose disk dies with the process (Kubernetes pod, container layer, read-only root, serverless): batches live in RAM, flush interval 15 s, shutdown spends up to 10 s uploading, a hard kill loses at most ~one interval. `True` only when `data_dir` is a real persistent volume (VM, bare metal, PV). Several processes may share one `data_dir` (each leases its own `worker-N` subdir), but **never share one `data_dir` between different services** — a neighbor's batches would be shipped into the wrong project.
- **Container/orchestrator:** keep `shutdown_timeout` below the termination grace period.
- Threads start on the **first event or `flush()`**, not in `initialize`. To ship a previous run's leftovers immediately at startup, call `keewano.flush()` right after `initialize()`.
- Batches are aggregated per user (flush at `flush_interval`, 50 KiB, or memory pressure). Call `keewano.flush(entity_id)` at the end of a request only if you prefer latency over aggregation for that user.
- **No consent gate, no UI/lifecycle/device events on the server.** If consent applies, gate in your own code *before* calling.
- Staging servers: set `test_user_name="staging"` (see [Isolating test traffic](#isolating-test-traffic)).

#### Forking servers

The SDK detects `fork()` — a child starts with a fresh empty engine and the parent alone uploads what it had. But `atexit` is **skipped** by `os._exit()`:

- **gunicorn / uvicorn:** `initialize` at import time works with or without `--preload`. Don't *report* in the master (e.g. `on_starting`); if you must, initialize in `post_fork`.
- **Celery prefork:** flush from the worker signal, or events from the last interval are lost:
  ```python
  from celery.signals import worker_process_shutdown
  @worker_process_shutdown.connect
  def _flush_keewano(**_):
      keewano.shutdown()
  ```
- **`multiprocessing` children:** `keewano.shutdown()` in a `try/finally` around the target.
- **Plain script in a container:** default `SIGTERM` kills without running `atexit`. Install `signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))`.

---

## Hard rules

1. **Never report IAP / ad / subscription revenue from an unvalidated client callback.** Validate server-side first. Preferred: report from the backend with `server_sdk` right after validation. Acceptable: report on the client only after the backend confirms.
2. **Report each revenue event from exactly one place.** Client *and* server reporting the same purchase double-counts revenue.
3. **Name the entity once per install**, with a real id (positive 64-bit int, valid GUID string or `uuid.UUID`), as soon as the user is known: `KeewanoConfig(entity_id=…)` on a generic project, `set_entity_id` otherwise. Switch entity with `reset_entity`, never by calling `set_entity_id` again. `set_user_id` is deprecated. Client only.
4. **Don't pass `disable_exception_tracking=True`** without a real reason — crash context is some of the most valuable signal. Use `log_error` for handled errors instead.
5. **Isolate test traffic** with separate dev and prod projects (different API keys per environment). `mark_as_test_user` / `test_user_name` is for people hitting the **prod** project — see [Isolating test traffic](#isolating-test-traffic).
6. **Same name = same thing, everywhere** — client and server.
7. **API key comes from the environment / config**, never a hardcoded literal in committed source. Never log it.
8. **Don't set `endpoint`** in production code. It's for integration testing against a staging ingress and must be HTTPS (the key travels as a header). `proxy_auth_bearer` likewise.

---

## Automatic — don't manually re-report

Only two things, both **client**-side:

- **Launch burst** during `initialize()`, on an `ANALYTICS` or `GAME_ANALYTICS` project: `APP_LAUNCH` (with `app_version`), platform, device type (manufacturer and model), OS name and version, RAM (omitted if unreadable), system language. Values that can't be determined are omitted, not zeroed. A generic project gets no launch burst, at `initialize()` or after a reset: its data follows the schema the app defines, so report any context you want explicitly.
- **Uncaught exceptions** — main thread (`sys.excepthook`) and worker threads (`threading.excepthook`) — with full stack trace (≤ 8,192 chars), persisted synchronously, chained to any previously installed hook. `KeyboardInterrupt`, `SystemExit`, `GeneratorExit` are not reported.

Everything else — clicks, windows, screens, pause/resume, connectivity, deep links, low memory, country, in-game language — you report yourself. The server SDK has **no** automatic events.

---

## Patterns by domain

### IAP
- Pair `report_in_app_purchase` + `report_in_app_purchase_items_granted`. Same `product_name` (the SKU, stable across versions).
- Price: **either** `price_usd_cents=` (integer) **or** `localized_price=` + `currency_code=`. Pick one shape project-wide.
- **Always use keyword arguments for the price.** The second positional parameter is `price_usd_cents`, so `report_in_app_purchase("gems_100", 4.99, "EUR")` is a bug (4.99 → invalid cents → dropped). Same trap on ads and subscriptions.
- **`report_in_app_purchase_items_granted` is not substitutable** by `report_items_exchange` with a location like `"iap_grant"`. Only the granted API carries `product_name`, which links items to revenue.
- Grants may be split over time (monthly pack: purchase once, grant daily).

### Subscriptions
- `report_subscription_revenue` on **every** charge (initial, trial→paid, each renewal). Same `package_name` always. Billing webhooks → `server_sdk` are the natural home.
- Perks per cycle → `report_subscription_items_granted`.

### Ads
- Scope: `report_ad_offered(placement, AdType.X)` → `report_ad_revenue(placement, …)` → `report_ad_items_granted(placement, items)`. Same `placement` across all three.
- `AdType`: `REWARDED=1`, `INTERSTITIAL=2`, `BANNER=3`, `PLAYABLE=4`, `OFFERWALL=5`.
- **Ad impression revenue is often sub-cent.** `revenue_usd_cents` is an integer — `0.5` cents can't be represented. Use `report_ad_revenue(placement, localized_revenue=0.005, currency_code="USD")`.
- Missing close = declined / failed. Valid story — don't fake.
- **`report_ad_items_granted` is not substitutable** by `report_items_exchange` — it carries the `placement` that links items to ad revenue.

### Items & virtual economy

**An "item" is anything countable that can be given to or taken from the user**: currencies (coins, gems), objects (sword, skin), stats (xp, score), depletable resources (life, energy, stamina, health, hunger), action counters (moves).

- `Item(name, count=1)`; `count` is `uint32` (`0…4,294,967,295`) — negative or larger drops the **whole event**. At most **512** items per event.
- `report_items_exchange(location, from_items=[…], to_items=[…])` = one transaction. Pure gain or loss → omit the missing side.
- `report_items_reset(location, items)` **sets** the balance (season reset, support correction, server snapshot). Not a delta.
- **`location` describes WHY, not direction.** `"gems_earned"` / `"gems_spent"` is redundant with `from_items`/`to_items`. Use the cause: `"level_win_reward"`, `"shop_purchase"`, `"booster_use"`, `"daily_bonus"`, `"energy_regen"`.
- **The reason must come from the caller.** A helper like `user.add_gems(n)` or `inventory.spend(coins=n)` can't know why. Either add a `reason` parameter and report inside the helper, or report at the call site. Never hardcode a generic location in the helper.
  ```python
  def add_gems(self, n: int, reason: str) -> None:
      self.gems += n
      keewano_sdk.report_items_exchange(reason, to_items=[Item("gems", n)])
  ```
- **IAP / ad / subscription grants never go through `report_items_exchange`.** Use the matching `*_items_granted` call.
- Server-authoritative economies: report from the service that mutates the balance (`server_sdk`), not from the client's optimistic UI.
- Examples beyond currencies: drink potion → `report_items_exchange("drink_potion", from_items=[Item("potion")], to_items=[Item("health", 50)])`; hunger tick → `from_items=[Item("hunger")]`; energy regen → `to_items=[Item("energy", 5)]`.

### Custom events

Workflow (`@keewano/codegen`, build-time only — run with `npx`, or `npm i -D @keewano/codegen` to pin the version; needs Node 20+ on the dev machine):

```bash
npx @keewano/codegen add LevelStart --type uint
npx @keewano/codegen add LevelWon   --type uint
npx @keewano/codegen add ScoreDelta           --type int     # signed int32
npx @keewano/codegen add DifficultyMultiplier --type float   # float32
npx @keewano/codegen --target python --code myapp        # writes myapp/keewano_custom_events.py
```

- The generated file lives **in the app's own package**, never inside `keewano_sdk/`. Commit it (or generate it as a build step).
- Pass `CUSTOM_EVENT_SET` to `initialize` (client: `KeewanoConfig(custom_event_set=…)`, server: `KeewanoServerConfig(custom_event_set=…)`) **in the first call, every run**.
- Call the generated functions: client `keewano_custom_events.report_level_start(5)`; server `keewano_custom_events.server_report_level_start(entity_id, 5)`. Use the reporter that matches the SDK you initialized — the other is dropped with a warning.
- **One typed value per event**: none, `int`, `uint`, `bool`, `float`, `str`, or a point (`x, y`). Need three values → probably three events. Run `npx @keewano/codegen --help` / see its README for the exact `--type` names.
- `int` and `float` take a signed or fractional value: `report_score_delta(-5)`, `report_difficulty_multiplier(1.25)`. `int` must fit int32 (`-2,147,483,648…2,147,483,647`). Python's `float` is 64-bit but the wire carries float32, so a magnitude past float32 (~3.4e38) is dropped like NaN/inf.
- **Append only.** Ids are `2500 + position`. Never reorder or delete from the middle; never hand-edit the generated file — it is overwritten in full on each run. Change the definitions and re-run codegen.
- Numeric payloads are **range-checked, not clamped**: out-of-range / NaN / empty string → event dropped with a warning. Round and bound first.
- Wire ids are internal — never surface them in UI, logs or docs.
- If the same events are also reported from a mobile/web client, keep **one** shared definitions file; the set's identity is a hash over it, so two drifting copies register as two schemas.
- Prefer the typed generated functions over reaching into `KeewanoCodegen` directly — app code should never call the bridge itself.
- Passing no set (`None`) is safe: it degrades to "no custom events". But calling generated reporters while the set isn't passed → events dropped.

### Tutorials
- `report_onboarding_milestone(name)` for the first-time experience. Fire once, when reached — not inside a per-frame tick / `paintEvent` / request handler without a guard.
- Later feature tutorials: a custom event `tutorial_<feature>_milestone` with a `str` value.

### Identity, consent, existing users
- Client: `set_entity_id(int | uuid-str | uuid.UUID)` at login (invalid input is dropped, not raised). With an id already set it keeps that id and logs a warning that names `reset_entity`.
- `KeewanoConfig(project_type=ProjectType.GENERIC)` is the default. On a generic project the entity is what the data is about: give it at init as `entity_id=` (`set_entity_id` doesn't replace it; `reset_entity(new_id)` switches entity under a new install id; a different config id than the stored one replaces it under the same install id). On `ANALYTICS` / `GAME_ANALYTICS` a config `entity_id` is ignored with an error logged; call `set_entity_id` instead.
- `reset_entity(new_id)` switches entity: new install id and data session, the new id from the first batch, launch burst again (only on a project that is not generic). On a generic project `reset_state()` is the wrong call to switch entity (it leaves no entity).
- `set_user_id` is deprecated in favor of `set_entity_id`; it issues a `DeprecationWarning` once per process, which Python's default filters hide outside `__main__` (`python -W default::DeprecationWarning app.py` shows it).
- Consent: `KeewanoConfig(require_user_consent=True)` + `set_user_consent(bool)`. Default is **off** — no gating, data uploads immediately. With it on, data is buffered to disk (≤ 50 MB cap) and nothing leaves until the user answers; `False` deletes the buffer from disk and memory and stops collection; the choice persists. Flipping the requirement `False → True` in a later release moves never-asked installs back to *Pending*; an actual user decision always wins. Wire the toggle directly to `set_user_consent`. The server SDK has no gate — gate yourself.
- Shipped app with an existing user base → `report_user_registered_before_sdk_integration(datetime(..., tzinfo=timezone.utc))` once (one-shot per install; past dates only; safe to call every launch). Client only.

### Errors
- Uncaught exceptions are auto-captured (client). `log_error(message)` for errors you catch and handle (failed save, network fallback). Don't re-log ones you re-raise. On the server there's no auto-capture: `keewano.log_error(entity_id, message)` for per-user failures worth seeing.

### Attribution & language
- `report_install_campaign(name)` as soon as attribution resolves.
- `report_game_language(code)` at start and whenever the in-game language changes (on a project that is not generic, the system language is already in the launch burst).
- `report_user_country(code)` when the app determines it independently.

### A/B testing
- `report_ab_test_group_assignment(test_name, group)` the moment the group is known. `group` must be **exactly one character with code point ≤ 255** — `"variant-b"` and `"€"` are silently dropped. Map variants to `"A"`, `"B"`, `"C"`.

---

## Windows and scenes

Nothing tracks these automatically, so decide a convention and apply it everywhere:

- **Scene** = a full-screen state of the app (main menu, level, map, lobby): `report_scene_loaded` / `report_scene_unloaded`.
- **Window** = anything layered on top (settings dialog, shop, inventory, confirm popup, pause overlay): `report_window_open` / `report_window_close`.

A reusable pattern — every exit path closes the window, including exceptions:

```python
from contextlib import contextmanager
import keewano_sdk

@contextmanager
def analytics_window(name: str):
    keewano_sdk.report_window_open(name)
    try:
        yield
    finally:
        keewano_sdk.report_window_close(name)
```

Framework hooks that cover *all* dismissal paths:

| Framework | Open | Close |
|---|---|---|
| Tkinter `Toplevel` | after creation / `<Map>` | `protocol("WM_DELETE_WINDOW", …)` **and** `<Destroy>` (Esc / X / code) |
| PyQt / PySide `QDialog`, `QWidget` | `showEvent` | `hideEvent` / `closeEvent` / `finished` signal |
| Kivy `Popup` / `ModalView` | `on_open` | `on_dismiss` |
| pygame / Arcade / Pyglet (custom state machines) | in the state's `enter()` | in `exit()` — one place per state manager, not per screen |
| Textual `Screen` | `on_mount` / `on_screen_resume` | `on_unmount` / `on_screen_suspend` |
| Terminal/CLI tools | per command or view entered | on return |

Non-standard clickable things (custom-drawn canvas buttons, 3D picks, menu items, keyboard shortcuts): `report_button_click("action_name")` — action verb, not widget name — at the single handler that performs the action, **not** at every binding that can trigger it.

Place integration helpers in the app's own package with neutral names (`myapp/analytics.py`, not `keewano_*.py` or anything under `keewano_sdk/`) — that namespace belongs to the SDK, and errors in your glue get blamed on it. (The codegen's own `keewano_custom_events.py` is the one exception: generated, not hand-written.) Consider a thin `analytics.py` that wraps the SDK once, so call sites are one-liners and the vocabulary lives in one place.

### Async and threads

Reporting is safe from any thread and from `async def` code: calls are non-blocking (the client hands off to a background thread; the server does no I/O on your thread), so there's no need for `run_in_executor` or `await`. Don't wrap each call in `try/except` — it never raises.

---

## Isolating test traffic

1. **Two Keewano projects, two API keys.** Dev/staging runs use the dev project key; release builds the prod key. Source from env / config (`os.environ`, settings module, a baked-in build constant), never hardcode both.
2. **`mark_as_test_user(name)`** (client) / **`KeewanoServerConfig(test_user_name=…)`** (server, tags every batch from that process) for people or servers using the **prod** project who shouldn't count — internal team, QA on release builds, a staging server pointed at prod.

Don't stack either on runs that already go to the dev project — it hides them from the dev dashboard.

Delivery is batched: on a quiet test app the first events can take a while to leave (client: background sender; server: up to `flush_interval`, 15–60 s). Call `flush()` / `shutdown()` when you want to see them now. Nothing is lost.

---

## Integration audit playbook

Grep these patterns, open the matched files, propose edits.

| Subsystem | Patterns | Suggest |
|---|---|---|
| **Init & config** | `keewano_sdk.initialize`, `server_sdk.initialize`, multiple init sites, init inside a function called repeatedly, hardcoded API key | One `initialize` at the entry point; key from env; `app_version`; `custom_event_set` in that call |
| **Logging** | no `logging.basicConfig` / `dictConfig`, `logging.disable(...)`, root logger at `ERROR` | Ensure the `keewano_sdk` logger surfaces warnings (drops are otherwise invisible) |
| **Report before init** | `report_*` reachable at import time or before `initialize` | Move `initialize` earlier |
| **Windows / dialogs** | `Toplevel`, `QDialog`, `Popup`, `ModalView`, `show()` / `exec()`, `Screen`, overlay classes, `pygame` state/menu classes | `report_window_open/close` via context manager / lifecycle hooks |
| **Scenes / screens** | scene/state managers, `switch_screen`, `set_screen`, `setCurrentWidget`, `current = "..."` | `report_scene_loaded/unloaded` in the one transition function |
| **Dynamic names** | f-strings / `%` / `.format` / `+` inside `report_*` calls; `window.title()` / widget text as a name | Stable literal; move the variable into a custom event value |
| **Buttons** | `command=`, `clicked.connect`, `on_press`, `on_click`, key bindings that trigger actions | `report_button_click("action")` in the action handler |
| **Lifecycle** | `focusOut/In`, `WM_TAKE_FOCUS`, `on_pause/on_resume`, window minimise/restore, `QEvent.ApplicationStateChange` | `report_app_pause` / `report_app_resume` |
| **Connectivity** | `requests.exceptions.ConnectionError` handlers, "offline mode" toggles | `report_internet_connected/disconnected` |
| **IAP** | `stripe`, `apple`/`google` receipt validation, `steam` microtxn, `paddle`, `/webhook`, `validate_receipt`, `purchase_complete` | Report after validation (prefer `server_sdk`); pair with `*_items_granted` |
| **Subscriptions** | `subscription`, `entitlement`, `renew`, `vip`, `premium`, billing webhooks | `report_subscription_revenue` per charge + `*_items_granted` |
| **Ads** | `AdMob`, `AppLovin`, `ironSource`, `rewarded`, impression/revenue callbacks | `report_ad_offered` → `report_ad_revenue(localized_revenue=…, currency_code="USD")` → `report_ad_items_granted` |
| **Tutorial / FTUE** | `tutorial`, `onboarding`, `first_run`, `has_seen_*`, `first_launch` | `report_onboarding_milestone` per step, once |
| **Levels / progression** | `level`, `stage`, `mission`, `wave`, win/lose handlers | `level_start(id)` + `level_won` / `level_lost` / `level_quit` custom events; economy inside |
| **Economy** | `add_coins`, `spend_gems`, `balance +=`, `-= cost`, inventory classes, energy timers, XP | `report_items_exchange` with a causal location; `report_items_reset` for snapshots |
| **Backend** | Flask/FastAPI/Django views for receipts, webhooks, rewards, inventory; Celery tasks | `server_sdk` with `entity_id` first |
| **Forking servers** | `gunicorn`, `celery`, `multiprocessing`, `os.fork`, container entrypoints | `atexit`-skipped paths → explicit `shutdown()` (see [Forking servers](#forking-servers)) |
| **Identity** | login, auth providers, `user.id` | `entity_id` in `KeewanoConfig` or `set_entity_id` once (client); same id on server calls |
| **Existing users** | stored `created_at` / signup date | `report_user_registered_before_sdk_integration` |
| **Attribution / language** | UTM / referrer params, i18n language switch | `report_install_campaign`, `report_game_language` |
| **A/B tests** | remote config, feature flags, experiment SDKs | `report_ab_test_group_assignment` with a one-char group |
| **Handled errors** | `except Exception:` that swallows | `log_error` |
| **Frozen / packaged apps** | PyInstaller, cx_Freeze, Nuitka, briefcase | `app_version` baked in; writable `data_dir` (not the bundle dir) |

### Custom events worth defining

- **Scope pairs** (both endpoints): `level_start` + `level_won` / `level_lost` / `level_quit`; `encounter_start` + outcome; `quest_started` + completion/abandonment.
- **Feature tutorial milestones**: `tutorial_<feature>_milestone` with a `str` value.
- **Single moments**: `enemy_killed(type)`, `boss_defeated(name)`, `booster_used(type)`, `character_selected(name)`, `difficulty_chosen(level)`, `friend_invited`, `guild_joined`.

One value, always.

### Order for a fresh integration

1. `pip install keewano-sdk`, env-based API keys, dev/prod project split.
2. `initialize` at the entry point (with `app_version`, logging on); confirm `get_install_id()` is a GUID.
3. Name the entity (`entity_id=` in the config, or `set_entity_id` at login); existing users back-filled.
4. Run a session against the dev project; confirm events land.
5. Scenes, then dialogs/windows, then button clicks.
6. IAP — highest revenue signal; decide client vs server reporting.
7. FTUE milestones.
8. Virtual economy.
9. Ads + subscriptions if applicable.
10. Custom events via codegen.
11. Attribution, language, A/B tests.
12. Server SDK for the backend (forking/shutdown handled).
13. Run a session, read the stream. Does it tell a story?

---

## Anti-patterns to flag

- **No logging configured**, so every dropped event is invisible.
- **`initialize` skipped, late, or in a path that may not run** — all earlier reports are dropped.
- **`initialize` called repeatedly with different configs**, or `custom_event_set` added in a second call (ignored).
- **Blank / missing API key** (`os.environ.get("KEY", "")`) — the SDK silently stays inert.
- **Hardcoded API key** in source, or both dev and prod keys committed.
- **UI never instrumented** — Python has no auto-tracking; a client app with only the launch burst (or, on a generic project, no automatic events at all) has no story.
- **Windows without a closer**, or a closer outside `finally` / the real close hook.
- **Widget text / titles / translated strings as names**, or dynamic ids in names (`f"level_{n}"`, `"buy_" + sku`).
- **Mismatched IDs in a scope pair** (`"shop"` vs `"store"`, `level_start(5)` vs `level_won(7)`).
- **Positional price/revenue arguments** (`report_ad_revenue(p, 0.005, "USD")`) — the 2nd positional is `*_usd_cents`.
- **`revenue_usd_cents` for ad impressions** (sub-cent revenue lost).
- **Direction in item-exchange locations** (`"gems_earned"`, `"life_spent"`).
- **Generic economy helpers with a hardcoded location** and no caller-supplied reason.
- **`report_items_exchange` used for IAP / ad / subscription grants.**
- **`report_items_reset` used as a delta.**
- **Revenue reported from an unvalidated client callback**, or from both client and server.
- **Negative / fractional / > uint32 counts or amounts** (event silently dropped), or an `Item` list over 512 entries.
- **Manual repetition counters** in custom event values.
- **Pre-aggregated summary custom events.**
- **Reordered or middle-deleted entries in the codegen definitions**, a hand-edited `keewano_custom_events.py`, or generated code placed inside `keewano_sdk/`.
- **Calling `server_report_*` after the client `initialize`** (or vice versa) — dropped.
- **A/B `group` longer than one character**, or code point > 255.
- **Onboarding milestones fired from a loop / tick / handler without a guard** — without dedupe.
- **`set_entity_id` with different ids over time** (use `reset_entity` to switch), **calling the deprecated `set_user_id`**, or an id that differs from what the server reports for the same user.
- **Server: `entity_id` that is `0`, negative, a `bool`, or an all-zero GUID.**
- **Server: reporting in the gunicorn master**, Celery prefork or `multiprocessing` workers without `shutdown()`, or a plain container script without a SIGTERM handler — last events lost.
- **Server: `persistent_storage=True` on ephemeral disk**, a `data_dir` shared across different services, or `shutdown_timeout` longer than the orchestrator's grace period.
- **Two client processes on the same machine and API key sharing the default `data_dir`.**
- **`disable_exception_tracking=True`** without a clear reason.
- **Manual reports of auto-captured events** (launch, uncaught exceptions).
- **`mark_as_test_user` / `test_user_name` on runs already routed to the dev project.**
- **Relying on `HTTPS_PROXY` / `NO_PROXY`** — ignored since 2.0.0.
- **`endpoint` / `proxy_auth_bearer` set in production**, or a plaintext `http://` endpoint.
- **Personal data inside labels.**
- **Customer-side integration files named `keewano*`** or placed under `keewano_sdk/`.

---

## Pointers

- Docs: <https://docs.keewano.com/sdks/python-sdk>
- Package: <https://pypi.org/project/keewano-sdk/>
- Codegen: <https://github.com/Keewano/keewano-codegen> (`npx @keewano/codegen`)
- Dashboard: <https://app.keewano.com>
