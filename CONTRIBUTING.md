# Contributing to the Keewano Python SDK

How to build and test the SDK itself. None of this is needed to use it.

## Prerequisites

- **Python 3.8+**. That is the oldest version the SDK supports, and nothing but review catches a
  newer language feature, so keep to what 3.8 accepts.
- The development tools, pinned in `requirements-dev.txt` (the SDK itself has no runtime
  dependencies):

  ```bash
  pip install -r requirements-dev.txt
  ```

## Project layout

```
<repo directory>/
├── pyproject.toml
├── keewano_sdk/
│   ├── __init__.py               # public API exports
│   ├── sdk.py                    # public API + init + exception hooks + atexit flush
│   ├── server_sdk.py             # server-side API: report_*(entity_id, ...) for many users
│   ├── config.py                 # KeewanoConfig, KeewanoServerConfig
│   ├── item.py, ad_type.py       # public value types
│   └── internal/                 # engine (not part of the public API)
│       ├── dispatcher.py         # double-buffered batching + upload thread
│       ├── server_dispatcher.py  # server engine: per-user batches, LRU, ordered upload
│       ├── work_dir_lease.py     # per-process leased work dirs under a shared data_dir
│       ├── encoding.py           # event encoders shared by both engines
│       ├── batch.py / serializer.py     # .kwub batch format
│       ├── buffer.py / guid.py          # byte-exact wire encoding
│       ├── network.py            # HTTP transport (K-* headers, kept-alive http.client)
│       ├── storage.py            # durable identifiers / consent
│       ├── environment.py        # host/device introspection for the launch burst
│       ├── paths.py              # default per-user data directory
│       ├── events.py             # permanent predefined event IDs
│       └── consent.py            # consent state enum
├── sample/main.py                # runnable example
├── sample/server_main.py         # runnable server-side example
├── tests/                        # unit tests, including the wire-format regression tests
├── skill/                        # optional Claude Code skill (keewano-python-sdk)
├── docs/                         # user-facing guides (published to docs.keewano.com)
└── docs-internal/                # wire format, codegen contract, internal settings
```

## Building & testing

```bash
python -m unittest discover -s tests    # run the unit tests
black --check keewano_sdk tests sample  # formatting (black keewano_sdk tests sample to write)
flake8 keewano_sdk tests sample         # lint
python -m build                         # build the wheel/sdist (needs the `build` package)
```

CI runs the same tests under `pytest --cov=keewano_sdk`, plus black and flake8, on every push.

## Using a local build in an app

To run an app against the source in this repository instead of a published wheel, put the package
directory on your path:

```bash
PYTHONPATH=/path/to/python-sdk python your_app.py
```

Or install it in editable mode so imports resolve everywhere in the environment:

```bash
pip install -e /path/to/python-sdk
```
