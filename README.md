# Keewano Python SDK

This is the official Keewano SDK for Python. It enables seamless integration of KeewanoDB into your
Python applications, services and devices. You can use the SDK while storing data in KeewanoDB: its compact data format and
background processing let your application run smoothly under big data loads and with minimal
hardware requirements. KeewanoDB stores the data in an AI-native format and provides your
applications and agents with an agentic database, temporal memory and dynamic capabilities in one
place.

Learn more about querying data with [MCP](https://docs.keewano.com/analytics/mcp-for-agents),
[SQL](https://docs.keewano.com/sql-query-studio/guide) and
[LUA](https://docs.keewano.com/lua-scripting/guide).

## Getting started

Requires Python 3.8+; the SDK has no runtime dependencies.

```bash
pip install keewano-sdk
```

```python
import keewano_sdk
from keewano_sdk import KeewanoConfig

keewano_sdk.initialize(KeewanoConfig(api_key="YOUR_KEEWANO_API_KEY", app_version="1.0.0"))

keewano_sdk.set_entity_id(1234567890)                          # your account, device or unit id
keewano_sdk.report_onboarding_milestone("device_provisioned")
keewano_sdk.report_in_app_purchase("pro_monthly", price_usd_cents=999)
```

Events are batched, persisted to disk and uploaded on a background thread, so the same code runs in
a desktop tool, a kiosk, an edge gateway or a background worker. Reporting on behalf of many
devices, users or accounts from one backend process (an IoT ingestion service, a billing backend)?
Use the server-side SDK:

```python
from keewano_sdk import server_sdk as keewano, KeewanoServerConfig

keewano.initialize(KeewanoServerConfig(api_key="YOUR_KEEWANO_API_KEY"))
keewano.report_in_app_purchase(account_id, "storage_100gb", price_usd_cents=499)
```

## Install with AI

We also provide an optional [Claude Code skill](skill/) to help you with the integration. Copy it
into a skills directory as a folder named `keewano-python-sdk` and restart Claude Code:

```bash
mkdir -p ~/.claude/skills && cp -r skill ~/.claude/skills/keewano-python-sdk
```

## Documentation

For comprehensive guides, API references and further details on integrating the Keewano SDK into
your projects, visit our [Documentation Site](https://docs.keewano.com/sdks/python-sdk).

## License

[Apache License 2.0](LICENSE.md).
