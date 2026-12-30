# Ceta Research Python client

To use the API from your own Python project, install the client from a local
checkout of [backtests](https://github.com/ceta-research/backtests). Use a
virtual environment with Python 3.10 or later. Run these commands from the
repository root.

```bash
python -m pip install .
python -I -c "from cr_client import CetaResearch"
```

The second command checks the installed client without reading the local
source or making a request. The client depends on `requests`. To run the
backtests themselves, follow the [backtest setup](https://github.com/ceta-research/backtests#quick-start).

Set `CR_API_KEY` in your environment before calling the API. For example,
you can list the available schemas with this code.

```python
from cr_client import CetaResearch

client = CetaResearch()
print(client.list_schemas())
```

See the [API examples](https://github.com/ceta-research/backtests#api-surface)
for SQL queries and downloads.

## Changelog

### 0.1.0 (unreleased)

The first local package uses the same `cr_client.py` as the backtests.
It includes the data catalog, SQL queries, code execution and projects.
Existing imports and `TS_API_KEY` still work.
