# Lumen TAM admission pipeline

This source snapshot contains durable intake, the Trigger Sidecar, Coupling and
TAM authorization, append-only SQLite history, and admission readback. The file
entry point is `python -m scripts.ingest_handoff --help`. The optional HTTP
adapter is `lumen_core.api.create_api_server`. It binds to loopback and trusts
the local authentication proxy for caller identity.

Use Python 3.11 or later on Windows. Install the runtime dependencies with
`python -m pip install -r runtime/local-tam/requirements.txt`.

## Verify locally

From the repository root, run:

```console
python -B -m unittest discover -s tests
```

These tests create fresh temporary SQLite databases, cover receipt retention,
queue control and rejection before an archive write, and require no account
or signing material. The vendored TAM test sources are retained separately.

Signed admission requires an operator-provisioned trust bootstrap matching the
configured pin, a signed standing delegation, and a corresponding private
admission key. See `tam/bootstrap.py` and `coupling/standing_history/runtime.py`
under `runtime/local-tam` for the trust and argument contracts. A clean checkout
can validate and reject malformed input but cannot admit authorized records
until provisioned. Historical SQLite schemas, test policy fixtures and trust
fingerprints are included. Deployment trust documents, signing keys and archive
data are supplied separately by the operator.

The background reviewer and cue cards are maintained on the
`background-reviewer` branch. No repository-wide reuse license has been selected.
