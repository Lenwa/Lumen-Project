# Lumen background reviewer and cue cards

The reviewer examines bounded completed conversation sources, retains
attributed decisions and evidence references, and prepares compact cue cards
for later turns. Source acquisition, review, storage, and cue delivery are
separate operations. A cue offers evidence for consideration.

Use Python 3.11 or later. The primary entry points are:

```console
python -B tools/conversational-cues/pilot.py --help
python -B tools/conversational-cues/attention.py --help
python -B -m unittest discover -s tests
```

Install observer dependencies with `python -m pip install -r requirements.txt`.
The fixtures exercise review and composition without a model connection.
To run a live reviewer, supply `--config /path/to/reviewer.json` with your own
runtime directory, source registration, research settings and config, Workspace
binding, and native model host. The configuration fields consumed by
`Pilot.__init__` and the relevant lane are documented in the source. The
continuation checker feeds completed-turn metadata. Hook entry points in
`scripts/hooks` load cues and handoffs from an authorized local setup.

This is a source release. Live configuration, transcripts, cue cards with
private content, databases, model credentials and machine registrations are
provided by the operator. The independent `tam-pipeline` branch contains the
admission pipeline. No repository-wide reuse license has been selected.
