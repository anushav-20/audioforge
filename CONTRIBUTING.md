# Contributing

## Workflow

1. Create a branch from `main`: `feat/parquet-manifests`, `fix/lease-renewal`, `docs/readme`.
2. Make your change with tests.
3. Run the checks below. They are what CI runs.
4. Open a pull request using the checklist.

Commit messages follow [Conventional Commits](https://www.conventionalcommits.org/): `feat: add parquet manifests`, `fix: renew lease before long stages`.

```bash
ruff check .
PYTHONPATH=. pytest -q          # needs ffmpeg and ffprobe on the PATH
python scripts/demo.py          # end-to-end smoke test
```

## Where does my code go?

| You're adding…                       | Put it in                                                   |
| ------------------------------------ | ----------------------------------------------------------- |
| A pipeline stage                     | `app/pipeline.py` (`STAGES`, `QUEUE_OF`, `STAGE_FN`)        |
| Audio signal processing              | `app/audio.py`                                              |
| An endpoint                          | `app/routers/` (thin) + logic in a module                   |
| A call to an AI API                  | `app/providers.py`, wrapped in `call_provider`              |
| A background task                    | `worker/tasks.py` (idempotent, calls a function in `app/`)  |
| A metric                             | `app/collector.py`                                          |
| Dashboards and alerts                | `infra/grafana`, `infra/prometheus`                         |

## Conventions

- **Idempotence:** delivery is at-least-once. Anything a worker does must be safe to repeat.
- **Stages:** return a JSON-serialisable dict (the checkpoint), `raise Reject(reason)` for "not usable", let transient errors propagate.
- **Memory:** never read a whole audio file into memory; stream through FFmpeg in blocks.
- **Subprocesses:** build argument lists, never shell strings; always set a timeout when the call can block.
- **Errors:** raise `ApiError(status, code, message)`; clients rely on the `{error: {code, message}}` shape.
- **Tests:** use the synthetic audio helpers in `app/synth.py`; no real recordings in the repository.

## Pull request checklist

- [ ] `ruff`, `pytest` and the demo pass
- [ ] New behaviour has tests, including the failure path
- [ ] New stages checkpoint correctly and are idempotent
- [ ] New endpoints declare a role with `Depends(require(...))`
- [ ] Docs updated (README, `docs/`, `CHANGELOG.md`)
