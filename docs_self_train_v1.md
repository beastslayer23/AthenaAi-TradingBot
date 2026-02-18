# Athena Self-Train v1

## What it does
`athena.tools.self_train_v1` creates a **candidate brain** from current datasets and only promotes it when strict gates pass.

### Gates
- Minimum settled live samples in `runtime/trades.db` (`--min-settled`, default 50)
- Both assets must be robust (`is_robust=True` from walk-forward)
- Candidate average EV must improve over previous production score (`--min-improve-ev`)

## Run manually
```bat
cd C:\Users\polan\OneDrive\Desktop\AthenaAi_v8_modular
py -m athena.tools.self_train_v1 --update-env --env-path .env
```

## Convenience script
```bat
scripts\auto_learn.cmd
```

## Outputs
- Candidates: `Artifacts/self_train_v1/candidates/<timestamp>/...`
- Promoted production: `Artifacts/self_train_v1/production/...`
- Promotion score/manifest: `Artifacts/self_train_v1/production/score.json`

## Optional env tuning on promotion
With `--update-env`, the tool updates:
- `PO_ENTRY_MIN_PROB`
- `PO_ENTRY_DEAD_ZONE`

based on average of EURUSD/GBPUSD selected thresholds.
