# Athena AI v8 Modular

## Quick start (PowerShell, safe start)

```powershell
cd C:\Users\polan\OneDrive\Desktop\AthenaAi_v8_modular
scripts\setup.cmd
$env:PO_PRESET="SAFE"          # SAFE | TEST | AGGRESSIVE
$env:PO_AUTO_TRADE="0"          # start observer-only first
py run_bot.py
```

Then enable live auto-trade intentionally:

```powershell
$env:PO_AUTO_TRADE="1"
$env:PO_LOOP="1"
py run_bot.py
```

Or use legacy CMD helper:

```cmd
scripts\run_bot.cmd
```

One-command safe launcher (preflight -> observer -> canary -> controlled session):

```cmd
scripts\safe_run.cmd
```

## Structure

- `bot/core.py` — orchestrator/runtime loop
- `bot/super_strategy.py` — adaptive strategy profiles
- `bot/risk_engine.py` — risk + bankroll controls
- `bot/execution_engine.py` — journal/perf tracking
- `bot/learning_engine.py` — ML + calibration layers

## Config

- Copy `.env.example` values into your environment/cmd session.
- New preset loader: `PO_PRESET=SAFE|TEST|AGGRESSIVE` (default SAFE).
- Safety knobs: `PO_GLOBAL_COOLDOWN_SEC`, `PO_MAX_CONSEC_FAILS`, `PO_MAX_FAILS`, `PO_MAX_DD_R`.
- Observability outputs: `PO_EVENT_JSONL_PATH` (default `runtime/events.jsonl`), `PO_SQLITE_PATH` (default `runtime/trades.db`).
- Main dependency list: `requirements.txt`
- Dev tools/tests: `requirements-dev.txt`

## Tests

```cmd
py -m pytest
```


## New modules added
- `athena/execution/pocketoption_adapter.py` (broker adapter layer)
- `athena/risk/mode_ladder.py` (mode escalation/de-escalation)
- `athena/ops/model_health_dashboard.py` (model ranking/health)
- `athena/core/asset_commander.py` (asset rotation v2)
- `athena/research/pipeline.py` (backtest + optimizer pipeline)
- `athena/ops/deploy_guardrails.py` (paper/demo/live promotion checks)
- `athena/research/replay_simulator.py` (session replay + A/B compare)
- `tools/replay_runner.py` (CLI replay tool)
- `athena/research/journal_export.py` (SQLite -> replay JSONL export)
- `tools/export_replay.py` (CLI export tool)
- `athena/ops/report_generator.py` (daily/weekly KPI report)
- `tools/report_runner.py` (CLI report tool)
- `athena/ops/config_registry.py` (config snapshots + rollback)
- `tools/config_ctl.py` (CLI config versioning)
- `athena/ops/canary_mode.py` (small-stake promotion gate)
- `athena/ops/rollback_guard.py` (auto-rollback decision)
- `athena/ops/metrics_exporter.py` (session metrics JSON export)
- `tools/ops_check.py` (CLI rollback check)
- `athena/data/data_quality.py` (data quality scoring)
- `athena/research/ab_gate.py` (candidate-vs-baseline promotion gate)
- `tools/ab_gate.py` (CLI A/B gate)
- `athena/ops/alert_router.py` (runtime alert buffering/routing)
- `athena/core/session_scheduler.py` (trade session windows)
- `athena/models/strategy_catalog.py` (named strategy presets)
- `athena/research/feature_selection.py` (feature ranking helpers)
- `athena/models/drift_monitor.py` (distribution drift checks)
- `athena/ops/kpi_targets.py` (KPI target assessment)
- `athena/execution/retry_policy.py` (transient retry decision helper)
- `athena/execution/order_journal.py` (JSONL order log)
- `athena/ops/runtime_flags.py` (runtime feature toggles)
- `athena/research/regime_lab.py` (regime-level performance lab)
- `athena/models/threshold_scheduler.py` (mode-based threshold scheduling)
- `athena/ops/heartbeat_tasks.py` (ops heartbeat checklist)
- `athena/data/cache_store.py` (file-backed cache)
- `athena/research/scenario_runner.py` (scenario stress runner)
- `athena/ops/incident_log.py` (incident/audit trail)
- `athena/models/online_calibrator.py` (stream probability calibration)
- `athena/research/equity_curve.py` (equity + drawdown utilities)
- `athena/ops/perf_snapshot.py` (performance snapshot writer)
- `athena/research/monte_carlo.py` (path-risk simulation)
- `athena/ops/changelog_writer.py` (change log utility)
- `athena/models/model_registry.py` (model metadata/activation)
- `athena/ops/healthcheck_report.py` (runtime health checks)
- `athena/research/bootstrap_ci.py` (bootstrap confidence intervals)
- `athena/ops/feature_flags_file.py` (file-backed feature flags)
- `athena/ops/run_manifest.py` (run metadata manifest)
- `athena/research/experiment_tracker.py` (experiment log + top EV lookup)
- `athena/ops/cost_tracker.py` (API/cost accounting helper)
- `athena/research/regression_suite.py` (KPI regression validation)
- `athena/ops/rolling_metrics.py` (rolling WR/avgR tracker)
- `athena/research/edge_estimator.py` (breakeven/edge math helpers)
- `athena/research/label_quality.py` (labeling/noise diagnostics)
- `athena/ops/session_notes.py` (session note logging)
- `athena/ops/safety_locks.py` (manual/automatic lock states)
- `athena/research/param_sweeper.py` (generic parameter sweeps)
- `athena/ops/checkpoint_store.py` (checkpoint snapshots)
- `athena/research/rolling_validation.py` (rolling-window validation)
- `athena/ops/uptime_monitor.py` (runtime uptime telemetry)
- `athena/research/winloss_streaks.py` (streak analytics)
- `athena/research/trade_timing.py` (hour-bucket and heatmap helpers)
- `athena/ops/text_report.py` (plain text report builder)
- `athena/models/probability_guard.py` (probability safety helpers)
- `athena/ops/state_store.py` (generic JSON state persistence)
- `athena/research/portfolio_stress.py` (portfolio shock/stress utility)
- `athena/ops/cadence_controller.py` (adaptive trade cadence controller)
- `athena/ops/signal_audit.py` (signal decision audit log)
- `athena/research/confusion_matrix.py` (classification confusion utility)
- `athena/data/time_index.py` (time bucket alignment helpers)
- `athena/ops/csv_logger.py` (lightweight CSV event logger)
- `athena/models/vote_aggregator.py` (weighted vote + consensus helpers)
- `athena/ops/rate_limiter.py` (runtime request/trade rate limiting)
- `athena/research/session_split.py` (sequential train/test split)
- `athena/ops/env_loader.py` (light .env loader)
- `athena/ops/jsonl_utils.py` (JSONL append/read helpers)
- `athena/research/metrics_math.py` (precision/recall/F1 helpers)
- `athena/ops/sla_monitor.py` (execution SLA checks)
- `athena/research/expectancy.py` (expectancy math)
- `athena/ops/snapshot_ring.py` (in-memory rolling snapshots)
- `athena/research/rolling_sharpe.py` (risk-adjusted return metric)
- `athena/research/outlier_filter.py` (outlier clipping/trimming helpers)
- `athena/ops/rotation_log.py` (asset rotation event log)
- `athena/research/risk_of_ruin.py` (risk-of-ruin proxy estimator)
- `athena/ops/promo_gate.py` (promotion threshold gate)
- `athena/ops/recovery_playbook.py` (incident recovery steps)
- `athena/research/calibration_error.py` (Brier/ECE calibration metrics)
- `athena/ops/degradation_monitor.py` (performance degradation detector)
- `athena/research/regime_stability.py` (regime flip/stability metrics)
- `athena/research/threshold_tuner.py` (probability threshold tuner)
- `athena/ops/decision_trace.py` (decision trace logger)
- `athena/core/auto_trader.py` (auto-trade orchestration)
- `athena/models/direction_policy.py` (model/fallback direction policy)
- `athena/risk/kill_switch.py` (reject+drawdown hard lock)
- `athena/execution/result_settlement.py` (pending expiry settlement tracker)
- `athena/ops/sqlite_journal.py` (SQLite trade journal)
- `athena/models/probability_provider.py` (smoothed probability provider)
- `athena/risk/session_guard.py` (session-level trade/loss guard)
- `athena/ops/sqlite_exporter.py` (SQLite journal exporter)
- `athena/ops/run_summary.py` (run outcome summary)
- `athena/tools/export_sqlite_journal.py` (CLI export tool)
- `athena/execution/settlement_resolver.py` (expiry settlement resolver hook)
- `athena/risk/stake_policy.py` (adaptive bounded stake sizing)
- `athena/models/signal_bridge.py` (model probability bridge point)
- `athena/research/wr_confidence.py` (Wilson WR confidence interval)
- `athena/core/probability_pipeline.py` (signal-to-probability pipeline)
- `athena/ops/live_guardrails.py` (execution quality guardrails)
- `athena/execution/outcome_sampler.py` (probability outcome sampler)
- `athena/execution/settlement_reconcile.py` (pending trade reconciliation)
- `athena/ops/runbook.py` (safe-run step generator)
- `athena/tools/runbook.py` (CLI runbook printer)
- `athena/ops/preflight.py` + `athena/tools/preflight_check.py` (preflight validation)
- `athena/ops/promotion_gate.py` + `athena/tools/promotion_gate.py` (promotion gate CLI)
- `athena/data/multi_asset_loader.py` (multi-asset HistData ingestion)
- `athena/research/full_backtest.py` (multi-asset backtest + walkforward summary)
- `athena/tools/full_backtest.py` (one-command report runner)
- `athena/ops/report_gate.py` (promotion gate evaluator for backtest report)
- `athena/tools/gate_full_backtest.py` (CLI pass/fail gate)
- `athena/models/artifact_registry.py` (model artifact metadata registry)
- `athena/models/feature_schema.py` (feature schema save/validate)
- `athena/tools/artifact_check.py` (artifact + schema preflight check)
- `athena/models/model_zoo.py` (LogReg + LightGBM + XGBoost trainers)
- `athena/tools/train_model_zoo.py` (CLI multi-model trainer)

`run_bot.py` now boots the modular runtime path.
