# Athena 20K+ Roadmap

Current direction: expand as a modular trading system, not a monolith.

## Milestones

1. Core runtime + adapters (2k lines)
2. Model lab (4k lines)
3. Risk/rules engine (3k lines)
4. Execution/routing/retries (3k lines)
5. Research suite (4k lines)
6. Ops dashboards + reporting + alerting (2k lines)
7. Tests/sim harness/integration (3k lines)

Target total: 21k+ lines with maintainable architecture.

## Next tasks
- Wire `athena/*` modules into `run_bot.py`
- Move runtime pieces from `AthenaAiv8.py` into `athena/core`
- Add broker adapter interface with PocketOption adapter
- Add sqlite analytics report generator
- Add candidate-vs-baseline replay gate in deployment flow
- Add integration harness for session-level smoke/regression checks
