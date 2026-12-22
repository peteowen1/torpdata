# CLAUDE.md

**torpdata** is a data-only repository (no R package code). It stores processed AFL data as parquet files in GitHub releases (managed by `piggyback`). Workflow diagrams and detail: [ARCHITECTURE.md](ARCHITECTURE.md).

`source/` holds year-by-year intermediates (`afl_teams_YYYY.parquet`, `match_events_YYYY.parquet`) read by `scripts/build_blog_data.R`; `blog/` holds the aggregated parquets that go to R2. The `data/` folder is gitignored local cache, auto-detected by `torp::get_local_data_dir()`.

## Releases

Each data type has its own release tag (`gh release list --repo peteowen1/torpdata`). Collection is `torp/data-raw/01-data/`; upload is torp's `save_to_release()`; download is `torp::load_*()` (or `torp::download_torp_data()` for offline). The trained models (per-stat GAMs and the core EP/WP/shot/match models) are released via torpmodels' `stat-models` and `core-models` tags, not here.

**Release dates lie:** `release.createdAt` is when the tag was created, not when assets were uploaded. Check asset-level freshness:

```bash
gh -R peteowen1/torpdata release view pbp-data --json assets \
  --jq '[.assets[] | {name: .name, updated: .updatedAt}]'
```

## Workflows

- **`daily-data-release.yml`**: a multi-cron schedule tied to AFL game end times Thursday-Monday (each check is a cheap ~30s no-op via `has_new_games()` when nothing is new), plus a 2:00 AM AEST safety-net cron. Manual dispatch takes `force_release` and `rebuild_aggregates`. It runs `run_daily_release()` (sourced from torp's `data-raw/01-data/daily_release.R`, not exported), which returns `'full'`, `'team_only'` or `'none'`. R writes `release_done=true|false` to `$GITHUB_OUTPUT` via `cat(file=Sys.getenv('GITHUB_OUTPUT'))` (not stdout, which `devtools::load_all()` contaminates); verification and summary steps are gated on it, and a verified release dispatches `ratings-trigger` to torp. Off-season it skips gracefully.
- **`lineup-predictions.yml`**: Wed/Thu evenings and Friday morning AEST. `has_new_team_data()` detects new lineups, a team-only release follows, then `ratings-trigger` goes to torp for predictions with lineups.
- **`build-blog-data.yml`**: runs on a `blog-trigger` dispatch from torp or by hand; runs `scripts/build_blog_data.R` and uploads to Cloudflare R2. Off-season it does not fire on its own: run it after changing the workflow or its outputs (`gh workflow run build-blog-data.yml --ref main`).
- **`lineup-snapshots.yml`**: hourly or manual. Appends every changed AFL team list (raw and parsed) to the `teams-snapshots` release for matches starting between 6 hours back and 8 days ahead. Scheduled runs first call `.github/scripts/lineup_gate.sh`, which skips the R install when no match starts between 12 hours back and 9 days ahead.

## Cloudflare R2

Blog data goes to the `inthegame-data` R2 bucket under `afl/` via `.github/scripts/r2_upload.sh` (wrangler, six files at a time, up to 3 attempts each), called by `build-blog-data.yml`. Secrets: `CLOUDFLARE_R2_TOKEN` and `CLOUDFLARE_ACCOUNT_ID` (repo settings). The script and workflow are the source of truth for the file set; notes the code does not state:

- **Name rename at build:** `build_blog_data.R` reads the `torp_`-prefixed release assets (e.g. `source/torp_ratings.parquet` from `ratings-data`) and writes unprefixed blog/R2 names (`ratings.parquet`). Names do not match across that boundary.
- **Row-group layouts exist for the blog's range reads:** `*-by-player.parquet` copies of `game-logs`, `game-stats` and `shots` (sorted by player_id, row groups of up to 1,500 rows that never split a player, for /afl/player; torpdata#112), and `ratings-by-season.parquet` / `game-stats-by-season.parquet` (same rows, sorted by season, one row group per season with min/max statistics, for /afl/player-ratings' first read; torpdata#119). `ratings-latest.parquet` is one row per player at the latest round (torpdata#92); `ratings-season-latest.parquet` is one row per player, season and club (the team page roster).
- **`team-strength.parquet`** (for the blog's browser finals sim; mirrors panna's `wc2026_team_strength.parquet`): one row per team with `torp`, the match-GAM `residual_mean`/`residual_se` (taken from `prepare_sim_data()`'s `sim_teams`, the same call `season_sim.R` makes first, so it cannot diverge from the R sim; no `simulate_afl_season()` run is needed, torpdata#129), and two display-only Bradley-Terry columns, `bt_results`/`bt_results_se` (glm on this season's completed games) and `bt_model` (cross-entropy BT on the model's predicted `home_win_prob`, mirroring `panna::fit_bt_ratings()`). Built in `build_blog_data.R` in its own `tryCatch`, independent of the season-sim block. **Needs `torpmodels` installed in CI** (in `build-blog-data.yml`'s package list) or `.extract_team_residuals()` silently degrades to all-zero residuals.
- **`chain-summary-<season>.parquet`** (torpdata#131, the blog's Chain Finder): one row per possession chain, written by `scripts/build_afl_chains.R` from the season's chain-events using `scripts/chain_summary.R`; sorted by `team`, one row group per club. Every rule copies the blog's own code (chain team, points, net points, fast break from `chain-viz.js`; turnover blame and `points_from_turnover` from `scripts/build-afl-turnover-points.mjs`) and reproduces the Turnovers tab exactly. Chain-boundary copy rows are dropped first, so its chain and turnover counts are the blog viewer's, not raw chain-events'. Optional: a failed check deletes the file and warns.
