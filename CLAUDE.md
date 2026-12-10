# CLAUDE.md

## Overview

**torpdata** is a data-only repository — no R package code. It stores processed AFL data as parquet files via GitHub releases (managed by `piggyback`).

See [ARCHITECTURE.md](ARCHITECTURE.md) for full documentation, Mermaid diagrams, and workflow details.

## Structure

`source/` holds year-by-year intermediates (`afl_teams_YYYY.parquet`, `match_events_YYYY.parquet`) read by `scripts/build_blog_data.R`; `blog/` holds the aggregated parquet files that go to R2.

## Release Tags

Each data type has its own GitHub release tag:
- `pbp-data`, `chains-data`, `ep_wp_chart-data`
- `fixtures-data`, `player_stats-data`, `player_details-data`
- `player_game-data`, `results-data`, `xg-data`, `teams-data`
- `predictions`, `ratings-data`, `team_ratings-data`
- `player_game_ratings-data`, `player_season_ratings-data`
- `weather-data`, `injury-data`, `retrodictions`, `reference-data`
- `player_stat_ratings-data`, `player_skills-data`, `psr-data`

(The per-stat GAMs — 84 as of 2026-09-27, count drifts as stats are added — and
core EP/WP/shot/match models are released via torpmodels' `stat-models` and
`core-models` tags, not stored here.)

## How Data Gets Here

1. **Collection**: `torp/data-raw/01-data/` scripts scrape and process AFL data
2. **Upload**: `save_to_release()` in torp pushes parquet files to GitHub releases on this repo
3. **Download**: `torp::load_*()` functions fetch from these releases; `torp::download_torp_data()` bulk-downloads for offline use

## GitHub Actions

### `daily-data-release.yml`
Runs on a multi-cron schedule tied to AFL game end times Thursday-Monday (each check is a cheap ~30s no-op via `has_new_games()` when nothing's new), plus a 2:00 AM AEST daily cron as a safety net for anything missed overnight. Can also be manually dispatched with `force_release` and `rebuild_aggregates` flags.

**Flow:**
1. Checks out torpdata + torp, installs R dependencies
2. Runs `run_daily_release()` (sourced from torp's `data-raw/01-data/daily_release.R`, not an exported function) — returns `'full'`, `'team_only'`, or `'none'`
3. R writes `release_done=true|false` to `$GITHUB_OUTPUT` (derived from the `'none'` vs not check; written via `cat(file=Sys.getenv('GITHUB_OUTPUT'))` to avoid stdout contamination from `devtools::load_all()`)
4. Verification, release info, and summary steps are gated on `release_done == 'true'`
5. If data was released and verified, dispatches `ratings-trigger` to torp
6. Off-season: skips gracefully with a "No New Data" summary

**Manual dispatch:**
```bash
gh workflow run daily-data-release.yml --ref main -f force_release=false -f rebuild_aggregates=false
```

### `lineup-predictions.yml`
Runs on Wed/Thu evenings and Friday morning AEST (when AFL lineups are typically released). Can also be manually dispatched.

**Flow:**
1. Calls `has_new_team_data()` to detect new lineup data
2. If new lineups found, runs `run_daily_release()` for team-only release
3. Dispatches `ratings-trigger` to torp for updated predictions with lineup data

```bash
gh workflow run lineup-predictions.yml --ref main
```

### `build-blog-data.yml`
Blog/analysis data generation workflow. Runs on a `blog-trigger` repository dispatch (sent from torp) or a manual dispatch; runs `scripts/build_blog_data.R` to build derived datasets, then uploads them to Cloudflare R2.

### `lineup-snapshots.yml`
Runs hourly (`0 * * * *`) or by manual dispatch. Appends every changed AFL team list (raw and parsed) to the `teams-snapshots` release, for matches starting within 6 hours back to 8 days ahead. Scheduled runs first call `.github/scripts/lineup_gate.sh`, which skips the R install when no match starts between 12 hours back and 9 days ahead.

## Cloudflare R2 Integration

Blog data is uploaded to the `inthegame-data` R2 bucket under the `afl/` prefix by `.github/scripts/r2_upload.sh` (wrangler CLI, six files at a time, up to 3 attempts each), which `build-blog-data.yml` calls.

**Files uploaded to `afl/`:** `ratings.parquet`, `ratings-latest.parquet` (one row per player, the latest round; torpdata#92), `ratings-season-latest.parquet` (one row per player, season and club, that combination's latest round; the team page roster), `team-ratings.parquet`, `predictions.parquet`, `player-details.parquet`, `game-logs.parquet`, `game-stats.parquet`, `shots.parquet` (plus `*-by-player.parquet` copies of those three, sorted by player_id in row groups of up to 1,500 rows that never split a player, for /afl/player; torpdata#112), `ratings-by-season.parquet` and `game-stats-by-season.parquet` (same rows as the originals, sorted by season, one row group per season with season min/max statistics, for /afl/player-ratings' first read; torpdata#119), `simulations.parquet`, `team-strength.parquet`, `player-skills.parquet`, `player-finishing.parquet`, `afl_teams_YYYY.parquet`, `match_events_YYYY.parquet` (per season)

**`team-strength.parquet`** (added for the blog's browser finals sim, mirrors panna's `wc2026_team_strength.parquet`): one row per team with `torp`, the match-GAM `residual_mean`/`residual_se` (same object `season_sim.R`'s `simulate_afl_season()` samples from per-sim — taken from `prepare_sim_data()`'s `sim_teams`, the same call the sim makes first, so it can never diverge from the R sim; no `simulate_afl_season()` run is needed, torpdata#129), and two DISPLAY-ONLY Bradley-Terry columns — `bt_results`/`bt_results_se` (logistic/glm BT fit on this season's completed games) and `bt_model` (cross-entropy BT fit on the model's predicted `home_win_prob`, mirroring `panna::fit_bt_ratings()`). Built in `scripts/build_blog_data.R` in its own `tryCatch`, right after the season-sim block but independent of it; needs `torpmodels` installed in CI (added to `build-blog-data.yml`'s package list) or `.extract_team_residuals()` silently degrades to all-zero residuals.

**`chain-summary-<season>.parquet`** (torpdata#131, the blog's Chain Finder): one row per possession chain (2026: 52,738 chains, 2.8 MB), written by `scripts/build_afl_chains.R` from the same season's chain-events and built by `scripts/chain_summary.R`. Sorted by `team`, one row group per club. Every rule copies the blog's own code (chain team, points, net points, fast break from `chain-viz.js`; turnover blame and `points_from_turnover` from `scripts/build-afl-turnover-points.mjs`), and on 2026 it reproduces the Turnovers tab exactly (every player-match). Chain-boundary copy rows are dropped first, so its chain and turnover counts are those of the blog's viewer (52,738 / 28,259), not raw chain-events (52,993 / 28,469). Optional: a failed check deletes the file and warns.

**Name rename at build:** `build_blog_data.R` reads the `torp_`-prefixed release assets (e.g. `source/torp_ratings.parquet` from the `ratings-data` release) and writes the unprefixed blog/R2 names (`ratings.parquet`). So a `torp_*.parquet` on the release/disk side maps to `*.parquet` (no prefix) in `blog/` and R2 — don't expect the names to match across the boundary.

**Secrets required:** `CLOUDFLARE_R2_TOKEN` + `CLOUDFLARE_ACCOUNT_ID` (configured in repo settings)

## Useful Commands

```bash
# List assets in a release tag
gh release view pbp-data --repo peteowen1/torpdata --json assets --jq '.assets[].name'

# Check latest release dates (NB: release.createdAt is when the TAG was
# created, not when assets were uploaded — asset-level updatedAt is truth)
gh release list --repo peteowen1/torpdata --limit 10

# Check actual asset freshness (use this, not release createdAt)
gh -R peteowen1/torpdata release view pbp-data --json assets \
  --jq '[.assets[] | {name: .name, updated: .updatedAt}]'

# Manually trigger daily release
gh workflow run daily-data-release.yml --ref main

# Manually trigger blog data build (off-season it does not fire on its own:
# run it after changing build-blog-data.yml or its outputs, e.g. blog/ratings-latest.parquet)
gh workflow run build-blog-data.yml --ref main
```

## Local `data/` Directory

The `data/` folder is gitignored and used for local caching. It's auto-detected by `torp::get_local_data_dir()` when working in the torpverse workspace.
