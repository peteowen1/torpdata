library(arrow)
library(dplyr)

source("scripts/parquet_helpers.R")      # write_parquet_grouped()
source("scripts/finals_lock.R")          # finals_constraints(), lock_finals_probs() (torpdata#108)
source("scripts/playtype_breakdowns.R")  # build_wpa_breakdown(), build_np_baselines()

# Load torp package for team name normalization (AFL_TEAM_ALIASES + torp_replace_teams)
# Wrapped in tryCatch — missing deps (ggplot2, httr, lubridate) shouldn't block the pipeline
torp_loaded <- FALSE
torp_path <- if (dir.exists("../torp")) "../torp" else if (dir.exists("torp")) "torp" else NULL
if (!is.null(torp_path)) {
  tryCatch({
    suppressMessages(devtools::load_all(torp_path, quiet = TRUE))
    torp_loaded <- TRUE
    cat("Loaded torp package from:", torp_path, "\n")
  }, error = function(e) {
    message("::warning::Could not load torp package: ", conditionMessage(e))
    message("::warning::Team name normalization and simulations will be skipped")
  })
} else {
  message("::warning::torp package not found — team name normalization unavailable")
}
# In CI torp is checked out on purpose, so failing to load it is a broken run,
# not an optional degrade: without its team-name normalization, prediction
# rows for the same game stop matching (full vs short names) and past games
# publish twice, and simulations / team strength are skipped. Local runs keep
# the warn-and-continue behaviour.
if (!torp_loaded && identical(Sys.getenv("GITHUB_ACTIONS"), "true")) {
  message("::error::torp failed to load in CI; refusing to publish blog data without team-name normalization")
  stop("torp failed to load in CI; refusing to publish blog data without team-name normalization")
}

# Player ratings - predictive TORP ratings (career-weighted with exponential decay)
all_ratings <- read_parquet("source/torp_ratings.parquet")

# Handle column-name evolution to metric-first epr_* (torp#81). Both the very
# old torp_* form and the interim component-first recv_epr form upgrade to the
# new canonical names, keeping the script transition-tolerant.
ratings_renames <- c(torp_recv = "epr_recv", recv_epr = "epr_recv",
                     torp_disp = "epr_disp", disp_epr = "epr_disp",
                     torp_spoil = "epr_spoil", spoil_epr = "epr_spoil",
                     torp_hitout = "epr_hitout", hitout_epr = "epr_hitout")
for (old_nm in names(ratings_renames)) {
  new_nm <- ratings_renames[[old_nm]]
  if (old_nm %in% names(all_ratings) && !new_nm %in% names(all_ratings)) {
    names(all_ratings)[names(all_ratings) == old_nm] <- new_nm
  }
}

# Merged contest channel for the site (torp 1.3.26). Neither half is what its
# name says -- epr_spoil is spoils PLUS tackles PLUS pressure, epr_hitout is
# hitouts PLUS ruck contests -- so both are contest value and the sum is what a
# reader should see. torp's plot_team_ratings()/team_profile now display it.
#
# ADDITIVE on purpose: epr_spoil and epr_hitout stay in the parquet so the site
# keeps working unchanged and can switch to epr_contest whenever it likes. This
# column is the only thing new here; no existing value moves.
#
# Two things the site should know before rendering it (inthegame-blog#545):
# it is SMALL -- sd 0.266 against disposal's 1.693, ~2% of EPR's spread, so it
# will look flat next to the other channels and that is honest -- and
# MIDFIELDERS top its aerial half, because of the tackles/pressure content.
if (all(c("epr_spoil", "epr_hitout") %in% names(all_ratings))) {
  all_ratings$epr_contest <- all_ratings$epr_spoil + all_ratings$epr_hitout
}

ratings <- all_ratings |>
  select(player_id, player_name, team,
         any_of(c("position_group", "lineup_position", "position", "age")),
         torp, epr_recv, epr_disp,
         epr_spoil, epr_hitout, any_of("epr_contest"), gms, season, round,
         any_of(c("epr", "psr", "osr", "dsr"))) |>
  arrange(desc(torp))

# Team ratings - most recent round of the most recent season
teams <- read_parquet("source/team_ratings.parquet")
latest_teams <- teams |>
  filter(season == max(season, na.rm = TRUE)) |>
  filter(round == max(as.numeric(round), na.rm = TRUE))

# Same merged contest channel at team level, same additive rule -- the two halves
# stay. NB the team columns are each round()ed to 2dp upstream, so the channel
# split reconciles to team_epr only within ~0.02; that is pre-existing and adding
# these two terms together does not widen it.
if (all(c("team_epr_spoil", "team_epr_hitout") %in% names(latest_teams))) {
  latest_teams$team_epr_contest <-
    latest_teams$team_epr_spoil + latest_teams$team_epr_hitout
}

# Match predictions - all seasons, handle both processed (2026+) and raw (2025) formats
pred_files <- list.files("source", pattern = "^predictions_\\d+\\.parquet$", full.names = TRUE)
if (length(pred_files) == 0) stop("No predictions files found in source/")
# Honest backfill (torpverse docs/plans/HONEST-BACKFILL-2021-2025.md): seasons
# before LIVE_LOCK_FIRST_SEASON regenerated round by round, each round's models
# trained only on matches before it. Same flat format as the legacy files.
backfill_files <- list.files("source", pattern = "^backfill_predictions_\\d+\\.parquet$",
                             full.names = TRUE)

read_pred_file <- function(f) {
  season <- as.integer(sub(".*predictions_(\\d+)\\.parquet$", "\\1", basename(f)))
  pred_raw <- read_parquet(f) |> ungroup()
  # Match id, kept only to line honest rows up with old rows; dropped below.
  match_key <- if ("match_id" %in% names(pred_raw)) {
    as.character(pred_raw$match_id)
  } else if ("providerId" %in% names(pred_raw)) {
    as.character(pred_raw$providerId)
  } else {
    rep(NA_character_, nrow(pred_raw))
  }
  pred_raw$.match_id <- match_key

  if ("week" %in% names(pred_raw) && "pred_margin" %in% names(pred_raw)) {
    # Legacy format (2025): flat table with week, pred_margin, pred_xtotal
    # Handle column rename: home_rating → home_epr (torp v2026+)
    if ("home_rating" %in% names(pred_raw)) {
      if ("home_epr" %in% names(pred_raw)) {
        pred_raw$home_epr <- coalesce(pred_raw$home_epr, pred_raw$home_rating)
        pred_raw$away_epr <- coalesce(pred_raw$away_epr, pred_raw$away_rating)
        pred_raw$home_rating <- NULL
        pred_raw$away_rating <- NULL
      } else {
        pred_raw <- pred_raw |> rename(home_epr = home_rating, away_epr = away_rating)
      }
    }
    pred_raw |>
      transmute(
        season = !!season,
        round = week,
        home_team = as.character(home_team),
        away_team = as.character(away_team),
        home_epr = round(home_epr, 1),
        away_epr = round(away_epr, 1),
        pred_margin = round(pred_margin, 1),
        home_win_prob = round(pmin(pmax(pred_win, 0.001), 0.999), 3),  # FABLE-redteam-2026-09-07 F4: never publish 0/1 after 3dp rounding
        pred_total = round(pred_xtotal, 0),
        actual_margin = margin,
        start_time = if ("start_time" %in% names(pred_raw)) start_time else NA_character_,
        venue = if ("venue" %in% names(pred_raw)) as.character(venue) else NA_character_,
        .match_id = .match_id
      )
  } else if ("team_type" %in% names(pred_raw) && "pred_score_diff" %in% names(pred_raw)) {
    # Current format (2026+): pivoted table with team_type, pred_score_diff
    pred_raw |>
      filter(team_type == "home") |>
      transmute(
        season = !!season,
        round = round.roundNumber.x,
        home_team = as.character(home_team),
        away_team = as.character(away_team),
        home_epr = round(torp.x, 1),
        away_epr = round(torp.y, 1),
        pred_margin = round(pred_score_diff, 1),
        home_win_prob = round(pmin(pmax(pred_win, 0.001), 0.999), 3),  # FABLE-redteam-2026-09-07 F4: never publish 0/1 after 3dp rounding
        pred_total = round(pred_tot_xscore, 0),
        actual_margin = score_diff,
        start_time = if ("start_time" %in% names(pred_raw)) start_time else NA_character_,
        venue = if ("venue" %in% names(pred_raw)) as.character(venue) else NA_character_,
        .match_id = .match_id
      )
  } else {
    warning("Unrecognized predictions format in ", basename(f),
            " — columns: ", paste(head(names(pred_raw), 10), collapse = ", "))
    NULL
  }
}
# Only seasons from LIVE_LOCK_FIRST_SEASON on were locked live at kickoff.
# The 2021-2025 predictions_<season> files were all written on 2026-04-12 by
# running the predictions pipeline over finished seasons: its match models
# train on every completed match (torp R/match_train.R, train_filter = NULL),
# including the season being "predicted", and a first run for a season saves
# every row as if frozen at kickoff. Those rows are hindsight
# (OPUS-redteam-2026-10-25 B1, torpverse/docs/reviews).
#
# For those seasons the honest backfill_predictions_<season> rows are used,
# tagged "backfill". An old hindsight row is kept only for a game with no
# honest row (all of 2021, and 2022 rounds 1-3, which had too little history
# to fit), tagged "retrodiction" because it was made after the fact; the blog
# ranks that label lowest and leaves it out of scoring.
LIVE_LOCK_FIRST_SEASON <- 2026L
old_preds <- bind_rows(lapply(pred_files, read_pred_file)) |>
  mutate(round = as.integer(round),
         source = if_else(season >= LIVE_LOCK_FIRST_SEASON, "locked", "retrodiction"),
         .origin = "predictions")
honest <- bind_rows(lapply(backfill_files, read_pred_file))
if (nrow(honest) > 0) {
  honest <- honest |>
    filter(season < LIVE_LOCK_FIRST_SEASON) |>
    mutate(round = as.integer(round), source = "backfill", .origin = "honest_backfill")
  # Games are lined up by match id, not team names: the honest files use full
  # names ("Adelaide Crows") and the old ones short names ("Adelaide").
  if (anyNA(honest$.match_id) || anyDuplicated(honest$.match_id) > 0) {
    stop("backfill_predictions files have missing or duplicate match ids")
  }
  old_same_seasons <- old_preds$season %in% unique(honest$season)
  if (anyNA(old_preds$.match_id[old_same_seasons])) {
    stop("Old predictions rows lack a match id in seasons that have honest backfill;",
         " cannot tell which games the honest rows cover")
  }
  old_preds <- old_preds |> filter(!(.match_id %in% honest$.match_id))
} else {
  message("::warning::No backfill_predictions files in source/ -- every pre-",
          LIVE_LOCK_FIRST_SEASON, " game uses old hindsight rows (tagged retrodiction)")
}
preds <- bind_rows(honest, old_preds) |>
  arrange(season, round, desc(abs(pred_margin)))
# No game may carry both an honest row and an old row.
stopifnot(!anyDuplicated(preds$.match_id[!is.na(preds$.match_id)]))
cat("Predictions by source:",
    paste(names(table(preds$source)), table(preds$source), sep = "=", collapse = ", "), "\n")

# Backfill with retrodictions for rounds that have no locked or backfill row.
# Retrodiction rows use current/final ratings applied uniformly to every match
# (including past ones), so they're leaky vs. the live locked predictions
# above — tagged via `source` so consumers (e.g. the blog's as-at
# time-travel scrubber) can filter them out (torpdata#78).
retro_files <- list.files("source", pattern = "^retrodictions_", full.names = TRUE)
if (length(retro_files) > 0) {
  retro_list <- lapply(retro_files, function(f) {
    season <- as.integer(sub(".*retrodictions_(\\d+)\\.parquet$", "\\1", basename(f)))
    r <- read_parquet(f) |> ungroup()
    if (!"week" %in% names(r)) return(NULL)
    if ("home_rating" %in% names(r)) {
      if ("home_epr" %in% names(r)) {
        r$home_epr <- coalesce(r$home_epr, r$home_rating)
        r$away_epr <- coalesce(r$away_epr, r$away_rating)
        r$home_rating <- NULL
        r$away_rating <- NULL
      } else {
        r <- r |> rename(home_epr = home_rating, away_epr = away_rating)
      }
    }
    r |> transmute(
      season = !!season, round = week,
      home_team = as.character(home_team), away_team = as.character(away_team),
      home_epr = round(home_epr, 1), away_epr = round(away_epr, 1),
      pred_margin = round(pred_margin, 1), home_win_prob = round(pmin(pmax(pred_win, 0.001), 0.999), 3),  # FABLE-redteam-2026-09-07 F4: never publish 0/1 after 3dp rounding
      pred_total = round(pred_xtotal, 0), actual_margin = margin,
      start_time = if ("start_time" %in% names(r)) start_time else NA_character_,
      venue = if ("venue" %in% names(r)) as.character(venue) else NA_character_
    )
  })
  retro <- bind_rows(retro_list)
  # Only add retrodiction rows for season+round+home+away combos missing from predictions
  retro_new <- retro |>
    anti_join(preds, by = c("season", "round", "home_team", "away_team")) |>
    mutate(source = "retrodiction", .origin = "retrodictions")
  if (nrow(retro_new) > 0) {
    preds <- bind_rows(preds, retro_new) |> arrange(season, round, desc(abs(pred_margin)))
    cat("Backfilled", nrow(retro_new), "matches from retrodictions\n")
  }
}

# Normalize team names to canonical full names (e.g., "Adelaide" → "Adelaide Crows")
if (torp_loaded) {
  preds$home_team <- torp_replace_teams(preds$home_team)
  preds$away_team <- torp_replace_teams(preds$away_team)
  cat("Team names normalized:", paste(sort(unique(preds$home_team)), collapse = ", "), "\n")
}

# The retrodiction anti_join above runs before team names are normalized, so
# for 2021-2025 it matched nothing and every game carried a backfill row AND a
# retrodiction twin. The blog's dedupePredictions() only prefers "locked", so
# with two non-locked twins it would keep whichever sorts first. Drop the
# retrodiction twin here, now that names agree.
# Old hindsight rows from predictions_<season> (2021, 2022 R1-3) are also
# tagged "retrodiction", so a game can have two retrodiction rows: keep the
# predictions-pipeline one, which is what the site carried for those games
# before the honest backfill existed, and drop the retrodictions-file twin.
n_before <- nrow(preds)
preds <- preds |>
  group_by(season, round, home_team, away_team) |>
  filter(source != "retrodiction" | all(source == "retrodiction")) |>
  filter(.origin != "retrodictions" | all(.origin == "retrodictions")) |>
  ungroup()
cat("Dropped", n_before - nrow(preds), "retrodiction rows that duplicate another row for the same game\n")
n_dup_games <- preds |> count(season, round, home_team, away_team) |> filter(n > 1) |> nrow()
if (n_dup_games > 0) {
  message("::warning::", n_dup_games, " games still have more than one predictions row")
}
pred_counts <- preds |> count(season, source, .origin)
cat("Predictions by season and source:\n")
print(as.data.frame(pred_counts), row.names = FALSE)
preds <- preds |> select(-.match_id, -.origin)

# ---------------------------------------------------------------------------
# game_type lookup (issue #55): "regular" vs "finals" from the AFL API round name.
#
# Finals rounds carry names like "Finals Week 1", "Semi Finals", "Preliminary
# Finals", "Grand Final" — all of which contain "final" (case-insensitive),
# while "Opening Round" and "Round N" do not. Detecting on round_name is robust
# across seasons (the numeric home-and-away cutoff shifts year to year), which is
# exactly the fragile blog-side `maxHomeAwayRound` lookup this replaces.
#
# round_name lives on fixtures (keyed by match_id), NOT on the game-stats /
# game-logs / predictions source parquets. We build two lookups from fixtures:
#   - fixtures_round_name: match_id -> round_name (for game-logs / game-stats)
#   - season_round_name:   season + round -> round_name (for predictions, which
#                          lack match_id)
fixtures_lookup_files <- list.files("source", pattern = "^fixtures_.*\\.parquet$", full.names = TRUE)
if (length(fixtures_lookup_files) == 0) {
  fixtures_lookup_files <- list.files("data", pattern = "^fixtures_.*\\.parquet$", full.names = TRUE)
}
fixtures_round_name <- NULL
season_round_name <- NULL
if (length(fixtures_lookup_files) > 0) {
  fx_round <- lapply(fixtures_lookup_files, function(f) {
    tryCatch(
      read_parquet(f, col_select = any_of(c("match_id", "season", "round_number", "round_name"))),
      error = function(e) NULL
    )
  }) |> dplyr::bind_rows()
  if (!is.null(fx_round) && "round_name" %in% names(fx_round) && nrow(fx_round) > 0) {
    fixtures_round_name <- fx_round |>
      dplyr::filter(!is.na(match_id), !is.na(round_name)) |>
      dplyr::distinct(match_id, .keep_all = TRUE) |>
      dplyr::select(match_id, round_name)
    if (all(c("season", "round_number") %in% names(fx_round))) {
      season_round_name <- fx_round |>
        dplyr::filter(!is.na(round_name), !is.na(season), !is.na(round_number)) |>
        dplyr::mutate(season = as.integer(season), round = as.integer(round_number)) |>
        dplyr::distinct(season, round, round_name)
    }
    cat("game_type: round_name lookup built from", length(fixtures_lookup_files),
        "fixtures file(s) —", nrow(fixtures_round_name), "matches\n")
  } else {
    message("INFO: fixtures lack round_name — game_type will fall back to NA where unknown")
  }
} else {
  message("INFO: No fixtures parquets — game_type cannot be derived (will be NA)")
}

# Classify a round_name vector into "regular"/"finals" (NA round_name -> NA).
# Base grepl (no stringr dependency); "final" matches all AFL finals round names
# ("Finals Week 1", "Semi Finals", "Preliminary Finals", "Grand Final") and no
# home-and-away round ("Opening Round", "Round N").
.derive_game_type <- function(round_name) {
  dplyr::if_else(
    is.na(round_name), NA_character_,
    dplyr::if_else(grepl("final", round_name, ignore.case = TRUE), "finals", "regular")
  )
}

# Player details - bio data for player profile pages
details_file <- list.files("source", pattern = "^player_details_", full.names = TRUE)
if (length(details_file) == 0) stop("No player_details file found in source/")
details_file <- max(details_file)
details_raw <- read_parquet(details_file)
# Standardise column names — handle both old camelCase and new snake_case formats.
# Strip 'player.' prefix from legacy flattened AFL API response (no-op for new parquets).
names(details_raw) <- sub("^player\\.", "", names(details_raw))
if ("team.name" %in% names(details_raw) && !"team" %in% names(details_raw)) {
  names(details_raw)[names(details_raw) == "team.name"] <- "team"
}
# Rename old camelCase columns → snake_case (no-op if already snake_case)
old_to_new <- c(
  jumperNumber = "jumper_number", heightInCm = "height_cm", weightInKg = "weight_kg",
  dateOfBirth = "date_of_birth", draftYear = "draft_year", debutYear = "debut_year",
  recruitedFrom = "recruited_from"
)
for (old_nm in names(old_to_new)) {
  if (old_nm %in% names(details_raw) && !old_to_new[[old_nm]] %in% names(details_raw)) {
    names(details_raw)[names(details_raw) == old_nm] <- old_to_new[[old_nm]]
  }
}
# Handle first_name + surname → player_name (new format)
if (!"player_name" %in% names(details_raw) && all(c("first_name", "surname") %in% names(details_raw))) {
  details_raw$player_name <- paste(details_raw$first_name, details_raw$surname)
}
required_detail_cols <- c("player_id", "player_name", "team",
                          "jumper_number", "height_cm", "weight_kg",
                          "date_of_birth", "draft_year", "debut_year",
                          "recruited_from")
missing_detail_cols <- setdiff(required_detail_cols, names(details_raw))
if (length(missing_detail_cols) > 0) {
  stop("player_details parquet missing columns after name standardisation: ",
       paste(missing_detail_cols, collapse = ", "),
       "\nActual columns: ", paste(names(details_raw), collapse = ", "))
}
# season may not be in parquet — derive from filename if absent
if (!"season" %in% names(details_raw)) {
  derived_season <- as.integer(sub(".*player_details_(\\d{4})\\.parquet$", "\\1", details_file))
  if (is.na(derived_season)) {
    stop("Could not derive season from player_details filename: ", basename(details_file),
         "\nExpected pattern: player_details_YYYY.parquet")
  }
  details_raw$season <- derived_season
}
details <- details_raw |>
  select(
    player_id,
    player_name,
    team,
    any_of(c("position_group", "lineup_position", "position")),
    jumper_number,
    height_cm,
    weight_kg,
    date_of_birth,
    draft_year,
    debut_year,
    recruited_from,
    season
  )

# Game logs - per-game TORP ratings (up to 5 seasons, depending on source data)
# Season files only: four digits then .parquet. A bare prefix match also picks
# up a CANDIDATE rating vintage (player_game_ratings_2026_v3.parquet), which
# row-binds a second copy of every player-match.
game_files <- list.files("source", pattern = "^player_game_ratings_[0-9]{4}[.]parquet$",
                         full.names = TRUE)
if (length(game_files) == 0) stop("No player_game_ratings files found in source/")
game_raw <- lapply(game_files, read_parquet) |> bind_rows()

# Season parquets built before torp#263 carry np_own / np_won / np_team (team =
# the whole pool). Map them to the new names exactly as torp's own no-breakdown
# path does (np_disp = own acts, np_contest = won back, np_recv NA), so old and
# new seasons line up and every row's parts still add up to net_points.
if (all(c("np_own", "np_won") %in% names(game_raw))) {
  for (col in c("np_disp", "np_recv", "np_contest")) {
    if (!col %in% names(game_raw)) game_raw[[col]] <- NA_real_
  }
  old_row <- is.na(game_raw$np_disp) & !is.na(game_raw$np_own)
  game_raw$np_disp[old_row]    <- game_raw$np_own[old_row]
  game_raw$np_contest[old_row] <- game_raw$np_won[old_row]
  message("game-logs: ", sum(old_row), " player-match rows mapped from pre-torp#263 ",
          "np_own/np_won (np_recv NA on those rows)")
  game_raw$np_own <- NULL
  game_raw$np_won <- NULL
}
if (all(c("net_points", "np_disp", "np_contest", "np_team") %in% names(game_raw))) {
  np_gap <- with(game_raw, abs(np_disp + dplyr::coalesce(np_recv, 0) + np_contest +
                                 np_team - net_points))
  if (any(np_gap > 1e-6, na.rm = TRUE)) {
    stop("game-logs: net_points parts do not add up on ", sum(np_gap > 1e-6, na.rm = TRUE),
         " rows (max gap ", signif(max(np_gap, na.rm = TRUE), 3), ")")
  }
}

# A player cannot play the same match twice, so a duplicated player_id+match_id
# means two sources of the same game were combined. Asserted here rather than
# trusting the filename patterns above: on 2026-08-18 a candidate vintage
# published alongside canonical matched the download glob, and every cumulative
# AFL stat on the site silently doubled (114,808 rows against 57,404 unique)
# while this build reported success. Filenames are one way in; this catches all
# of them, including whatever the next one turns out to be.
if (!all(c("player_id", "match_id") %in% names(game_raw))) {
  # Not a skippable condition. Without both keys this check cannot run at all,
  # and a guard that quietly disables itself when a column is renamed is worse
  # than no guard -- the build would go on to publish whatever it had. A later
  # required-columns check would also catch this today, but relying on that
  # makes correctness here depend on a check thirty lines away.
  stop("game-logs: player_id/match_id not both present, so duplicate rows cannot be checked for. ",
       "Columns seen: ", paste(names(game_raw), collapse = ", "))
} else {
  n_dup <- sum(duplicated(game_raw[, c("player_id", "match_id")]))
  if (n_dup > 0) {
    stop(sprintf(
      paste0("game-logs: %d duplicated player_id+match_id rows out of %d.\n",
             "Two sources of the same game were combined -- check for a candidate ",
             "rating vintage in source/ alongside the canonical season files.\n",
             "Files read: %s"),
      n_dup, nrow(game_raw), paste(basename(game_files), collapse = ", ")))
  }
}
# Handle column name evolution: total_points → epv_raw → epv (current).
# Targets are metric-first (epv_recv, ...) per torp#81. The interim
# component-first source names (recv_epv, ...) are upgraded defensively so a
# pre-#81 parquet still resolves cleanly during the transition window.
col_renames <- c(
  total_points = "epv", recv_points = "epv_recv", disp_points = "epv_disp",
  spoil_points = "epv_spoil", hitout_points = "epv_hitout",
  epv_adj = "epv", recv_epv_adj = "epv_recv", disp_epv_adj = "epv_disp",
  spoil_epv_adj = "epv_spoil", hitout_epv_adj = "epv_hitout",
  epv_raw = "epv", recv_epv_raw = "epv_recv", disp_epv_raw = "epv_disp",
  spoil_epv_raw = "epv_spoil", hitout_epv_raw = "epv_hitout",
  recv_epv = "epv_recv", disp_epv = "epv_disp",
  spoil_epv = "epv_spoil", hitout_epv = "epv_hitout"
)
for (old_nm in names(col_renames)) {
  new_nm <- col_renames[[old_nm]]
  if (old_nm %in% names(game_raw) && !new_nm %in% names(game_raw)) {
    names(game_raw)[names(game_raw) == old_nm] <- new_nm
  }
}
required_game_cols <- c("player_id", "player_name", "season", "round", "team", "opp",
                        "epv", "epv_recv", "epv_disp", "epv_spoil",
                        "epv_hitout", "match_id")
missing_game_cols <- setdiff(required_game_cols, names(game_raw))
if (length(missing_game_cols) > 0) {
  stop("player_game_ratings parquets missing columns: ",
       paste(missing_game_cols, collapse = ", "))
}
has_psv <- "psv" %in% names(game_raw)
# Per-game value is EPV (Expected Possession Value). Source columns are now
# metric-first (epv, epv_recv, ...) per torp#81, so they pass straight through.
#
# net_points (torp#188/#203, 2026-09-09): `epv` is position-centred and
# opponent-adjusted, so a team's players do not sum to that team's own match
# margin (mean gap 9.56 points). net_points carries the raw ledger value
# through untouched -- verified to sum to the own margin exactly on the
# release. NOT required: older player_game_ratings parquets predate it, and a
# missing column here should degrade gracefully rather than fail the whole
# build. See inthegame-blog#679 for wiring it into the match-page display
# (the public label stays "EPV" -- net_points is a data name only).
game_logs <- game_raw |>
  select(player_id, player_name, season, round, team, opp,
         epv, epv_recv, epv_disp, epv_spoil, epv_hitout,
         any_of("net_points"),
         any_of(c("wp_credit", "wp_disp_credit", "wp_recv_credit")),
         # WPA ledger (torpverse/docs/plans/WPA-NET-LEDGER.md): wpa_net sums
         # per team to result minus pre-match forecast; wpa_neutral starts
         # every match at an even chance with a home edge -- the blog's default
         # WPA since 2026-09-28, with its own three parts (wpa_neutral_*).
         # Optional until a torp release carries them.
         any_of(c("wpa_net", "wpa_neutral", "wpa_own", "wpa_won", "wpa_team",
                  "wpa_neutral_own", "wpa_neutral_won", "wpa_neutral_team")),
         # net_points in four parts, uncentred (torp#263, .np_raw_parts()): each
         # the sum of its play types in np-breakdown-<season> (disposals,
         # receiving, contests and stoppages, team pool and anchor; the map is
         # torp's .NP_PLAY_TYPE_FAMILY), so they add up to net_points, where
         # epv_recv/disp/spoil are centred for the rating and add up to `epv`.
         # Seasons with no breakdown carry np_recv NA and np_disp = all own
         # acts. These replace np_own / np_won; np_team keeps its name, now the
         # breakdown's team family. Optional until a torp release has them.
         any_of(c("np_disp", "np_recv", "np_contest", "np_team")),
         any_of(c("psv", "osv", "dsv")),
         match_id) |>
  arrange(player_id, season, round) |>
  # Full-precision doubles cost ~0.55 MB each in this file (the 1-dp epv
  # columns cost ~0.07 MB), which took game-logs from 3.1 to 5.8 MB once the
  # ledger columns landed. 4 dp: 3.1 MB, team net_points still within 0.0005
  # of the real margin, and the site shows at most 2 dp. 3 dp drifted to 0.005
  # and let parts-vs-EPV differ by 0.02 on screen (measured 2026-09-27).
  mutate(across(any_of(c("net_points", "np_disp", "np_recv", "np_contest", "np_team",
                         "wpa_net", "wpa_neutral", "wpa_own", "wpa_won", "wpa_team",
                         "wpa_neutral_own", "wpa_neutral_won", "wpa_neutral_team",
                         "psv", "osv", "dsv")), ~ round(.x, 4)))
if (!"net_points" %in% names(game_logs)) {
  message("game-logs: no net_points column upstream (pre-torp#203 parquet?) -- ",
          "match-page EPV will keep reading the centred/adjusted epv until a ",
          "fresh player_game_ratings build supplies it.")
}

# Coverage gate: a value column that is present must be populated. On
# 2026-09-26 the 13:12 UTC build published a game-logs.parquet the blog read as
# blank EPV/TOPV and PSV 0.00, and it served for 16 minutes with nothing
# failing. Presence was never the problem, coverage was. Checked on the
# latest season, where a broken upstream run shows first. wpa_net is allowed
# NA only for matches with no pre-match forecast (2021 rounds 1-13), so it is
# held to the same bar on the latest season and nowhere else.
# net_points and psv are REQUIRED now: every current torp release carries
# them, and a file without them is what the blog shows as blank EPV and PSV 0.
absent <- setdiff(c("net_points", "psv"), names(game_logs))
if (length(absent)) {
  stop("game-logs: upstream player_game_ratings has no ", paste(absent, collapse = ", "),
       " -- refusing to publish a game-logs file the blog would show as blank EPV / zero PSV")
}
# Two strengths. net_points and psv are what the blog shows today: any gap
# stops the build. The WPA ledger columns can be legitimately NA for a match
# with no pre-match forecast, or one torp could not rate, so a partial gap is
# a warning with the count; only a WHOLLY blank latest season stops the
# build, because that can only mean torp's WPA step failed (locked forecasts
# exist for every played match from 2026 R13 on). Without that split a WPA
# gap would hold back EPV and PSV, which have nothing to do with it.
latest_season <- max(game_logs$season, na.rm = TRUE)
latest_gl <- game_logs[game_logs$season == latest_season, , drop = FALSE]
for (gc in intersect(c("net_points", "psv", "wpa_net", "wpa_neutral", "wpa_neutral_own"), names(game_logs))) {
  n_na <- sum(is.na(latest_gl[[gc]]))
  message(sprintf("game-logs coverage: %s %d/%d populated in %s", gc,
                  nrow(latest_gl) - n_na, nrow(latest_gl), latest_season))
  if (n_na == 0) next
  if (gc %in% c("net_points", "psv") || n_na == nrow(latest_gl)) {
    stop(sprintf("game-logs: %s is NA on %d of %d rows in %s -- refusing to publish a blank column",
                 gc, n_na, nrow(latest_gl), latest_season))
  }
  warning(sprintf("game-logs: %s is NA on %d of %d rows in %s (matches with no forecast or not rated); publishing, the blog shows those as blank",
                  gc, n_na, nrow(latest_gl), latest_season), call. = FALSE)
}

# Join date from fixtures (CI downloads to source/, local dev has them in data/)
fixtures_data_files <- list.files("source", pattern = "^fixtures_.*\\.parquet$", full.names = TRUE)
if (length(fixtures_data_files) == 0) {
  fixtures_data_files <- list.files("data", pattern = "^fixtures_.*\\.parquet$", full.names = TRUE)
}
if (length(fixtures_data_files) > 0) {
  date_lookup <- lapply(fixtures_data_files, function(f) {
    tryCatch(read_parquet(f, col_select = c("match_id", "utc_start_time")), error = function(e) NULL)
  }) |> dplyr::bind_rows()
  if (nrow(date_lookup) > 0 && "utc_start_time" %in% names(date_lookup)) {
    date_lookup <- date_lookup |>
      dplyr::filter(!is.na(utc_start_time), !is.na(match_id)) |>
      dplyr::mutate(
        date = as.character(as.Date(lubridate::with_tz(
          lubridate::ymd_hms(utc_start_time, quiet = TRUE), "Australia/Melbourne")))
      ) |>
      dplyr::select(match_id, date) |>
      dplyr::distinct(match_id, .keep_all = TRUE)
    game_logs <- dplyr::left_join(game_logs, date_lookup, by = "match_id")
    cat("game-logs: date column added from fixtures (",
        sum(!is.na(game_logs$date)), "/", nrow(game_logs), "rows matched)\n")
  } else {
    game_logs$date <- NA_character_
    message("INFO: fixtures parquets lack utc_start_time — date column will be NA")
  }
} else {
  game_logs$date <- NA_character_
  message("INFO: No fixtures parquets in source/ or data/ — date column will be NA")
}

# game_type: regular vs finals, from fixtures round_name keyed by match_id (issue #55)
if (!is.null(fixtures_round_name)) {
  game_logs <- game_logs |>
    dplyr::left_join(fixtures_round_name, by = "match_id") |>
    dplyr::mutate(game_type = .derive_game_type(round_name)) |>
    dplyr::select(-round_name)
  cat("game-logs: game_type added (",
      sum(game_logs$game_type == "finals", na.rm = TRUE), "finals,",
      sum(game_logs$game_type == "regular", na.rm = TRUE), "regular,",
      sum(is.na(game_logs$game_type)), "unknown)\n")
} else {
  game_logs$game_type <- NA_character_
  message("INFO: No round_name lookup — game-logs game_type will be NA")
}

if (has_psv) {
  cat("game-logs: PSV/OSV/DSV columns included\n")
} else {
  message("INFO: PSV/OSV/DSV not in player_game_ratings — upgrade torp to include them")
}
if ("wp_credit" %in% names(game_raw)) {
  cat("game-logs: WPA credit columns included\n")
} else {
  message("INFO: WPA credit not in player_game_ratings — upgrade torp to include them")
}

# Raw game stats — box-score stats for match stats toggle (optional)
game_stat_files <- list.files("source", pattern = "^player_game_\\d{4}\\.parquet$", full.names = TRUE)
game_stats <- if (length(game_stat_files) == 0) {
  message("INFO: No player_game files in source/ — skipping torp_game_stats.parquet")
  NULL
} else {
  tryCatch({
    raw <- lapply(game_stat_files, read_parquet) |> bind_rows()
    raw |>
      select(
        player_id, player_name, season, round, team, opponent, match_id,
        time_on_ground_percentage,
        # Scoring
        goals, behinds, shots_at_goal, score_involvements, goal_assists, marks_inside50,
        # Possession
        disposals, kicks, handballs, marks,
        uncontested_possessions, clangers, turnovers,
        # Contested
        contested_possessions, contested_marks, ground_ball_gets,
        frees_for, frees_against,
        # Midfield
        clearances, inside50s, rebound50s, bounces, metres_gained,
        # Defense
        tackles, intercepts, one_percenters,
        pressure_acts, def_half_pressure_acts,
        # Ruck
        hitouts, hitouts_to_advantage, ruck_contests,
        # Efficiency
        any_of(c("effective_disposals", "effective_kicks",
                 "disposal_efficiency", "kick_efficiency"))
      ) |>
      arrange(player_id, season, round)
  }, error = function(e) {
    message("::warning::Game stats processing failed, skipping torp_game_stats.parquet: ",
            conditionMessage(e))
    NULL
  })
}

# game_type: regular vs finals, from fixtures round_name keyed by match_id (issue #55)
if (!is.null(game_stats)) {
  if (!is.null(fixtures_round_name)) {
    game_stats <- game_stats |>
      dplyr::left_join(fixtures_round_name, by = "match_id") |>
      dplyr::mutate(game_type = .derive_game_type(round_name)) |>
      dplyr::select(-round_name)
    cat("game-stats: game_type added (",
        sum(game_stats$game_type == "finals", na.rm = TRUE), "finals,",
        sum(game_stats$game_type == "regular", na.rm = TRUE), "regular,",
        sum(is.na(game_stats$game_type)), "unknown)\n")
  } else {
    game_stats$game_type <- NA_character_
    message("INFO: No round_name lookup — game-stats game_type will be NA")
  }
}

# Shot data from PBP — optional, doesn't block core outputs
# Fallback AFL field dimensions (metres) when venue data is absent in PBP.
# 165 x 135 m are typical MCG-class dimensions; actual venues vary.
DEFAULT_VENUE_LENGTH <- 165L
DEFAULT_VENUE_WIDTH  <- 135L

pbp_files <- list.files("source", pattern = "^pbp_data_\\d{4}_all\\.parquet$", full.names = TRUE)
shots <- if (length(pbp_files) == 0) {
  message("INFO: No PBP files in source/ — skipping torp_shots.parquet")
  NULL
} else {
  tryCatch({
    shot_cols <- c("match_id", "team_id", "home_team_id",
                   "home_team_name", "away_team_name",
                   "player_id", "season", "round_number",
                   "x", "y", "distance",
                   "goal_prob", "behind_prob", "xscore", "points_shot",
                   "phase_of_play", "venue_length", "venue_width", "shot_at_goal")
    # Optional — present in modern PBP but NOT asserted below, so a season that
    # lacks them degrades the blog shot-map Time field to blank rather than
    # failing the whole shots build (blog #228). Mirrors the events build, which
    # reads these via bare any_of() with no stop-guard.
    optional_shot_cols <- c("period", "period_seconds")

    pbp <- lapply(pbp_files, function(f) {
      df <- read_parquet(f, col_select = any_of(c(shot_cols, optional_shot_cols)))
      missing <- setdiff(shot_cols, names(df))
      if (length(missing) > 0) {
        stop("PBP file ", basename(f), " missing columns: ", paste(missing, collapse = ", "))
      }
      df
    }) |> bind_rows()
    # Guarantee the optional columns exist even if no PBP file carried them, so
    # the transmute can reference them unconditionally (all-NA -> Time blank).
    for (col in optional_shot_cols) if (!col %in% names(pbp)) pbp[[col]] <- NA_integer_

    # Encode shot outcome from the shooter's perspective:
    #   1L = goal (6 pts)
    #   0L = behind or rushed behind (1 pt — includes both scored and rushedOpp)
    #  -1L = miss or other (0 pts)
    # Extract match-level home/away mapping before filtering to shots (for xScore enrichment)
    # One row per match — use distinct on match_id to prevent fan-out from NA home_team_id
    pbp_match_home <- pbp |>
      filter(!is.na(home_team_id)) |>
      distinct(match_id, .keep_all = TRUE) |>
      select(match_id, home_team_id, home_team_name, away_team_name) |>
      mutate(
        home_team_name = if (torp_loaded) torp_replace_teams(home_team_name) else home_team_name,
        away_team_name = if (torp_loaded) torp_replace_teams(away_team_name) else away_team_name
      )

    pbp |>
      filter(shot_at_goal == TRUE) |>
      transmute(
        match_id,
        team_id,
        player_id,
        season = as.integer(season),
        round_number = as.integer(round_number),
        period = as.integer(period),
        period_seconds = as.integer(period_seconds),
        x = round(x, 1),
        y = round(y, 1),
        distance = round(distance, 1),
        goal_prob = round(goal_prob, 3),
        behind_prob = round(behind_prob, 3),
        xscore = round(xscore, 2),
        shot_result = case_when(
          points_shot == 6 ~ 1L,
          points_shot == 1 ~ 0L,
          TRUE             ~ -1L
        ),
        phase_of_play = as.character(phase_of_play),
        venue_length = coalesce(as.integer(venue_length), DEFAULT_VENUE_LENGTH),
        venue_width  = coalesce(as.integer(venue_width), DEFAULT_VENUE_WIDTH)
      )
  }, error = function(e) {
    message("::warning::PBP processing failed, skipping torp_shots.parquet: ",
            conditionMessage(e))
    NULL
  })
}

# Enrich predictions with match-level xScore from shots
if (!is.null(shots) && "match_id" %in% names(shots) && "team_id" %in% names(shots)) {
  tryCatch({
    # Per-match, per-team xScore totals
    team_xs <- shots |>
      filter(!is.na(xscore)) |>
      group_by(match_id, team_id, season, round_number) |>
      summarise(xscore = round(sum(xscore, na.rm = TRUE), 1), .groups = "drop")

    # Use pre-extracted match_home from PBP read (avoids re-reading large files)
    match_home <- pbp_match_home

    # Tag each team's shots as home or away, pivot to one row per match
    match_xs <- team_xs |>
      inner_join(match_home, by = "match_id") |>
      mutate(position = if_else(team_id == home_team_id, "home", "away")) |>
      select(season, round = round_number, home_team = home_team_name,
             away_team = away_team_name, position, xscore) |>
      tidyr::pivot_wider(id_cols = c(season, round, home_team, away_team),
                         names_from = position, values_from = xscore,
                         names_prefix = "xscore_")

    # Cast round to integer to match predictions
    match_xs$round <- as.integer(match_xs$round)

    # Join with predictions
    preds <- preds |>
      select(-any_of(c("xscore_home", "xscore_away"))) |>
      left_join(match_xs, by = c("season", "round", "home_team", "away_team"))

    n_xs <- sum(!is.na(preds$xscore_home))
    n_miss <- nrow(preds[!is.na(preds$actual_margin) & is.na(preds$xscore_home), ])
    cat("predictions xScore enrichment:", n_xs, "/", nrow(preds), "matches")
    if (n_miss > 0) cat(" (", n_miss, "played matches missing xScore)")
    cat("\n")
  }, error = function(e) {
    message("::warning::xScore enrichment failed: ", conditionMessage(e))
  })
}

# Aggregate per-shot xG into game-stats per player-match (issue #216)
# Mirrors the per-team xScore block above, but keyed by player_id so the blog's
# player-stats / team-stats pages can surface xG, xScore, Score-xScore, and shot
# quality. goal_prob/xscore come from the shot GAM, which already uses near-goal
# folded distance (torp::add_shot_geometry_variables), so these values are NOT
# affected by the stored shots.parquet `distance` display bug — no recompute
# needed. Players with no shots in a match get 0, not NA.
if (!is.null(game_stats) && !is.null(shots) &&
    all(c("match_id", "player_id", "goal_prob", "xscore") %in% names(shots))) {
  tryCatch({
    player_xg <- shots |>
      filter(!is.na(player_id)) |>
      mutate(player_id = as.character(player_id)) |>
      group_by(match_id, player_id) |>
      summarise(
        xg = round(sum(goal_prob, na.rm = TRUE), 3),
        xscore = round(sum(xscore, na.rm = TRUE), 2),
        xg_shots = dplyr::n(),
        .groups = "drop"
      )

    game_stats <- game_stats |>
      mutate(player_id = as.character(player_id)) |>
      left_join(player_xg, by = c("match_id", "player_id")) |>
      mutate(
        xg = coalesce(xg, 0),
        xscore = coalesce(xscore, 0),
        xg_shots = coalesce(as.integer(xg_shots), 0L)
      )

    cat("game-stats: xG columns added (",
        sum(game_stats$xg_shots > 0), "/", nrow(game_stats),
        "player-matches have shots)\n")
  }, error = function(e) {
    message("::warning::game-stats xG aggregation failed: ", conditionMessage(e))
  })
}

# Dual-Track Shot Model v2 finishing ratings (current leaderboard + weekly trajectories + per-season table)
shot_v2_kr_path <- "source/shot_v2_kicker_ratings.rds"
if (file.exists(shot_v2_kr_path)) {
  tryCatch({
    kr <- readRDS(shot_v2_kr_path)
    dir.create("blog", showWarnings = FALSE)
    lb <- NULL
    if (!is.null(kr$leaderboard) && nrow(kr$leaderboard) > 0) {
      lb <- as.data.frame(kr$leaderboard, stringsAsFactors = FALSE)
      lb$position_group <- as.character(lb$position)
      lb$season <- as.integer(lb$last_season)
      keep_lb <- c(
        "rank", "player_id", "player_name", "team", "position_group", "season",
        "n_shots", "goals", "behinds", "misses",
        "actual_pts", "xscore_geo_sum", "goae_total", "goae_per_shot",
        "finishing_pts_per_100", "finishing_sd_pts100",
        "form_90d_pts100", "career_900d_pts100",
        "set_shot_pts100", "open_play_pts100",
        "long_range_pts100", "short_range_pts100",
        "left_pocket_pts100", "right_pocket_pts100", "lr_asymmetry_pts100"
      )
      lb <- lb[, intersect(keep_lb, names(lb)), drop = FALSE]
      rownames(lb) <- NULL
      write_parquet(lb, "blog/finishing-ratings.parquet")
      cat("finishing-ratings:", nrow(lb), "players\n")
    }
    if (!is.null(kr$weekly) && nrow(kr$weekly) > 0) {
      wk <- as.data.frame(kr$weekly, stringsAsFactors = FALSE)
      wk$position_group <- as.character(wk$position)
      keep_wk <- c(
        "season", "round_number", "player_id", "player_name", "team", "position_group",
        "round_shots", "round_pts", "round_xscore_geo", "round_goae",
        "n_shots_prior", "finishing_pts_per_100", "finishing_sd_pts100",
        "form_90d_pts100", "cum_goae", "cum_shots"
      )
      wk <- wk[, intersect(keep_wk, names(wk)), drop = FALSE]
      wk <- wk[order(wk$player_id, wk$season, wk$round_number), , drop = FALSE]
      rownames(wk) <- NULL
      write_parquet(wk, "blog/finishing-ratings-weekly.parquet")
      cat("finishing-ratings-weekly:", nrow(wk), "rows\n")

      # Per-(player_id, season) summary with season-only EB-shrunk finishing (k_season = 25 shots)
      wk_dt <- data.table::as.data.table(wk)
      data.table::setorder(wk_dt, player_id, season, round_number)
      seas <- wk_dt[, .(
        player_name = player_name[.N],
        team        = team[.N],
        rounds      = as.integer(.N),
        n_shots     = as.integer(sum(round_shots, na.rm = TRUE)),
        actual_pts  = as.integer(sum(round_pts, na.rm = TRUE)),
        xscore_geo_sum = round(sum(round_xscore_geo, na.rm = TRUE), 2),
        goae_total  = round(sum(round_goae, na.rm = TRUE), 2),
        end_career_pts_per_100 = round(finishing_pts_per_100[.N], 1)
      ), by = .(player_id, season)]

      pos_lu <- if (!is.null(lb) && nrow(lb) > 0 && "position_group" %in% names(lb)) {
        unique(data.table::as.data.table(lb)[, .(player_id, position_group)], by = "player_id")
      } else {
        wk_dt[, .(position_group = position_group[.N]), by = player_id]
      }
      seas <- merge(seas, pos_lu, by = "player_id", all.x = TRUE)
      seas[, `:=`(
        goae_per_shot = round(goae_total / pmax(1, n_shots), 3),
        raw_pts_per_100 = round(100 * goae_total / pmax(1, n_shots), 1),
        season_pts_per_100 = round(100 * goae_total / (n_shots + 25), 1)
      )]
      data.table::setorder(seas, -season, -season_pts_per_100, -goae_total)
      seas_df <- as.data.frame(seas, stringsAsFactors = FALSE)
      rownames(seas_df) <- NULL
      write_parquet(seas_df, "blog/finishing-ratings-seasons.parquet", compression = "snappy")
      cat("finishing-ratings-seasons:", nrow(seas_df), "player-seasons\n")
    }
  }, error = function(e) {
    message("::warning::Shot v2 finishing ratings export failed: ", conditionMessage(e))
  })
}

# Player finishing skill — per-player random effects from the shot GAM
shot_mdl_path <- "source/shot_ocat_mdl.rds"
if (torp_loaded && file.exists(shot_mdl_path)) {
  # mgcv must be attached so stats::coef/vcov dispatch to coef.gam/vcov.gam.
  # Loaded outside the tryCatch so a missing install fails loudly rather than
  # masquerading as a missing optional input.
  suppressPackageStartupMessages(library(mgcv))
  tryCatch({
    shot_mdl <- readRDS(shot_mdl_path)
    finishing <- extract_player_xg_skill(shot_model = shot_mdl) |> as.data.frame()
    if (!is.null(finishing) && nrow(finishing) > 0) {
      # Backfill names from training-time mapping (covers retired players that
      # load_player_details(current season) misses)
      player_df_path <- "source/shot_player_df.rds"
      if (file.exists(player_df_path)) {
        name_lookup <- readRDS(player_df_path) |>
          transmute(player_id = as.character(player_id_shot),
                    player_name_train = player_name_shot)
        finishing <- finishing |>
          left_join(name_lookup, by = "player_id") |>
          mutate(player_name = coalesce(player_name, player_name_train)) |>
          select(-player_name_train)
      }
      finishing_blog <- finishing |>
        filter(player_id != "Other", !is.na(player_id)) |>
        transmute(
          player_id,
          player_name,
          xg_skill = round(xg_skill, 4),
          xg_skill_se = round(xg_skill_se, 4),
          n_shots = as.integer(n_shots)
        ) |>
        arrange(desc(xg_skill))
      # Guard against a duplicated player_id in shot_player_df.rds fanning out
      # the join and shipping duplicates to R2
      stopifnot(!anyDuplicated(finishing_blog$player_id))
      dir.create("blog", showWarnings = FALSE)
      write_parquet(finishing_blog, "blog/player-finishing.parquet")
      cat("player-finishing:", nrow(finishing_blog), "players\n")
    } else {
      message("INFO: extract_player_xg_skill returned no rows — skipping player-finishing.parquet")
    }
  }, error = function(e) {
    message("::warning::Player finishing extraction failed: ", conditionMessage(e))
  })
} else {
  message("INFO: Shot model or torp not available — skipping player-finishing.parquet")
}

# Match events from PBP — per-season event-level EPV data for match-events page
# Optional: uses same pbp_files as shots
if (length(pbp_files) > 0) {
  tryCatch({
    event_cols <- c("player_id", "season", "round_number", "period",
                    "period_seconds", "play_type", "phase_of_play",
                    "description", "disposal", "delta_epv", "scored_shot")

    dir.create("blog", showWarnings = FALSE)

    for (pbp_file in pbp_files) {
      pbp_season <- as.integer(sub(".*pbp_data_(\\d{4})_all\\.parquet$", "\\1", basename(pbp_file)))
      pbp <- read_parquet(pbp_file, col_select = any_of(event_cols))

      events <- pbp |>
        filter(!is.na(player_id)) |>
        mutate(
          category = case_when(
            play_type == "Reception" ~ "Ball Winning",
            disposal == "clanger" ~ "Negatives",
            play_type %in% c("Kick", "Handball", "Ground Kick") ~ "Ball Use",
            TRUE ~ NA_character_
          ),
          role = if_else(play_type == "Reception", "receiver", "disposer"),
          detail = description,
          quarter = period,
          time = period_seconds,
          round = round_number,
          equity = delta_epv,
          is_contested = phase_of_play == "Hard Ball",
          is_ineffective = !is.na(disposal) & disposal == "ineffective",
          is_goal = !is.na(scored_shot) & scored_shot == 1,
          is_free_against = FALSE
        ) |>
        filter(!is.na(category)) |>
        arrange(player_id, round, quarter, time) |>
        group_by(player_id, round) |>
        mutate(cumulative_total = cumsum(equity)) |>
        ungroup() |>
        select(player_id, season, round, quarter, time,
               category, detail, equity, cumulative_total,
               is_contested, is_ineffective, is_goal, is_free_against, role)

      out_name <- paste0("match-events-", pbp_season, ".parquet")
      write_parquet_grouped(events, file.path("blog", out_name), c("round", "player_id"))
      cat(out_name, ":", nrow(events), "events\n")
    }
  }, error = function(e) {
    message("::warning::Match events processing failed: ", conditionMessage(e))
  })
} else {
  message("INFO: No PBP files — skipping match events")
}

# Chain data (blog/chains-{season}.parquet) — SUPERSEDED 2026-07-21 by the
# dedicated scripts/build_afl_chains.R (docs/plans/AFL_CHAIN_PARQUET_PLAN.md
# Stage 2), which is the sole writer of this file now. That script uses
# torp's load_pbp() + attach_per_row_wpa_split() (Stage 1, torp PR #114) to
# add wp/wpa_disp/wpa_recv/delta_ep/player_credit columns for the blog's
# per-quarter WPA toggle, while still emitting the x/y/disposal/team-name
# columns match-chains.qmd and match.qmd's pass map already depend on. Run it
# separately (see build-blog-data.yml) — do not re-add a chain block here, or
# the two scripts will race to write the same blog/chains-{season}.parquet.

# game_type for predictions (issue #55). Predictions sources carry no match_id,
# so we key on season + round via the fixtures round_name lookup.
if (!is.null(season_round_name)) {
  preds <- preds |>
    dplyr::left_join(season_round_name, by = c("season", "round")) |>
    dplyr::mutate(game_type = .derive_game_type(round_name)) |>
    dplyr::select(-round_name)
  cat("predictions: game_type added (",
      sum(preds$game_type == "finals", na.rm = TRUE), "finals,",
      sum(preds$game_type == "regular", na.rm = TRUE), "regular,",
      sum(is.na(preds$game_type)), "unknown)\n")
} else {
  preds$game_type <- NA_character_
  message("INFO: No season/round round_name lookup — predictions game_type will be NA")
}

if (nrow(ratings) <= 100)   stop("ratings has ", nrow(ratings), " rows (expected >100)")
if (nrow(latest_teams) < 18) stop("latest_teams has ", nrow(latest_teams), " rows (expected >=18)")
if (nrow(preds) == 0)        stop("preds is empty — no predictions loaded")
if (nrow(details) == 0)      stop("details is empty — player_details produced no rows")
if (nrow(game_logs) == 0)    stop("game_logs is empty — player_game_ratings produced no rows")

# ratings-latest.parquet (torpdata#92): one row per player_id, the latest
# (season, round), ALONGSIDE the full per-round file, which age-curves and the
# round picker on player-ratings still need. The AFL ladder, team page, home
# page and live sim read all ~137k rows of ratings.parquet only to keep ~1,350
# with the blog's deduplicateLatest (data-loader.js); this is that result,
# precomputed. It copies deduplicateLatest exactly: missing season/round count
# as 0, a tie keeps the EARLIER row in file order (ratings is arranged by
# desc(torp)), and players come out in order of first appearance. Checked on
# 2026-10-02's file: 1,350 rows, identical values and order to the blog's
# dedupe, 116 KB against 8.7 MB.
ratings_latest <- ratings |>
  mutate(.row = row_number(),
         .s = coalesce(as.numeric(season), 0), .r = coalesce(as.numeric(round), 0)) |>
  group_by(player_id) |>
  mutate(.first = min(.row)) |>
  arrange(desc(.s), desc(.r), .row, .by_group = TRUE) |>
  slice(1) |>
  ungroup() |>
  arrange(.first) |>
  select(-.row, -.s, -.r, -.first)
if (nrow(ratings_latest) != n_distinct(ratings$player_id)) stop("ratings_latest has ", nrow(ratings_latest), " rows for ", n_distinct(ratings$player_id), " players")

# ratings-season-latest.parquet: one row per (player_id, season, team), that
# combination's latest round. The blog's AFL team page builds its roster (and
# from it the shot map's player list) by filtering ratings.parquet to one club
# and season and keeping each player's highest round, so it read all ~137k rows
# for a few dozen (~3 s warm). This is that result for every club and season.
# Same rule as the page: ties keep the EARLIER row in file order (strict >), and
# rows come out in order of first appearance. Checked on 2026-10-02's file:
# 4,850 rows; all 108 club-season rosters identical to the page's own result
# from the full file; 358 KB against 8.7 MB.
ratings_season_latest <- ratings |>
  mutate(.row = row_number(), .r = coalesce(as.numeric(round), 0)) |>
  group_by(player_id, season, team) |>
  mutate(.first = min(.row)) |>
  arrange(desc(.r), .row, .by_group = TRUE) |>
  slice(1) |>
  ungroup() |>
  arrange(.first) |>
  select(-.row, -.r, -.first)
if (nrow(ratings_season_latest) != nrow(distinct(ratings, player_id, season, team))) stop("ratings_season_latest has ", nrow(ratings_season_latest), " rows for ", nrow(distinct(ratings, player_id, season, team)), " player-season-team keys")

dir.create("blog", showWarnings = FALSE)
# Sorted by player in ~5,000-row groups: /afl/player and /afl/compare filter
# ratings on player_id (parquet_helpers.R write_parquet_sorted).
write_parquet_sorted(ratings, "blog/ratings.parquet", by = c("player_id", "season", "round"))
write_parquet(ratings_latest, "blog/ratings-latest.parquet")
write_parquet(ratings_season_latest, "blog/ratings-season-latest.parquet")
write_parquet(latest_teams, "blog/team-ratings.parquet")
write_parquet(preds, "blog/predictions.parquet")
write_parquet(details, "blog/player-details.parquet")
# Sorted by season, round, match in ~8,000-row groups: match pages filter
# game-logs on match_id, which then reads one group (~0.3 MB) instead of the
# file (4.2 MB). Smaller groups compress worse: 4,000 rows made the file 34%
# bigger for every whole-file reader, 8,000 rows 21% (measured 2026-10-06).
write_parquet_sorted(game_logs, "blog/game-logs.parquet", by = c("season", "round", "match_id"), rows = 8000L)
cat("ratings:", nrow(ratings), "players\n")
cat("team-ratings:", nrow(latest_teams), "teams\n")
cat("predictions:", nrow(preds), "matches\n")
cat("player-details:", nrow(details), "players\n")
cat("game-logs:", nrow(game_logs), "game records\n")
if (!is.null(shots)) {
  write_parquet(shots, "blog/shots.parquet")
  cat("shots:", nrow(shots), "shots\n")
}
if (!is.null(game_stats)) {
  write_parquet(game_stats, "blog/game-stats.parquet")
  cat("game-stats:", nrow(game_stats), "game stat records\n")
}
# Per-player copies for /afl/player (torpdata#112; parquet_helpers.R
# write_parquet_by_player). Optional: a failure warns and the page falls back
# to the original file, which is written above and left in its own order.
by_player <- list(
  list(df = game_logs, path = "blog/game-logs-by-player.parquet", by = c("player_id", "season", "round", "match_id")),
  list(df = game_stats, path = "blog/game-stats-by-player.parquet", by = c("player_id", "season", "round", "match_id"), rows = 3000L),
  list(df = shots, path = "blog/shots-by-player.parquet", by = c("player_id", "season", "round_number", "match_id", "period", "period_seconds"), rows = 3000L)
)
for (bp in by_player) {
  if (is.null(bp$df)) next
  tryCatch(write_parquet_by_player(bp$df, bp$path, by = bp$by, rows = if (is.null(bp$rows)) 1500L else bp$rows),
           error = function(e) {
             unlink(bp$path)
             message("::warning::", bp$path, " NOT written (the page falls back to the original): ", conditionMessage(e))
           })
}

# Per-season copies for /afl/player-ratings (torpdata#119; parquet_helpers.R
# write_parquet_by_season). Optional, like the by-player copies: a failure warns
# and the page falls back to the original file.
by_season <- list(
  list(df = ratings, path = "blog/ratings-by-season.parquet", by = c("season", "round", "player_id")),
  list(df = game_stats, path = "blog/game-stats-by-season.parquet", by = c("season", "round", "player_id"))
)
for (bs in by_season) {
  if (is.null(bs$df)) next
  tryCatch(write_parquet_by_season(bs$df, bs$path, by = bs$by),
           error = function(e) {
             unlink(bs$path)
             message("::warning::", bs$path, " NOT written (the page falls back to the original): ", conditionMessage(e))
           })
}

# Fixtures history — venue/date/scores for all seasons (blog stats filters)
fixtures_files <- list.files("source", pattern = "^fixtures_", full.names = TRUE)
if (length(fixtures_files) > 0) {
  tryCatch({
    fixtures_raw <- lapply(fixtures_files, read_parquet) |> dplyr::bind_rows()
    # Team/venue names in fixtures_*.parquet are already normalized at scrape time
    # by load_fixtures() → .normalise_fixture_columns() in torp package.
    # Use torp_replace_teams/venues if available, otherwise trust source names.
    norm_team  <- if (torp_loaded)  torp_replace_teams  else identity
    norm_venue <- if (exists("torp_replace_venues")) torp_replace_venues else identity
    fixtures_blog <- fixtures_raw |>
      dplyr::filter(!is.na(round_number)) |>
      dplyr::transmute(
        match_id    = match_id,
        season      = as.integer(season),
        round       = as.integer(round_number),
        home_team   = norm_team(home_team_name),
        away_team   = norm_team(away_team_name),
        venue       = if ("venue_name" %in% names(fixtures_raw)) norm_venue(venue_name) else NA_character_,
        start_time  = if ("utc_start_time" %in% names(fixtures_raw)) utc_start_time else NA_character_,
        home_score  = as.integer(home_score),
        away_score  = as.integer(away_score),
        status      = status
      ) |>
      dplyr::arrange(season, round)
    write_parquet(fixtures_blog, "blog/fixtures-history.parquet")
    cat("fixtures-history:", nrow(fixtures_blog), "matches\n")
  }, error = function(e) {
    message("::warning::Fixtures processing failed, skipping: ", conditionMessage(e))
  })
} else {
  message("INFO: No fixtures files in source/ — skipping fixtures-history.parquet")
}

# Season simulations — Monte Carlo projections (depends on torp package)
# Everything inside tryCatch so missing deps do not block the rest of the pipeline.
# torp is already loaded at the top of the script (line 5-11) — skip redundant load_all
if (torp_loaded) {
  tryCatch({
  library(data.table)

  current_season <- max(preds$season, na.rm = TRUE)
  played <- preds$round[preds$season == current_season & !is.na(preds$actual_margin)]
  latest_round <- if (length(played) > 0) max(played) else 0L

  # Injury data — scrape live and build return schedule for blog
  inj_df <- tryCatch({
    inj <- get_all_injuries(current_season)
    if (nrow(inj) > 0) {
      inj$return_round <- parse_return_round(
        inj$estimated_return, current_season, latest_round
      )
    }
    inj
  }, error = function(e) {
    message("::warning::Injury scrape failed: ", conditionMessage(e))
    NULL
  })

  if (!is.null(inj_df) && nrow(inj_df) > 0) {
    injuries_blog <- inj_df |>
      transmute(
        player = player,
        team = team,
        injury = injury,
        estimated_return = estimated_return,
        return_round = return_round,
        updated = as.character(updated),
        source = source
      ) |>
      arrange(team, return_round)
    write_parquet(as.data.frame(injuries_blog), "blog/injuries.parquet")
    cat("injuries:", nrow(injuries_blog), "players\n")
  }

  # Finals already played this season (torpdata#108). simulate_afl_season() only
  # reads regular-season rounds and re-simulates the whole bracket, so the finals
  # odds are rebuilt below from the played results. Part-played finals keep only
  # the simulations that match them, so they get more simulations.
  finals_games <- if ("game_type" %in% names(preds)) {
    preds[preds$season == current_season & preds$game_type %in% "finals",
          c("round", "home_team", "away_team", "actual_margin")]
  } else {
    NULL
  }
  finals_fc <- tryCatch(
    if (!is.null(finals_games)) finals_constraints(finals_games),
    error = function(e) {
      message("::warning::Could not read played finals, finals not locked: ", conditionMessage(e))
      NULL
    })
  n_sims_run <- finals_sim_count(finals_fc)

  cat("Running", n_sims_run, "injury-aware season simulations for", current_season,
      "from round", latest_round, "...\n")

    sim_results <- simulate_afl_season(current_season, n_sims = n_sims_run,
                                     injuries = inj_df,
                                     seed = 42, verbose = FALSE)
  summary_dt <- summarise_simulations(sim_results)
  n_sims_val <- sim_results$n_sims

  # Finals stage probabilities from raw finals data
  finals <- sim_results$finals
  finals_games_locked <- 0L
  finals_sims_used <- as.integer(n_sims_val)
  finals_locked <- NULL
  if (!is.null(finals_fc) && finals_fc$n_played > 0L) {
    finals_locked <- tryCatch({
      fin <- data.table::copy(finals)
      fin[, team := torp_replace_teams(team)]
      lock_finals_probs(fin, finals_fc$constraints)
    }, error = function(e) {
      message("::warning::Played finals could not be locked, publishing the unlocked odds: ",
              conditionMessage(e))
      NULL
    })
  }
  if (!is.null(finals_locked)) {
    finals_games_locked <- as.integer(finals_fc$n_played)
    finals_sims_used <- finals_locked$n_used
    cat("finals locked:", finals_games_locked, "played games,", finals_locked$mode,
        "-", finals_sims_used, "of", n_sims_val, "simulations used\n")
  }
  finals_stage <- finals[, .(
    premiers_pct    = sum(finals_finish == 5) / n_sims_val,
    runner_up_pct   = sum(finals_finish == 4) / n_sims_val,
    lose_prelim_pct = sum(finals_finish == 3) / n_sims_val,
    lose_semi_pct   = sum(finals_finish == 2) / n_sims_val,
    lose_elim_pct   = sum(finals_finish == 1) / n_sims_val,
    # finals_finish == 0 = lost a Wildcard Final (Final Ten system, torp#106).
    # Zero for every team until the torp finals rewrite ships — harmless before.
    lose_wildcard_pct = sum(finals_finish == 0) / n_sims_val
  ), by = team]

  # Position distribution from ladder results
  ladders <- sim_results$ladders
  pos_counts <- ladders[, .N, by = .(team, rank)]
  pos_dist <- dcast(pos_counts, team ~ rank, value.var = "N", fill = 0)
  pos_cols <- as.character(1:18)
  for (col in pos_cols) {
    if (!col %in% names(pos_dist)) pos_dist[, (col) := 0]
    set(pos_dist, j = col, value = pos_dist[[col]] / n_sims_val)
  }
  setnames(pos_dist, pos_cols, paste0("pos_", pos_cols, "_pct"))

  # Normalize sim team names → canonical full names (matching torp_ratings.parquet)
  summary_dt[, team := torp_replace_teams(team)]
  finals_stage[, team := torp_replace_teams(team)]
  if (!is.null(finals_locked)) finals_stage <- finals_locked$stage  # already canonical names
  pos_dist[, team := torp_replace_teams(team)]

  # Current standings from internal AFL API (pre-season = zeros)
  current <- tryCatch({
    ladder <- get_afl_ladder(current_season)
    if (nrow(ladder) == 0) stop("No ladder data available")
    data.table(
      team = torp_replace_teams(ladder$team),
      current_wins = as.integer(ladder$wins),
      current_losses = as.integer(ladder$losses),
      current_pct = round(ladder$percentage, 1)
    )
  }, error = function(e) {
    message("::warning::Could not compute current ladder (using zeros): ", conditionMessage(e))
    data.table(team = summary_dt$team, current_wins = 0L,
               current_losses = 0L, current_pct = NA_real_)
  })

  # Merge summary + current standings + finals stages + position distribution
  # top_10_pct = the finals cutoff under the 2026 Final Ten system; top_6_pct =
  # skips the Wildcard Round. Both computed by torp since April 2026 but never
  # threaded through here (blog fallback showed top-8 as "finals" — torp#106).
  # lose_wildcard_pct joins finals_stage once torp#106's finals rewrite ships.
  sim_output <- merge(
    summary_dt[, .(team, avg_wins, avg_losses, avg_percentage, avg_rank,
                   top_1_pct, top_4_pct, top_6_pct, top_8_pct, top_10_pct, last_pct)],
    current, by = "team", all.x = TRUE
  )
  sim_output <- merge(sim_output, finals_stage, by = "team", all.x = TRUE)
  sim_output <- merge(sim_output, pos_dist, by = "team", all.x = TRUE)

  # Fill NAs with 0 for teams that never made finals / pre-season
  pct_cols <- grep("_pct$", names(sim_output), value = TRUE)
  pct_cols <- setdiff(pct_cols, c("avg_percentage", "current_pct"))
  for (col in pct_cols) {
    set(sim_output, which(is.na(sim_output[[col]])), col, 0)
  }
  set(sim_output, which(is.na(sim_output[["current_wins"]])), "current_wins", 0L)
  set(sim_output, which(is.na(sim_output[["current_losses"]])), "current_losses", 0L)

  sim_output[, season := current_season]
  sim_output[, round := latest_round]
  sim_output[, n_sims := n_sims_val]
  # How much of the finals odds is a played result (torpdata#108): finals games
  # played, and the simulations they are read from (0 = Grand Final played, the
  # odds are the result itself).
  sim_output[, finals_games_locked := finals_games_locked]
  sim_output[, finals_sims_used := finals_sims_used]

  write_parquet(as.data.frame(sim_output), "blog/simulations.parquet")
  cat("simulations:", nrow(sim_output), "teams\n")

  # Per-round history (torpdata#106): keep every round's rows instead of overwriting.
  tryCatch({
    sim_hist <- update_sim_history(sim_output)
    write_parquet(sim_hist, "blog/simulations-history.parquet", compression = "snappy")
    cat("simulations-history:", nrow(sim_hist), "rows\n")
  }, error = function(e) {
    message("::warning::simulations-history failed, skipping: ", conditionMessage(e))
  })

  # The season-sim part ends here, so a failure above can't take out
  # team-strength.parquet (torpdata#129).
  }, error = function(e) {
    message("::warning::Simulation failed, skipping simulations.parquet: ",
            conditionMessage(e))
  })

  # --- Team strength — small residual/BT reference table for the browser sim ---
  # Mirrors the World Cup's wc2026_team_strength.parquet (pannaverse/panna
  # data-raw/match-predictions-opta/12_export_wc2026_blog.R). The blog's
  # browser-side AFL finals simulator ports torp's margin formula in JS but has
  # no access to R/mgcv, so it has been missing the per-team GAM quality
  # residual entirely (e.g. Fremantle overperforms its torp rating by several
  # points/game in 2026) — this export lets the browser sim add that term.
  # Built WITHOUT running the season sim (torpdata#129): it needs no simulation
  # results, only prepare_sim_data(). Its own tryCatch, so neither a
  # simulate_afl_season() failure nor a BT-fit hiccup takes out the other file.
  # current_season, latest_round and inj_df are set at the top of the sim block.
  tryCatch({
    # prepare_sim_data() (torp/R/season_sim.R) is the exact function
    # simulate_afl_season() calls first, with the same arguments (injury-aware
    # torp, team_residuals = "auto" -> .extract_team_residuals()). Its sim_teams
    # is what the sim samples from per-sim, so team/torp/residual_mean/
    # residual_se here are identical to what the sim used (and to the old
    # file, which took them from sim_results$original_ratings = the same
    # object), without running a single simulation. residual_mean/residual_se
    # ARE meant to be consumed as a sim input by the browser sim (that's the
    # point of this export) — unlike bt_results/bt_model below, which are
    # DISPLAY / REFERENCE ONLY and must never be fed into any sim (R or browser).
    prep_strength <- prepare_sim_data(season = current_season, injuries = inj_df,
                                      team_residuals = "auto")
    strength_dt <- data.table::as.data.table(prep_strength$sim_teams)
    rm(prep_strength)
    strength_dt[, team := torp_replace_teams(team)]
    strength_dt <- strength_dt[, .(team, torp, residual_mean, residual_se)]

    # Re-centre a fit whose reference team was pinned to 0. `fit` (glm or lm)
    # holds one coefficient per non-reference team (`safe_names`, in the order
    # of `other_teams`). The centred strength of team i is s_i - mean(s), with
    # s_ref = 0, which is a fixed linear map C of those coefficients:
    #   reference team  ->  -1/n on every coefficient
    #   other team i    ->  1 on coefficient i, minus 1/n on every coefficient
    # so its variance is C V C' with V = vcov(fit). Point estimates are
    # identical to the old `c(0, est) - mean(c(0, est))`; the SEs now include
    # the reference team (previously NA) and describe the centred strength.
    .centre_pinned_fit <- function(fit, safe_names, other_teams, ref_team) {
      co <- summary(fit)$coefficients
      est <- co[safe_names, "Estimate"]
      V <- stats::vcov(fit)[safe_names, safe_names, drop = FALSE]
      n_all <- length(safe_names) + 1L
      C <- rbind(matrix(-1 / n_all, nrow = 1L, ncol = length(safe_names)),
                 diag(length(safe_names)) - 1 / n_all)
      est_c <- drop(C %*% est)
      se_c  <- sqrt(rowSums((C %*% V) * C))
      nms <- c(ref_team, other_teams)
      list(est = stats::setNames(est_c, nms), se = stats::setNames(se_c, nms),
           home_adv = unname(co["home_adv", "Estimate"]))
    }

    # --- bt_results: logistic/glm Bradley-Terry fit on THIS season's completed
    # games (win = 1, loss = 0, draw = 0.5 — AFL draws are rare, ~1 in 300
    # games; folding them in at 0.5 avoids discarding the odd one rather than
    # needing a Davidson draw parameter), with a fixed home-ground intercept.
    # DISPLAY/REFERENCE ONLY — never a sim input. Team strengths are identified
    # against an arbitrary reference team (coefficient pinned to 0 pre-fit),
    # then re-centered to mean 0 post-fit for interpretability and side-by-side
    # comparability with bt_model (mirrors the mean-centering panna's
    # fit_bt_ratings() does). bt_results_se is the standard error of each
    # team's CENTRED strength, taken from the full coefficient covariance via
    # .centre_pinned_fit() — so every team, the pinned reference team
    # included, gets a finite SE. (It used to be the raw glm SE of a
    # difference from the reference team, with NA for the reference team
    # itself, which published NA for Adelaide; OPUS-redteam-2026-10-25 F6.)
    season_played <- preds[preds$season == current_season & !is.na(preds$actual_margin), ]
    bt_results_dt <- data.table::data.table(team = strength_dt$team,
                                            bt_results = NA_real_, bt_results_se = NA_real_)
    if (nrow(season_played) >= 2) {
      bt_teams <- sort(unique(c(season_played$home_team, season_played$away_team)))
      if (length(bt_teams) >= 2) {
        ref_team <- bt_teams[1]
        other_teams <- bt_teams[-1]
        # make.names() sidesteps as.data.frame()'s check.names mangling teams
        # with spaces (e.g. "West Coast") into differently-shaped column names
        safe_names <- make.names(other_teams, unique = TRUE)
        X <- matrix(0, nrow = nrow(season_played), ncol = length(other_teams),
                    dimnames = list(NULL, safe_names))
        for (i in seq_len(nrow(season_played))) {
          hi <- match(season_played$home_team[i], other_teams)
          ai <- match(season_played$away_team[i], other_teams)
          if (!is.na(hi)) X[i, hi] <- X[i, hi] + 1
          if (!is.na(ai)) X[i, ai] <- X[i, ai] - 1
        }
        y <- with(season_played, ifelse(actual_margin > 0, 1,
                                        ifelse(actual_margin < 0, 0, 0.5)))
        glm_df <- as.data.frame(X)
        glm_df$home_adv <- 1
        glm_df$y <- y
        bt_fit <- stats::glm(y ~ . - 1, data = glm_df, family = stats::binomial())
        bt_c <- .centre_pinned_fit(bt_fit, safe_names, other_teams, ref_team)
        bt_results_dt <- data.table::data.table(team = names(bt_c$est),
                                                bt_results = round(as.numeric(bt_c$est), 4),
                                                bt_results_se = round(as.numeric(bt_c$se), 4))
      }
    }
    strength_dt <- merge(strength_dt, bt_results_dt, by = "team", all.x = TRUE)

    # --- bt_model: Bradley-Terry fitted on the MODEL'S predicted probabilities
    # (this season's full predictions.parquet fixture set — played AND future
    # rounds, using home_win_prob), NOT actual results — that's what
    # bt_results is for. DISPLAY/REFERENCE ONLY — never a sim input. Mirrors
    # panna::fit_bt_ratings() (pannaverse/panna/R/team_rating.R): cross-entropy
    # optimisation via L-BFGS-B, mean-centered ratings, a home-advantage
    # parameter. Drops panna's Davidson draw parameter (nu) — AFL
    # predictions.parquet carries a single home_win_prob, not a W/D/L split,
    # and draws are ~1% of games, so a simplified 2-outcome (no-draw) variant
    # is used instead of fitting/estimating nu from a proxy. When the future
    # 612-row directed matchup table (18x17 pairs x2 venues) exists, refit this
    # on all ordered pairs instead of the fixture subset.
    season_fixtures <- preds[preds$season == current_season & !is.na(preds$home_win_prob), ]
    bt_model_dt <- data.table::data.table(team = strength_dt$team, bt_model = NA_real_)
    if (nrow(season_fixtures) >= 2) {
      bm_teams <- sort(unique(c(season_fixtures$home_team, season_fixtures$away_team)))
      if (length(bm_teams) >= 2) {
        n_bm <- length(bm_teams)
        idx_home <- match(season_fixtures$home_team, bm_teams)
        idx_away <- match(season_fixtures$away_team, bm_teams)
        p_obs <- pmin(pmax(season_fixtures$home_win_prob, 1e-6), 1 - 1e-6)
        loss_fn <- function(par) {
          r <- par[1:n_bm]; r <- r - mean(r)
          hadv <- par[n_bm + 1L]
          logit_p <- r[idx_home] - r[idx_away] + hadv
          p_model <- 1 / (1 + exp(-logit_p))
          p_model <- pmin(pmax(p_model, 1e-9), 1 - 1e-9)
          -sum(p_obs * log(p_model) + (1 - p_obs) * log(1 - p_model))
        }
        init <- c(rep(0, n_bm), 0.25)
        bm_fit <- stats::optim(init, loss_fn, method = "L-BFGS-B",
                               control = list(maxit = 200, factr = 1e7))
        r_bm <- bm_fit$par[1:n_bm]; r_bm <- r_bm - mean(r_bm)
        bt_model_dt <- data.table::data.table(team = bm_teams, bt_model = round(r_bm, 4))
      }
    }
    strength_dt <- merge(strength_dt, bt_model_dt, by = "team", all.x = TRUE)

    # --- pts_results / pts_model: POINTS-SCALE team strengths, fit by plain
    # least squares directly on match MARGINS — a Massey-style rating, as
    # opposed to bt_results/bt_model's log-odds win/loss scale above. The
    # log-odds scale is kept as-is (it's the right scale for win-prob/sim
    # transforms); this points scale exists purely for a "worth about +X
    # points vs average" display number, sitting alongside torp/residual_mean
    # which are already points-scale. DISPLAY/REFERENCE ONLY — never a sim
    # input, same as the bt_* columns.
    #
    # Model: margin_home = home_adv + s_home - s_away + error. Reuses the
    # same design-matrix construction as bt_results above (reference-team
    # column dropped to identify the fit, i.e. s_ref pinned to 0 pre-fit),
    # fit via lm() (closed-form least squares — margin is already a
    # continuous points scale, no logit/draw machinery needed), then
    # strengths are re-centered to sum-to-zero (mean-subtracted) post-fit so
    # "s_i" reads as points above/below a league-average team. This
    # pin-then-recenter identification is algebraically equivalent to a
    # sum-to-zero contrast constraint baked into the design matrix — simpler
    # to code and identical result for the *point estimates* (recentering is
    # just a location shift); the standard errors are, as with bt_results,
    # those of the centred strengths, from .centre_pinned_fit() (finite for
    # the reference team too).
    .fit_margin_strength <- function(games_df, margin_col) {
      games_df <- games_df[!is.na(games_df[[margin_col]]), ]
      teams <- sort(unique(c(games_df$home_team, games_df$away_team)))
      if (length(teams) < 2 || nrow(games_df) < 2) return(NULL)
      ref_team <- teams[1]
      other_teams <- teams[-1]
      safe_names <- make.names(other_teams, unique = TRUE)
      X <- matrix(0, nrow = nrow(games_df), ncol = length(other_teams),
                  dimnames = list(NULL, safe_names))
      for (i in seq_len(nrow(games_df))) {
        hi <- match(games_df$home_team[i], other_teams)
        ai <- match(games_df$away_team[i], other_teams)
        if (!is.na(hi)) X[i, hi] <- X[i, hi] + 1
        if (!is.na(ai)) X[i, ai] <- X[i, ai] - 1
      }
      lm_df <- as.data.frame(X)
      lm_df$home_adv <- 1
      lm_df$margin <- games_df[[margin_col]]
      fit <- stats::lm(margin ~ . - 1, data = lm_df)
      cf <- .centre_pinned_fit(fit, safe_names, other_teams, ref_team)
      list(
        strength = data.table::data.table(team = names(cf$est),
                                          strength    = round(as.numeric(cf$est), 3),
                                          strength_se = round(as.numeric(cf$se), 3)),
        home_adv = round(cf$home_adv, 3)
      )
    }

    pts_results_fit <- tryCatch(.fit_margin_strength(season_played, "actual_margin"),
                                error = function(e) NULL)
    pts_results_dt <- data.table::data.table(team = strength_dt$team,
                                             pts_results = NA_real_, pts_results_se = NA_real_)
    if (!is.null(pts_results_fit)) {
      pts_results_dt <- data.table::copy(pts_results_fit$strength)
      data.table::setnames(pts_results_dt, c("strength", "strength_se"),
                           c("pts_results", "pts_results_se"))
      cat("pts_results home advantage:", pts_results_fit$home_adv, "points\n")
    }
    strength_dt <- merge(strength_dt, pts_results_dt, by = "team", all.x = TRUE)

    # pred_margin across the FULL season fixture set (played + future rounds)
    # — the match model's own implied points-above-average per team. Same
    # 612-row directed-matchup-table caveat as bt_model above applies here.
    pts_model_fit <- tryCatch(.fit_margin_strength(season_fixtures, "pred_margin"),
                              error = function(e) NULL)
    pts_model_dt <- data.table::data.table(team = strength_dt$team,
                                           pts_model = NA_real_, pts_model_se = NA_real_)
    pts_home_adv_val <- NA_real_
    if (!is.null(pts_model_fit)) {
      pts_model_dt <- data.table::copy(pts_model_fit$strength)
      data.table::setnames(pts_model_dt, c("strength", "strength_se"),
                           c("pts_model", "pts_model_se"))
      pts_home_adv_val <- pts_model_fit$home_adv
      cat("pts_model home advantage:", pts_home_adv_val, "points\n")
    }
    strength_dt <- merge(strength_dt, pts_model_dt, by = "team", all.x = TRUE)
    strength_dt[, pts_home_adv := pts_home_adv_val]

    strength_dt[, season := current_season]
    strength_dt[, round := latest_round]
    strength_dt[, updated := as.character(Sys.time())]
    data.table::setcolorder(strength_dt, c("team", "torp", "residual_mean", "residual_se",
                                           "bt_results", "bt_results_se", "bt_model",
                                           "pts_results", "pts_results_se",
                                           "pts_model", "pts_model_se", "pts_home_adv",
                                           "season", "round", "updated"))

    write_parquet(as.data.frame(strength_dt), "blog/team-strength.parquet")
    cat("team-strength:", nrow(strength_dt), "teams\n")
    print(strength_dt[order(-bt_results), .(team, torp, residual_mean, bt_results, bt_model,
                                             pts_results, pts_model)])
  }, error = function(e) {
    message("::warning::Team-strength export failed, skipping team-strength.parquet: ",
            conditionMessage(e))
  })
} else {
  message("::warning::torp package not loaded — skipping simulations")
}

# --- Player EPV breakdown: where each player's value comes from -------------
# torp::player_epv_breakdown() splits every player-game's EPV into the 29
# box-score categories the credit model is built from, plus a per-channel
# `chain` residual holding the play-by-play value with no counting stat behind
# it. Plan: torpverse/docs/plans/PLAYER-EPV-BREAKDOWN-PLAN.md.
#
# Aggregated to per-player-SEASON here rather than shipped per player-game: the
# raw table is ~293k rows for 2026 alone and a browser does not need it. The
# page wants three numbers per category -- the player, his position, the league
# -- so all three ship in one table distinguished by `scope`, which is a single
# join for the site instead of three files.
#
# NOTE ON ORDERING: build-blog-data.yml checks out torp with no `ref:`, so it
# reads torp's DEFAULT BRANCH. This block is inert until player_epv_breakdown()
# is on torp `main`; the exists() guard makes that a skip rather than a failure.
if (torp_loaded && exists("player_epv_breakdown")) {
  tryCatch({
    seasons_bd <- sort(unique(all_ratings$season))
    seasons_bd <- seasons_bd[!is.na(seasons_bd)]
    bd <- data.table::as.data.table(
      torp::player_epv_breakdown(seasons = seasons_bd))

    # Per player-season. tog is per-game time on ground, so the per-80 figure
    # divides by summed tog rather than games -- dividing per-game EPV by mean
    # tog would over-credit anyone whose minutes vary.
    # Collapse to one row per player-match FIRST. `bd` carries 33 category rows
    # per player-match, all repeating the same tog, so summing tog directly
    # would multiply every player's minutes by 33.
    pm <- bd[, .(tog = tog[1]), by = .(player_id, season, match_id)]
    gms <- pm[, .(games = .N, tog_sum = sum(tog, na.rm = TRUE)),
              by = .(player_id, season)]

    # position_group must NOT be a grouping key. In player_game_data it is the
    # PER-MATCH listing (see torpverse/docs/reference/POSITIONS.md), so a player
    # named MIDFIELDER some weeks and MIDFIELDER_FORWARD others would split into
    # two rows per category -- each dividing by his FULL season games, so the
    # pair still sums correctly and the identity check still passes while the
    # profile page shows every category twice. Take his modal position instead.
    # Tie-break EXPLICITLY. `order(-N)` is a stable sort and data.table returns
    # groups in first-appearance order, so on a tie `.SD[1]` silently picks
    # whichever position appeared first in `bd`'s row order -- i.e. the player's
    # earliest game that season, which is not "modal" and is not stable if
    # upstream row order ever shifts. Since this decides both the position shown
    # AND which reference row he is compared against, a flip would move his
    # comparison with no underlying stat change. Alphabetical on ties is
    # arbitrary but deterministic, which is the property that matters.
    # (`N` counts breakdown rows, so it is 33x games at that position -- a
    # constant multiplier, harmless for ranking.)
    modal_pos <- bd[!is.na(position_group),
                    .N, by = .(player_id, season, position_group)
                    ][order(-N, position_group), .SD[1], by = .(player_id, season)
                      ][, .(player_id, season, position_group)]

    agg <- bd[, .(epv = sum(epv, na.rm = TRUE),
                  count = sum(stat, na.rm = TRUE)),
              by = .(player_id, season, channel, category)]
    agg <- merge(agg, modal_pos, by = c("player_id", "season"), all.x = TRUE)
    agg <- merge(agg, gms, by = c("player_id", "season"))
    agg[, `:=`(per_game = epv / games,
               per_80 = data.table::fifelse(tog_sum > 0, epv / tog_sum, NA_real_),
               count_per_game = count / games,
               scope = "player")]

    # POOLED, not a mean of per-player rates. The distinction is not cosmetic:
    # a mean over qualifying players weights a 5-game player equally with a
    # 25-game one, and "league average" on a public page reads as "what a typical
    # game produces", not "the average across players who cleared a bar". Pooling
    # is also independent of where that bar sits, so the number does not move if
    # the qualification rule is ever changed.
    #
    # No games filter here for the same reason: with pooled weighting a one-game
    # player contributes one game out of thousands rather than a full share, so
    # he needs no excluding. `players` and `games` ship alongside so the site can
    # show what the average is built from rather than being asked to trust it.
    ref <- function(by_cols, scope_label) {
      r <- agg[, .(per_game = sum(epv, na.rm = TRUE) / sum(games),
                   per_80 = data.table::fifelse(
                     sum(tog_sum, na.rm = TRUE) > 0,
                     sum(epv, na.rm = TRUE) / sum(tog_sum, na.rm = TRUE),
                     NA_real_),
                   count_per_game = sum(count, na.rm = TRUE) / sum(games),
                   players = .N,
                   games = as.integer(sum(games))),
               by = c(by_cols, "season", "channel", "category")]
      r[, scope := scope_label][]
    }
    league <- ref(character(0), "league")
    posn   <- ref("position_group", "position")

    out <- data.table::rbindlist(list(
      agg[, .(player_id, season, position_group, channel, category,
              per_game, per_80, count_per_game, games, players = NA_integer_,
              scope)],
      league[, .(player_id = NA_character_, season, position_group = NA_character_,
                 channel, category, per_game, per_80, count_per_game,
                 games, players, scope)],
      posn[, .(player_id = NA_character_, season, position_group, channel,
               category, per_game, per_80, count_per_game, games, players, scope)]
    ), use.names = TRUE)

    write_parquet(as.data.frame(out), "blog/player-epv-breakdown.parquet")
    cat("player-epv-breakdown:", nrow(out), "rows |",
        uniqueN(out[scope == "player"]$player_id), "players |",
        uniqueN(out$category), "categories |",
        "seasons", paste(range(out$season), collapse = "-"), "\n")
  }, error = function(e) {
    message("::warning::Player EPV breakdown failed, skipping player-epv-breakdown.parquet: ",
            conditionMessage(e))
  })
} else if (torp_loaded) {
  message("::warning::player_epv_breakdown() not found in this torp build — skipping player-epv-breakdown.parquet (expected until torp#158 is on main)")
}

# --- Play-type WPA breakdown + position/league baselines -------------------
# Compact per-season wpa-breakdown-{season}.parquet aggregating wpa_disp +
# wpa_recv by play-type category (plus pooled position & league baseline rows)
# so ITG can display Actual vs Position Expected WPA without downloading raw
# chain-events in the browser.
if (torp_loaded && length(pbp_files) > 0 && exists("game_logs") && nrow(game_logs) > 0) {
  dir.create("blog", showWarnings = FALSE)
  wpa_cols <- c("match_id", "description", "shot_at_goal", "player_id",
                "lead_player_id", "pos_team", "wpa", "wpa_disp", "wpa_recv")
  for (pbp_file in pbp_files) {
    pbp_season <- as.integer(sub(".*pbp_data_(\\d{4})_all\\.parquet$", "\\1", basename(pbp_file)))
    tryCatch({
      pbp_w <- read_parquet(pbp_file, col_select = any_of(wpa_cols))
      if (!"wpa" %in% names(pbp_w) && !all(c("wpa_disp", "wpa_recv") %in% names(pbp_w))) {
        next
      }
      disp_share <- if (exists("WP_CREDIT_DISP_SHARE")) WP_CREDIT_DISP_SHARE else 0.5
      wb <- build_wpa_breakdown(pbp_w, game_logs, season = pbp_season, disp_share = disp_share)
      out_file <- file.path("blog", paste0("wpa-breakdown-", pbp_season, ".parquet"))
      write_parquet(as.data.frame(wb), out_file)
      cat(basename(out_file), ":", nrow(wb), "rows |",
          data.table::uniqueN(wb[scope == "player"]$player_id), "players |",
          data.table::uniqueN(wb$category), "categories\n")
    }, error = function(e) {
      message("::warning::wpa-breakdown-", pbp_season, " failed: ", conditionMessage(e))
    })
  }
}

# --- Net Points play-type position/league baselines ------------------------
# If np_breakdown_{season}.parquet is present in source/ or blog/, emit
# blog/np-baselines-{season}.parquet so ITG can toggle Raw vs Position Expected.
np_bd_files <- c(
  list.files("source", pattern = "^np_breakdown_\\d{4}\\.parquet$", full.names = TRUE),
  list.files("blog", pattern = "^np-breakdown-\\d{4}\\.parquet$", full.names = TRUE)
)
if (length(np_bd_files) > 0 && exists("game_logs") && nrow(game_logs) > 0) {
  dir.create("blog", showWarnings = FALSE)
  seen_np_seasons <- integer(0)
  for (nf in np_bd_files) {
    np_season <- as.integer(sub(".*np[_-]breakdown[_-](\\d{4})\\.parquet$", "\\1", basename(nf)))
    if (is.na(np_season) || np_season %in% seen_np_seasons) next
    seen_np_seasons <- c(seen_np_seasons, np_season)
    tryCatch({
      nb <- read_parquet(nf)
      bl <- build_np_baselines(nb, game_logs, season = np_season)
      out_file <- file.path("blog", paste0("np-baselines-", np_season, ".parquet"))
      write_parquet(as.data.frame(bl), out_file)
      cat(basename(out_file), ":", nrow(bl), "rows |",
          data.table::uniqueN(bl$category), "categories\n")
    }, error = function(e) {
      message("::warning::np-baselines-", np_season, " failed: ", conditionMessage(e))
    })
  }
}
