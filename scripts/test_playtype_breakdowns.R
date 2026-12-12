# Unit tests for scripts/playtype_breakdowns.R
# Run from torpdata root: Rscript scripts/test_playtype_breakdowns.R

suppressPackageStartupMessages(library(data.table))
source("scripts/playtype_breakdowns.R")

# 1. Synthetic events with exact known wpa_disp and wpa_recv
ev <- data.table(
  match_id = c("M1", "M1", "M1", "M2"),
  description = c("Kick", "Kick", "Handball", "Contested Mark"),
  shot_at_goal = c(TRUE, FALSE, FALSE, FALSE),
  player_id = c("P1", "P1", "P2", "P3"),
  lead_player_id = c(NA_character_, "P2", "P1", NA_character_),
  wpa_disp = c(0.10, 0.04, -0.02, 0.05),
  wpa_recv = c(NA_real_, 0.04, -0.02, NA_real_)
)
gl <- data.table(
  match_id = c("M1", "M1", "M2"),
  season = c(2026L, 2026L, 2026L),
  player_id = c("P1", "P2", "P3"),
  position_group = c("MIDFIELDER_FORWARD", "MIDFIELDER", "KEY_DEFENDER"),
  tog = c(0.8, 0.9, 1.0)
)

wb <- build_wpa_breakdown(ev, gl, season = 2026L)

# Check MIDFIELDER_FORWARD collapsed to MEDIUM_FORWARD
stopifnot(!any(wb$position_group == "MIDFIELDER_FORWARD", na.rm = TRUE))
stopifnot(all(wb[scope == "player" & player_id == "P1"]$position_group == "MEDIUM_FORWARD"))

# Check exact per-player conservation: sum(wpa_total) == wpa_disp + wpa_recv
p1_sum <- sum(wb[scope == "player" & player_id == "P1"]$wpa_total)
p2_sum <- sum(wb[scope == "player" & player_id == "P2"]$wpa_total)
p3_sum <- sum(wb[scope == "player" & player_id == "P3"]$wpa_total)
stopifnot(abs(p1_sum - (0.10 + 0.04 - 0.02)) < 1e-6)
stopifnot(abs(p2_sum - (-0.02 + 0.04)) < 1e-6)
stopifnot(abs(p3_sum - 0.05) < 1e-6)

# Check league & position baselines present with zero NaN/Inf
stopifnot(all(c("player", "position", "league") %in% unique(wb$scope)))
stopifnot(sum(is.nan(wb$per_game) | is.infinite(wb$per_game)) == 0L)
stopifnot(sum(is.nan(wb$per_80) | is.infinite(wb$per_80)) == 0L)

# 2. Synthetic np_breakdown baselines
nb <- data.table(
  match_id = c("M1", "M1", "M1", "M2"),
  player_id = c("P1", "P1", "P2", "P3"),
  category = c("Kick", "Receiving a kick", "Kick", "Winning a contest (mark/spoil)"),
  value = c(3.0, 1.5, -1.0, 2.5)
)
bl <- build_np_baselines(nb, gl, season = 2026L)
stopifnot(all(c("league", "position") %in% unique(bl$scope)))
stopifnot(!any(bl$position_group == "MIDFIELDER_FORWARD", na.rm = TRUE))
# League Kick per_game = (3.0 - 1.0) / 3 total player-games = 0.666667
lg_kick <- bl[scope == "league" & category == "Kick"]$per_game
stopifnot(abs(lg_kick - 2 / 3) < 1e-5)

cat("All playtype_breakdowns.R tests PASSED.\n")
