# Play-type WPA breakdown and Net Points position/league baselines for ITG blog.
#
# Provides two clean, reusable builders consumed by build_blog_data.R and
# sort_np_breakdown.R:
#   1. build_wpa_breakdown()  -> blog/wpa-breakdown-{season}.parquet
#      Aggregates wpa_disp + wpa_recv by play-type category from PBP or
#      chain-events, plus pooled position and league baseline rows (`scope`).
#   2. build_np_baselines()   -> blog/np-baselines-{season}.parquet
#      Computes pooled position and league per-game / per-80 expectations per
#      Net Points play-type category so ITG can toggle Raw vs Position Expected.

.collapse_pos_group <- function(x) {
  x <- as.character(x)
  ifelse(x == "MIDFIELDER_FORWARD", "MEDIUM_FORWARD", x)
}

#' Classify a PBP or chain-events row into a WPA play-type category
#'
#' @param description Character event description.
#' @param shot_at_goal Logical or numeric indicator for shot rows (optional).
#' @param role Character, "disposer" or "receiver".
#' @return Character vector of play-type labels.
classify_wpa_play_type <- function(description, shot_at_goal = NULL,
                                   role = c("disposer", "receiver")) {
  role <- match.arg(role)
  d <- as.character(description)
  d[is.na(d)] <- ""
  is_shot <- if (is.null(shot_at_goal)) {
    rep(FALSE, length(d))
  } else {
    !is.na(shot_at_goal) & as.logical(shot_at_goal)
  }

  if (role == "receiver") {
    return(data.table::fcase(
      d == "Kick",     "Receiving a kick",
      d == "Handball", "Receiving a handball",
      default =        "Receiving (other)"
    ))
  }

  data.table::fcase(
    d == "Kick" & is_shot,                           "Kick (shot at goal)",
    d == "Kick",                                     "Kick (general play)",
    d == "Handball",                                 "Handball",
    d == "Ground Kick",                              "Ground kick",
    d == "Bounce",                                   "Bounce",
    grepl("^Free For", d),                           "Free kick",
    grepl("Contested Mark|Pack Mark", d),            "Marking (contested)",
    d == "Uncontested Mark",                         "Marking (uncontested)",
    d == "Handball Received",                        "Taking a handball",
    grepl("Gather|Loose Ball|Hard Ball|Crumb", d),   "Gathering / ground ball",
    grepl("Centre Bounce|Ball Up|Out of Bounds|Hitout|Throw", d), "Stoppage / hitout",
    default =                                        "Other play"
  )
}

#' Build compact play-type WPA breakdown with position and league baselines
#'
#' Aggregates per-row `wpa_disp` (credited to `player_id`) and `wpa_recv`
#' (credited to `lead_player_id`) by play-type category for one season, and
#' appends pooled `"position"` and `"league"` baseline rows so the blog can
#' display Actual vs Position Expected WPA from a single compact parquet.
#'
#' Conservation invariant: for every player in the output, `sum(wpa_total)`
#' across categories matches `sum(wpa_disp) + sum(wpa_recv)` to within `tol`.
#'
#' @param events Data frame or data.table from `chain-events-{season}.parquet`
#'   or `pbp_data_{season}_all.parquet` (carrying `match_id`, `description`,
#'   `player_id`, `lead_player_id`, and either `wpa_disp`/`wpa_recv` or `wpa`).
#' @param game_logs Data frame with per player-match `match_id`, `player_id`,
#'   `position_group`, and `tog` (or `time_on_ground_percentage`).
#' @param season Integer season year.
#' @param disp_share Disposer share if `wpa_disp`/`wpa_recv` need to be derived
#'   from `wpa` via `torp::attach_per_row_wpa_split()`.
#' @param tol Conservation tolerance (default `1e-9`).
#'
#' @return A data.table with columns: `player_id`, `season`, `position_group`,
#'   `role`, `category`, `wpa_total`, `per_game`, `per_80`, `events`, `games`,
#'   `players`, `scope`.
build_wpa_breakdown <- function(events, game_logs, season,
                                disp_share = 0.5, tol = 1e-9) {
  ev <- data.table::as.data.table(events)
  gl <- data.table::as.data.table(game_logs)
  season <- as.integer(season)

  if (!all(c("wpa_disp", "wpa_recv") %in% names(ev))) {
    if (!exists("attach_per_row_wpa_split", mode = "function")) {
      stop("events lacks wpa_disp/wpa_recv and attach_per_row_wpa_split() is not loaded")
    }
    ev <- data.table::as.data.table(
      attach_per_row_wpa_split(ev, disp_share = disp_share)
    )
  }

  # Disposer credits (player_id)
  has_shot <- "shot_at_goal" %in% names(ev)
  disp_rows <- ev[!is.na(player_id) & !is.na(wpa_disp) & is.finite(wpa_disp)]
  disp_rows[, `:=`(
    pid = as.character(player_id),
    category = classify_wpa_play_type(
      description,
      if (has_shot) shot_at_goal else NULL,
      role = "disposer"
    ),
    role = "disposer",
    val = as.numeric(wpa_disp)
  )]
  disp_agg <- disp_rows[, .(
    wpa_total = sum(val),
    events = .N
  ), by = .(player_id = pid, role, category)]

  # Receiver credits (lead_player_id)
  recv_rows <- ev[!is.na(lead_player_id) & !is.na(wpa_recv) & is.finite(wpa_recv) & wpa_recv != 0]
  recv_rows[, `:=`(
    pid = as.character(lead_player_id),
    category = classify_wpa_play_type(description, NULL, role = "receiver"),
    role = "receiver",
    val = as.numeric(wpa_recv)
  )]
  recv_agg <- recv_rows[, .(
    wpa_total = sum(val),
    events = .N
  ), by = .(player_id = pid, role, category)]

  agg <- data.table::rbindlist(list(disp_agg, recv_agg), use.names = TRUE)
  if (nrow(agg) == 0L) {
    stop("build_wpa_breakdown: zero credited WPA rows for season ", season)
  }

  # Conservation check against raw wpa_disp + wpa_recv sums per player
  raw_disp <- disp_rows[, .(d = sum(val)), by = .(player_id = pid)]
  raw_recv <- recv_rows[, .(r = sum(val)), by = .(player_id = pid)]
  raw_tot <- merge(raw_disp, raw_recv, by = "player_id", all = TRUE)
  raw_tot[is.na(d), d := 0]
  raw_tot[is.na(r), r := 0]
  raw_tot[, raw_wpa := d + r]
  agg_tot <- agg[, .(agg_wpa = sum(wpa_total)), by = player_id]
  chk <- merge(raw_tot[, .(player_id, raw_wpa)], agg_tot, by = "player_id", all = TRUE)
  chk[is.na(raw_wpa), raw_wpa := 0]
  chk[is.na(agg_wpa), agg_wpa := 0]
  max_gap <- max(abs(chk$raw_wpa - chk$agg_wpa))
  if (!is.finite(max_gap) || max_gap > tol) {
    stop(sprintf("build_wpa_breakdown conservation FAILED (season %d): max gap = %.3e", season, max_gap))
  }

  # Player games, TOG, and deterministic modal position from game_logs
  s_val <- as.integer(season)
  if ("season" %in% names(gl)) gl <- gl[as.integer(season) == s_val]
  gl_dt <- data.table::copy(gl)
  gl_dt[, player_id := as.character(player_id)]
  gl_dt[, match_id := as.character(match_id)]

  tog_col <- intersect(c("tog", "time_on_ground_percentage"), names(gl_dt))[1]
  if (is.na(tog_col)) {
    gl_dt[, .tog := 1]
  } else {
    tv <- as.numeric(gl_dt[[tog_col]])
    # Handle 0-100 percentage vs 0-1 fraction cleanly
    med_tv <- stats::median(tv, na.rm = TRUE)
    if (is.finite(med_tv) && med_tv > 2) tv <- tv / 100
    tv[!is.finite(tv) | tv <= 0] <- NA_real_
    gl_dt[, .tog := tv]
  }
  pos_col <- intersect(c("position_group", "position"), names(gl_dt))[1]
  if (is.na(pos_col)) {
    gl_dt[, .pos := NA_character_]
  } else {
    gl_dt[, .pos := .collapse_pos_group(get(pos_col))]
  }

  pm <- unique(gl_dt[, .(player_id, match_id, .tog, .pos)], by = c("player_id", "match_id"))
  gms <- pm[, .(
    games = .N,
    tog_sum = sum(.tog, na.rm = TRUE)
  ), by = player_id]
  modal_pos <- pm[!is.na(.pos), .N, by = .(player_id, position_group = .pos)][
    order(-N, position_group), .SD[1L], by = player_id
  ][, .(player_id, position_group)]

  # Attach games/TOG/position; fallback to match count from events if player absent from gl
  ev_gms <- unique(rbind(
    disp_rows[, .(player_id = pid, match_id = as.character(match_id))],
    recv_rows[, .(player_id = pid, match_id = as.character(match_id))]
  ))[, .(ev_games = .N), by = player_id]

  agg <- merge(agg, gms, by = "player_id", all.x = TRUE)
  agg <- merge(agg, ev_gms, by = "player_id", all.x = TRUE)
  agg[is.na(games) | games <= 0L, games := ev_games]
  agg[is.na(tog_sum) | tog_sum <= 0, tog_sum := as.numeric(games)]
  agg[, ev_games := NULL]
  agg <- merge(agg, modal_pos, by = "player_id", all.x = TRUE)

  agg[, `:=`(
    season = season,
    per_game = wpa_total / games,
    per_80 = data.table::fifelse(tog_sum > 0, wpa_total / tog_sum, NA_real_),
    players = NA_integer_,
    scope = "player"
  )]

  # Pooled position and league baselines using TOTAL games and TOG in each group
  # (not only players who happened to have >0 events in that category).
  pm_pos <- merge(gms, modal_pos, by = "player_id", all.x = TRUE)
  league_denom <- pm_pos[, .(
    denom_games = as.integer(sum(games)),
    denom_tog = sum(tog_sum, na.rm = TRUE),
    denom_players = .N
  )]
  pos_denom <- pm_pos[!is.na(position_group), .(
    denom_games = as.integer(sum(games)),
    denom_tog = sum(tog_sum, na.rm = TRUE),
    denom_players = .N
  ), by = position_group]

  league <- agg[, .(
    wpa_total = sum(wpa_total, na.rm = TRUE),
    events = as.integer(sum(events, na.rm = TRUE))
  ), by = .(role, category)]
  league[, `:=`(
    player_id = NA_character_,
    season = s_val,
    position_group = NA_character_,
    games = league_denom$denom_games,
    players = league_denom$denom_players,
    per_game = wpa_total / league_denom$denom_games,
    per_80 = if (is.finite(league_denom$denom_tog) && league_denom$denom_tog > 0) {
      wpa_total / league_denom$denom_tog
    } else {
      rep(NA_real_, .N)
    },
    scope = "league"
  )]

  posn <- agg[!is.na(position_group), .(
    wpa_total = sum(wpa_total, na.rm = TRUE),
    events = as.integer(sum(events, na.rm = TRUE))
  ), by = .(position_group, role, category)]
  posn <- merge(posn, pos_denom, by = "position_group", all.x = TRUE)
  posn[, `:=`(
    player_id = NA_character_,
    season = season,
    games = denom_games,
    players = denom_players,
    per_game = wpa_total / denom_games,
    per_80 = data.table::fifelse(denom_tog > 0, wpa_total / denom_tog, NA_real_),
    scope = "position"
  )]
  posn[, c("denom_games", "denom_tog", "denom_players") := NULL]

  cols_out <- c("player_id", "season", "position_group", "role", "category",
                "wpa_total", "per_game", "per_80", "events", "games", "players", "scope")
  out <- data.table::rbindlist(list(
    agg[, ..cols_out],
    league[, ..cols_out],
    posn[, ..cols_out]
  ), use.names = TRUE)

  # Round floats cleanly for compact parquet storage without breaking conservation
  out[, `:=`(
    wpa_total = round(wpa_total, 6),
    per_game = round(per_game, 6),
    per_80 = round(per_80, 6)
  )]
  data.table::setorder(out, scope, position_group, player_id, role, category)
  out[]
}

#' Build position and league baselines for Net Points play-type breakdowns
#'
#' Computes pooled per-game and per-80 baseline expectations by play-type
#' category from `np-breakdown-{season}.parquet`, enabling Raw vs Position
#' Expected toggles on the ITG player page.
#'
#' @param np_breakdown Data frame with `match_id`, `player_id`, `category`,
#'   `value` (from `np-breakdown-{season}.parquet`).
#' @param game_logs Data frame with `match_id`, `player_id`, `position_group`,
#'   and `tog` (or `time_on_ground_percentage`).
#' @param season Integer season year.
#'
#' @return A data.table with columns: `season`, `scope`, `position_group`,
#'   `category`, `total_value`, `per_game`, `per_80`, `games`, `players`.
build_np_baselines <- function(np_breakdown, game_logs, season) {
  nb <- data.table::as.data.table(np_breakdown)
  gl <- data.table::as.data.table(game_logs)
  season <- as.integer(season)

  need <- c("match_id", "player_id", "category", "value")
  miss <- setdiff(need, names(nb))
  if (length(miss) > 0L) {
    stop("build_np_baselines: np_breakdown missing ", paste(miss, collapse = ", "))
  }

  nb_dt <- nb[, .(
    match_id = as.character(match_id),
    player_id = as.character(player_id),
    category = as.character(category),
    value = as.numeric(value)
  )]

  s_val <- as.integer(season)
  if ("season" %in% names(gl)) gl <- gl[as.integer(season) == s_val]
  gl_dt <- data.table::copy(gl)
  gl_dt[, `:=`(match_id = as.character(match_id), player_id = as.character(player_id))]

  tog_col <- intersect(c("tog", "time_on_ground_percentage"), names(gl_dt))[1]
  if (is.na(tog_col)) {
    gl_dt[, .tog := 1]
  } else {
    tv <- as.numeric(gl_dt[[tog_col]])
    med_tv <- stats::median(tv, na.rm = TRUE)
    if (is.finite(med_tv) && med_tv > 2) tv <- tv / 100
    tv[!is.finite(tv) | tv <= 0] <- NA_real_
    gl_dt[, .tog := tv]
  }
  pos_col <- intersect(c("position_group", "position"), names(gl_dt))[1]
  if (is.na(pos_col)) {
    gl_dt[, .pos := NA_character_]
  } else {
    gl_dt[, .pos := .collapse_pos_group(get(pos_col))]
  }

  pm <- unique(gl_dt[, .(match_id, player_id, .tog, position_group = .pos)],
               by = c("match_id", "player_id"))
  nb_j <- merge(nb_dt, pm[, .(match_id, player_id, position_group)],
                by = c("match_id", "player_id"), all.x = TRUE)

  # Denominators over the player-matches actually present in np_breakdown
  pm_in <- unique(nb_j[, .(match_id, player_id)])
  pm_in <- merge(pm_in, pm, by = c("match_id", "player_id"), all.x = TRUE)
  pm_in[is.na(.tog), .tog := 1]

  lg_d <- pm_in[, .(
    games = .N,
    tog_sum = sum(.tog, na.rm = TRUE),
    players = data.table::uniqueN(player_id)
  )]
  pos_d <- pm_in[!is.na(position_group), .(
    games = .N,
    tog_sum = sum(.tog, na.rm = TRUE),
    players = data.table::uniqueN(player_id)
  ), by = position_group]

  lg <- nb_j[, .(total_value = sum(value, na.rm = TRUE)), by = category]
  lg[, `:=`(
    season = s_val,
    scope = "league",
    position_group = NA_character_,
    per_game = total_value / lg_d$games,
    per_80 = if (is.finite(lg_d$tog_sum) && lg_d$tog_sum > 0) {
      total_value / lg_d$tog_sum
    } else {
      rep(NA_real_, .N)
    },
    games = lg_d$games,
    players = lg_d$players
  )]

  ps <- nb_j[!is.na(position_group), .(total_value = sum(value, na.rm = TRUE)),
             by = .(position_group, category)]
  ps <- merge(ps, pos_d, by = "position_group", all.x = TRUE)
  ps[, `:=`(
    season = season,
    scope = "position",
    per_game = total_value / games,
    per_80 = data.table::fifelse(tog_sum > 0, total_value / tog_sum, NA_real_)
  )]
  ps[, tog_sum := NULL]

  cols_out <- c("season", "scope", "position_group", "category",
                "total_value", "per_game", "per_80", "games", "players")
  out <- data.table::rbindlist(list(lg[, ..cols_out], ps[, ..cols_out]), use.names = TRUE)
  out[, `:=`(
    total_value = round(total_value, 4),
    per_game = round(per_game, 6),
    per_80 = round(per_80, 6)
  )]
  data.table::setorder(out, scope, position_group, category)
  out[]
}
