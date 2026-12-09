from collections import defaultdict

from sqlalchemy import bindparam, text

from CTFd.cache import cache
from CTFd.models import db
from CTFd.utils import get_config
from CTFd.utils.dates import isoformat
from CTFd.utils.modes import generate_account_url
from CTFd.utils.scores import get_standings
from CTFd.utils.standings_engine import _cell, _parse_dt


@cache.memoize(timeout=60)
def get_scoreboard_detail(count, bracket_id=None):
    """
    Build the detailed scoreboard for the top ``count`` accounts.

    The ranking/score/tie-break portion is served from the standings engine.
    The per-account solve/award detail is fetched with two streaming SQL
    queries (instead of ORM objects with lazy challenge lookups) and assembled
    in Python.  The freeze and field set match the legacy implementation,
    including the fact that zero value solves/awards are still listed here.
    """
    response = {}

    standings = get_standings(count=count, bracket_id=bracket_id)

    team_ids = [team.account_id for team in standings]
    if not team_ids:
        return response

    freeze = get_config("freeze")

    solves_mapper = defaultdict(list)

    # All solves for the top accounts with the current challenge value in one
    # query.  Note this detail view intentionally does NOT exclude zero value
    # challenges, matching the legacy behaviour.
    account_col = _account_column()
    solve_sql = (
        "SELECT s.challenge_id, s.team_id, s.user_id, c.value AS value, s.date "
        "FROM solves s JOIN challenges c ON s.challenge_id = c.id "
        f"WHERE s.{account_col} IN :ids"
    )
    award_sql = (
        "SELECT a.team_id, a.user_id, a.value AS value, a.date "
        "FROM awards a "
        f"WHERE a.{account_col} IN :ids"
    )
    # expanding bindparam renders a portable IN (...) list on every backend
    ids_param = bindparam("ids", value=list(team_ids), expanding=True)
    params = {}
    if freeze:
        from CTFd.utils.dates import unix_time_to_utc

        freeze_dt = unix_time_to_utc(freeze)
        solve_sql += " AND s.date < :freeze"
        award_sql += " AND a.date < :freeze"
        params["freeze"] = freeze_dt

    for row in db.session.execute(text(solve_sql).bindparams(ids_param), params):
        account_id = _row_account_id(row)
        solves_mapper[account_id].append(
            {
                "challenge_id": _cell(row, "challenge_id"),
                "account_id": account_id,
                "team_id": _cell(row, "team_id"),
                "user_id": _cell(row, "user_id"),
                "value": _cell(row, "value"),
                "date": isoformat(_parse_dt(_cell(row, "date"))),
            }
        )

    for row in db.session.execute(text(award_sql).bindparams(ids_param), params):
        account_id = _row_account_id(row)
        solves_mapper[account_id].append(
            {
                "challenge_id": None,
                "account_id": account_id,
                "team_id": _cell(row, "team_id"),
                "user_id": _cell(row, "user_id"),
                "value": _cell(row, "value"),
                "date": isoformat(_parse_dt(_cell(row, "date"))),
            }
        )

    # Sort all solves/awards by date, as the legacy implementation did.
    for account_id in solves_mapper:
        solves_mapper[account_id] = sorted(
            solves_mapper[account_id], key=lambda k: k["date"]
        )

    for i, x in enumerate(standings):
        response[i + 1] = {
            "id": x.account_id,
            "account_url": generate_account_url(account_id=x.account_id),
            "name": x.name,
            "score": int(x.score),
            "bracket_id": x.bracket_id,
            "bracket_name": x.bracket_name,
            "solves": solves_mapper.get(x.account_id, []),
        }

    return response


def _account_column():
    return "team_id" if (get_config("user_mode") == "teams") else "user_id"


def _row_account_id(row):
    if get_config("user_mode") == "teams":
        return _cell(row, "team_id")
    return _cell(row, "user_id")
