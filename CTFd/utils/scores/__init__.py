from collections import namedtuple

from CTFd.cache import cache
from CTFd.utils.standings_engine import standings_engine

# Legacy get_team_standings rows expose the account id as ``team_id`` while
# get_standings exposes it as ``account_id``.
TeamStanding = namedtuple(
    "TeamStanding",
    [
        "team_id",
        "oauth_id",
        "name",
        "bracket_id",
        "bracket_name",
        "score",
        "date",
        "id",
        "hidden",
        "banned",
    ],
)


@cache.memoize(timeout=60)
def get_standings(count=None, bracket_id=None, admin=False, fields=None):
    """
    Get standings as an ordered list of rows containing account_id, name and
    score (plus oauth/bracket metadata and the internal tie-break keys).

    Ties are broken by who reached a given score first based on the solve/award
    ID.  Challenges & Awards with a value of zero are filtered out of the
    calculations to avoid incorrect tie breaks.

    The aggregation itself is served from the process local standings engine
    which applies the identical scoring, freeze and visibility rules as the
    original SQL queries but avoids re-scanning the full solves/awards tables
    on every cache invalidation.
    """
    if fields is None:
        fields = []

    snapshot = standings_engine.get_snapshot()
    standings = snapshot.standings(
        admin=admin, bracket_id=bracket_id, count=count
    )

    # ``fields`` was only ever used to append extra ORM columns; no caller in
    # the code base provides it.  Keep the parameter for API compatibility.
    return standings


@cache.memoize(timeout=60)
def get_team_standings(count=None, bracket_id=None, admin=False, fields=None):
    if fields is None:
        fields = []

    snapshot = standings_engine.get_snapshot()
    rows = snapshot.team_standings(
        admin=admin, bracket_id=bracket_id, count=count
    )
    return [
        TeamStanding(
            team_id=row.account_id,
            oauth_id=row.oauth_id,
            name=row.name,
            bracket_id=row.bracket_id,
            bracket_name=row.bracket_name,
            score=row.score,
            date=row.date,
            id=row.id,
            hidden=row.hidden,
            banned=row.banned,
        )
        for row in rows
    ]


@cache.memoize(timeout=60)
def get_user_standings(count=None, bracket_id=None, admin=False, fields=None):
    if fields is None:
        fields = []

    snapshot = standings_engine.get_snapshot()
    return snapshot.user_standings(
        admin=admin, bracket_id=bracket_id, count=count
    )
