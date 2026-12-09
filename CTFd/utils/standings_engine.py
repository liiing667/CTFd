"""
In-memory standings engine.

The legacy scoreboard recomputes every account aggregate, tie-break key and
ordering from the full ``solves``/``awards`` tables every time the standings
cache is invalidated (which happens on every confirmed solve, award or
account change).  This module keeps a compact process-local materialized view
of the score aggregates so a full scoreboard can be assembled without
re-running the expensive SQL aggregation work.

Design notes
------------
* SQL performs the grouping/summing (streamed, no ORM objects) while Python
  keeps only one fixed-size record per account/user.  At the target scale
  (2000 teams, 10000 users, 100k solves) the resident footprint stays in the
  low single-digit MiB range.
* Both the complete (admin) and freeze-filtered (public) aggregates are
  derived from the same loaded records, so public and admin scoreboards always
  reflect one consistent set of confirmed results while keeping the original
  visibility rules.
* The view is rebuilt lazily from the authoritative tables and is invalidated
  whenever :func:`CTFd.cache.clear_standings` runs - the exact moments the
  legacy memoized caches were dropped - so stale results can never be served.
"""

import datetime
import threading
from collections import namedtuple

from sqlalchemy import text


# Public/admin standings rows mirror the columns of the legacy
# get_standings/get_team_standings SQLAlchemy queries.
StandingRow = namedtuple(
    "StandingRow",
    [
        "account_id",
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

UserStandingRow = namedtuple(
    "UserStandingRow",
    [
        "user_id",
        "oauth_id",
        "name",
        "team_id",
        "bracket_id",
        "bracket_name",
        "score",
        "date",
        "id",
        "hidden",
        "banned",
    ],
)


def _parse_dt(value):
    """Parse a SQLite stored datetime (text) into a datetime.datetime."""
    if value is None or isinstance(value, datetime.datetime):
        return value
    value = str(value)
    for fmt in ("%Y-%m-%d %H:%M:%S.%f", "%Y-%m-%d %H:%M:%S"):
        try:
            return datetime.datetime.strptime(value, fmt)
        except ValueError:
            pass
    return datetime.datetime.fromisoformat(value)


def _freeze_dt(freeze):
    return datetime.datetime.utcfromtimestamp(int(freeze))


def _freeze_string(freeze):
    """
    Render the freeze timestamp in the exact fixed-width textual format used
    for stored solve/award dates so the two can be compared lexicographically.
    """
    return _freeze_dt(freeze).strftime("%Y-%m-%d %H:%M:%S.%f")


def _cell(row, key):
    """
    Read a column by alias from either a SQLAlchemy Row (attribute access) or
    a DBAPI mapping row such as sqlite3.Row (key access).
    """
    try:
        return row[key]
    except (TypeError, IndexError, KeyError):
        try:
            return getattr(row, key)
        except AttributeError:
            return None


class StandingsSnapshot:
    """
    Compact materialized view.

    Per account/user we store parallel arrays indexed by the record id:

    * ``score``      - running total of non-zero contributions
    * ``max_id``     - id of the latest scoring event (tie-break)
    * ``max_date``   - date of the latest scoring event (tie-break)
    * ``pre_score`` / ``pre_max_id`` / ``pre_max_date`` - the same values
      restricted to events strictly before the configured freeze.

    Metadata (names, brackets, hidden/banned flags) is held in plain dicts.
    """

    def __init__(
        self,
        user_mode,
        freeze,
        accounts,
        users,
        team_score,
        team_max_id,
        team_max_date,
        team_pre_score,
        team_pre_max_id,
        team_pre_max_date,
        user_score,
        user_max_id,
        user_max_date,
        user_pre_score,
        user_pre_max_id,
        user_pre_max_date,
    ):
        self.user_mode = user_mode
        self.freeze = freeze
        self.accounts = accounts
        self.users = users
        # team_id -> ordered list of member user ids (all members, including
        # hidden/banned ones; visibility is applied at read time)
        self.team_members = self._build_team_members(users)

        self.team_score = team_score
        self.team_max_id = team_max_id
        self.team_max_date = team_max_date
        self.team_pre_score = team_pre_score
        self.team_pre_max_id = team_pre_max_id
        self.team_pre_max_date = team_pre_max_date

        self.user_score = user_score
        self.user_max_id = user_max_id
        self.user_max_date = user_max_date
        self.user_pre_score = user_pre_score
        self.user_pre_max_id = user_pre_max_id
        self.user_pre_max_date = user_pre_max_date

        self._team_order_admin = None
        self._team_order_public = None
        self._user_order_admin = None
        self._user_order_public = None

    @staticmethod
    def _build_team_members(users):
        members = {}
        for user_id in sorted(users):
            team_id = users[user_id]["team_id"]
            if team_id is None:
                continue
            members.setdefault(team_id, []).append(user_id)
        return members

    # ------------------------------------------------------------------
    # Ordering
    # ------------------------------------------------------------------
    def _order(self, ids, score_arr, date_arr, id_arr):
        # ORDER BY score DESC, date ASC, id ASC - identical to the legacy SQL.
        return sorted(
            ids,
            key=lambda i: (-score_arr[i], date_arr[i], id_arr[i]),
        )

    def ordered_account_ids(self, admin):
        if self.user_mode == "teams":
            if admin:
                if self._team_order_admin is None:
                    ids = [
                        i
                        for i in self.accounts
                        if self.team_max_id[i] is not None
                    ]
                    self._team_order_admin = self._order(
                        ids, self.team_score, self.team_max_date, self.team_max_id
                    )
                return self._team_order_admin
            if self._team_order_public is None:
                ids = [
                    i
                    for i in self.accounts
                    if self.team_pre_max_id[i] is not None
                ]
                self._team_order_public = self._order(
                    ids,
                    self.team_pre_score,
                    self.team_pre_max_date,
                    self.team_pre_max_id,
                )
            return self._team_order_public
        if admin:
            if self._user_order_admin is None:
                ids = [i for i in self.users if self.user_max_id[i] is not None]
                self._user_order_admin = self._order(
                    ids, self.user_score, self.user_max_date, self.user_max_id
                )
            return self._user_order_admin
        if self._user_order_public is None:
            ids = [i for i in self.users if self.user_pre_max_id[i] is not None]
            self._user_order_public = self._order(
                ids,
                self.user_pre_score,
                self.user_pre_max_date,
                self.user_pre_max_id,
            )
        return self._user_order_public

    @staticmethod
    def _visible(meta, admin):
        return admin or (not meta["banned"] and not meta["hidden"])

    def standings(self, admin=False, bracket_id=None, count=None):
        score_arr = (
            self.team_score if self.user_mode == "teams" else self.user_score
        )
        date_arr = (
            self.team_max_date if self.user_mode == "teams" else self.user_max_date
        )
        id_arr = self.team_max_id if self.user_mode == "teams" else self.user_max_id
        if not admin:
            score_arr = (
                self.team_pre_score
                if self.user_mode == "teams"
                else self.user_pre_score
            )
            date_arr = (
                self.team_pre_max_date
                if self.user_mode == "teams"
                else self.user_pre_max_date
            )
            id_arr = (
                self.team_pre_max_id
                if self.user_mode == "teams"
                else self.user_pre_max_id
            )

        rows = []
        for account_id in self.ordered_account_ids(admin):
            meta = self.accounts.get(account_id)
            if meta is None or not self._visible(meta, admin):
                continue
            if bracket_id is not None and meta["bracket_id"] != bracket_id:
                continue
            rows.append(
                StandingRow(
                    account_id=account_id,
                    oauth_id=meta["oauth_id"],
                    name=meta["name"],
                    bracket_id=meta["bracket_id"],
                    bracket_name=meta["bracket_name"],
                    score=score_arr[account_id],
                    date=date_arr[account_id],
                    id=id_arr[account_id],
                    hidden=meta["hidden"],
                    banned=meta["banned"],
                )
            )
        return rows[:count] if count is not None else rows

    def team_standings(self, admin=False, bracket_id=None, count=None):
        if admin:
            score_arr, date_arr, id_arr = (
                self.team_score,
                self.team_max_date,
                self.team_max_id,
            )
        else:
            score_arr, date_arr, id_arr = (
                self.team_pre_score,
                self.team_pre_max_date,
                self.team_pre_max_id,
            )
        rows = []
        for team_id in self.ordered_account_ids(admin):
            meta = self.accounts.get(team_id)
            if meta is None or not self._visible(meta, admin):
                continue
            if bracket_id is not None and meta["bracket_id"] != bracket_id:
                continue
            rows.append(
                StandingRow(
                    account_id=team_id,
                    oauth_id=meta["oauth_id"],
                    name=meta["name"],
                    bracket_id=meta["bracket_id"],
                    bracket_name=meta["bracket_name"],
                    score=score_arr[team_id],
                    date=date_arr[team_id],
                    id=id_arr[team_id],
                    hidden=meta["hidden"],
                    banned=meta["banned"],
                )
            )
        return rows[:count] if count is not None else rows

    def user_standings(self, admin=False, bracket_id=None, count=None):
        if admin:
            score_arr, date_arr, id_arr = (
                self.user_score,
                self.user_max_date,
                self.user_max_id,
            )
        else:
            score_arr, date_arr, id_arr = (
                self.user_pre_score,
                self.user_pre_max_date,
                self.user_pre_max_id,
            )
        rows = []
        for user_id in self.ordered_account_ids(admin):
            meta = self.users.get(user_id)
            if meta is None or not self._visible(meta, admin):
                continue
            if bracket_id is not None and meta["bracket_id"] != bracket_id:
                continue
            rows.append(
                UserStandingRow(
                    user_id=user_id,
                    oauth_id=meta["oauth_id"],
                    name=meta["name"],
                    team_id=meta["team_id"],
                    bracket_id=meta["bracket_id"],
                    bracket_name=meta["bracket_name"],
                    score=score_arr[user_id],
                    date=date_arr[user_id],
                    id=id_arr[user_id],
                    hidden=meta["hidden"],
                    banned=meta["banned"],
                )
            )
        return rows[:count] if count is not None else rows


class StandingsEngine:
    """
    Process-wide holder of the current :class:`StandingsSnapshot`.

    The snapshot is created lazily and replaced whenever the standings cache
    is invalidated.  A double-checked lock keeps concurrent requests safe
    while leaving the read path effectively lock free.
    """

    # Tables whose writes may change the scoreboard.  Used by the session
    # event safety net so a missed explicit invalidation cannot leave the
    # engine serving stale data.
    _SCORE_TABLES = frozenset(
        ["solves", "awards", "challenges", "users", "teams", "config"]
    )
    # Writes to these tables can change names, brackets or hidden/banned
    # visibility and therefore require reloading account metadata.
    _META_TABLES = frozenset(["users", "teams", "brackets"])

    def __init__(self):
        self._lock = threading.Lock()
        self._snapshot = None
        self._listeners_registered = False
        # Account metadata only changes on user/team/bracket writes, which are
        # far rarer than solves.  Cache it across solve/award-only updates.
        self._meta = None

    def invalidate(self):
        # Default invalidation treats every change as potentially affecting
        # metadata; explicit score-only updates call invalidate_scores().
        self.invalidate_all()

    def invalidate_all(self):
        with self._lock:
            self._snapshot = None
            self._meta = None

    def invalidate_scores(self):
        """Drop aggregates but keep the cached account/user metadata."""
        with self._lock:
            self._snapshot = None

    def invalidate_metadata(self):
        with self._lock:
            self._meta = None
            self._snapshot = None

    def get_snapshot(self):
        snapshot = self._snapshot
        if snapshot is not None:
            return snapshot
        with self._lock:
            if self._snapshot is None:
                self._snapshot = self._build_snapshot()
            return self._snapshot

    def register_session_listeners(self, session_factory):
        """Invalidate the snapshot when score-affecting tables are committed."""
        if self._listeners_registered:
            return
        from sqlalchemy import event

        engine = self
        score_tables = self._SCORE_TABLES
        meta_tables = self._META_TABLES

        @event.listens_for(session_factory, "after_flush")
        def _watch_score_tables(session_, flush_context):
            for obj in (*session_.new, *session_.dirty, *session_.deleted):
                table = getattr(getattr(obj, "__table__", None), "name", None)
                if table in score_tables:
                    session_._standings_engine_dirty = True
                    if table in meta_tables:
                        session_._standings_engine_meta_dirty = True
                    break

        @event.listens_for(session_factory, "after_commit")
        def _invalidate_after_commit(session_):
            if getattr(session_, "_standings_engine_dirty", False):
                session_._standings_engine_dirty = False
                if getattr(session_, "_standings_engine_meta_dirty", False):
                    session_._standings_engine_meta_dirty = False
                    engine.invalidate_all()
                else:
                    engine.invalidate_scores()

        @event.listens_for(session_factory, "after_rollback")
        def _clear_dirty_after_rollback(session_):
            session_._standings_engine_dirty = False
            session_._standings_engine_meta_dirty = False

        self._listeners_registered = True

    # ------------------------------------------------------------------
    # Snapshot construction
    # ------------------------------------------------------------------
    def _build_snapshot(self):
        from CTFd.models import db
        from CTFd.utils import get_config

        user_mode = get_config("user_mode") or "users"
        freeze = get_config("freeze")
        freeze_dt = _freeze_string(freeze) if freeze else None

        # Account/user metadata is reused across score-only rebuilds.  A
        # user/team/bracket write (or full invalidation) clears this cache.
        if self._meta is None or self._meta[0] != user_mode:
            bracket_names = {
                _cell(row, "id"): _cell(row, "name")
                for row in db.session.execute(
                    text("SELECT id, name FROM brackets")
                )
            }
            accounts, max_account_id = self._load_accounts(db, user_mode)
            users, max_user_id = self._load_users(db, bracket_names)
            self._annotate_brackets(accounts, bracket_names)
            self._meta = (
                user_mode,
                accounts,
                max_account_id,
                users,
                max_user_id,
            )
        (
            _meta_mode,
            accounts,
            max_account_id,
            users,
            max_user_id,
        ) = self._meta

        (
            team_score,
            team_max_id,
            team_max_date,
            team_pre_score,
            team_pre_max_id,
            team_pre_max_date,
            user_score,
            user_max_id,
            user_max_date,
            user_pre_score,
            user_pre_max_id,
            user_pre_max_date,
        ) = self._load_all_aggregates(
            db,
            team_size=max_account_id + 1,
            user_size=max_user_id + 1,
            freeze_dt=freeze_dt,
        )

        return StandingsSnapshot(
            user_mode=user_mode,
            freeze=freeze,
            accounts=accounts,
            users=users,
            team_score=team_score,
            team_max_id=team_max_id,
            team_max_date=team_max_date,
            team_pre_score=team_pre_score,
            team_pre_max_id=team_pre_max_id,
            team_pre_max_date=team_pre_max_date,
            user_score=user_score,
            user_max_id=user_max_id,
            user_max_date=user_max_date,
            user_pre_score=user_pre_score,
            user_pre_max_id=user_pre_max_id,
            user_pre_max_date=user_pre_max_date,
        )

    @staticmethod
    def _new_arrays(size):
        return (
            [0] * size,       # score
            [None] * size,    # max_id
            [None] * size,    # max_date
            [0] * size,       # pre-freeze score
            [None] * size,    # pre-freeze max_id
            [None] * size,    # pre-freeze max_date
        )

    def _load_all_aggregates(self, db, team_size, user_size, freeze_dt):
        """
        Build every aggregate array in two streaming passes (solves + awards).

        A raw row scan is materially faster than multiple SQL GROUP BY joins
        on the target database and lets a single pass update both the team and
        user arrays - plus their pre-freeze counterparts when a freeze is
        configured.  Zero-value challenges/awards are skipped to match the
        legacy scoring/tie-break rules.
        """
        t_score, t_max_id, t_max_date, t_pre_score, t_pre_max_id, t_pre_max_date = (
            self._new_arrays(team_size)
        )
        u_score, u_max_id, u_max_date, u_pre_score, u_pre_max_id, u_pre_max_date = (
            self._new_arrays(user_size)
        )

        # Non-zero challenge values only (100 rows max).
        challenge_values = {
            _cell(row, "id"): _cell(row, "value")
            for row in db.session.execute(
                text("SELECT id, value FROM challenges WHERE value != 0")
            )
        }

        has_freeze = freeze_dt is not None

        # Solves: one streamed scan, value filter applied via the challenge map
        # so the per-row Python stays minimal.  The hot loop binds arrays to
        # local names and avoids function calls/object allocations.
        for row in db.session.execute(
            text(
                "SELECT s.id AS row_id, s.team_id, s.user_id, s.challenge_id, "
                "s.date AS row_date FROM solves s"
            )
        ):
            value = challenge_values.get(_cell(row, "challenge_id"))
            if value is None:
                continue
            row_id = _cell(row, "row_id")
            row_date = _cell(row, "row_date")
            team_id = _cell(row, "team_id")
            user_id = _cell(row, "user_id")

            if team_id is not None:
                t_score[team_id] += value
                if t_max_id[team_id] is None or row_id > t_max_id[team_id]:
                    t_max_id[team_id] = row_id
                if t_max_date[team_id] is None or row_date > t_max_date[team_id]:
                    t_max_date[team_id] = row_date
            if user_id is not None:
                u_score[user_id] += value
                if u_max_id[user_id] is None or row_id > u_max_id[user_id]:
                    u_max_id[user_id] = row_id
                if u_max_date[user_id] is None or row_date > u_max_date[user_id]:
                    u_max_date[user_id] = row_date

            if has_freeze and row_date < freeze_dt:
                if team_id is not None:
                    t_pre_score[team_id] += value
                    if (
                        t_pre_max_id[team_id] is None
                        or row_id > t_pre_max_id[team_id]
                    ):
                        t_pre_max_id[team_id] = row_id
                    if (
                        t_pre_max_date[team_id] is None
                        or row_date > t_pre_max_date[team_id]
                    ):
                        t_pre_max_date[team_id] = row_date
                if user_id is not None:
                    u_pre_score[user_id] += value
                    if (
                        u_pre_max_id[user_id] is None
                        or row_id > u_pre_max_id[user_id]
                    ):
                        u_pre_max_id[user_id] = row_id
                    if (
                        u_pre_max_date[user_id] is None
                        or row_date > u_pre_max_date[user_id]
                    ):
                        u_pre_max_date[user_id] = row_date

        # Awards (already carry their own value and team/user ids).
        for row in db.session.execute(
            text(
                "SELECT id AS row_id, team_id, user_id, value, date AS row_date "
                "FROM awards WHERE value != 0"
            )
        ):
            row_id = _cell(row, "row_id")
            row_date = _cell(row, "row_date")
            value = _cell(row, "value")
            team_id = _cell(row, "team_id")
            user_id = _cell(row, "user_id")

            if team_id is not None:
                t_score[team_id] += value
                if t_max_id[team_id] is None or row_id > t_max_id[team_id]:
                    t_max_id[team_id] = row_id
                if t_max_date[team_id] is None or row_date > t_max_date[team_id]:
                    t_max_date[team_id] = row_date
                if has_freeze and row_date < freeze_dt:
                    t_pre_score[team_id] += value
                    if (
                        t_pre_max_id[team_id] is None
                        or row_id > t_pre_max_id[team_id]
                    ):
                        t_pre_max_id[team_id] = row_id
                    if (
                        t_pre_max_date[team_id] is None
                        or row_date > t_pre_max_date[team_id]
                    ):
                        t_pre_max_date[team_id] = row_date
            if user_id is not None:
                u_score[user_id] += value
                if u_max_id[user_id] is None or row_id > u_max_id[user_id]:
                    u_max_id[user_id] = row_id
                if u_max_date[user_id] is None or row_date > u_max_date[user_id]:
                    u_max_date[user_id] = row_date
                if has_freeze and row_date < freeze_dt:
                    u_pre_score[user_id] += value
                    if (
                        u_pre_max_id[user_id] is None
                        or row_id > u_pre_max_id[user_id]
                    ):
                        u_pre_max_id[user_id] = row_id
                    if (
                        u_pre_max_date[user_id] is None
                        or row_date > u_pre_max_date[user_id]
                    ):
                        u_pre_max_date[user_id] = row_date

        if freeze_dt is None:
            # Public and admin views are identical without a freeze.
            t_pre_score, t_pre_max_id, t_pre_max_date = t_score, t_max_id, t_max_date
            u_pre_score, u_pre_max_id, u_pre_max_date = u_score, u_max_id, u_max_date

        return (
            t_score, t_max_id, t_max_date, t_pre_score, t_pre_max_id, t_pre_max_date,
            u_score, u_max_id, u_max_date, u_pre_score, u_pre_max_id, u_pre_max_date,
        )

    @staticmethod
    def _annotate_brackets(meta_by_id, bracket_names):
        for meta in meta_by_id.values():
            bid = meta["bracket_id"]
            meta["bracket_name"] = bracket_names.get(bid) if bid is not None else None

    @staticmethod
    def _load_accounts(db, user_mode):
        table = "teams" if user_mode == "teams" else "users"
        sql = text(
            f"""
            SELECT a.id, a.oauth_id, a.name, a.bracket_id,
                   a.hidden, a.banned
            FROM {table} a
            """
        )
        accounts = {}
        max_id = 0
        for row in db.session.execute(sql):
            row_id = _cell(row, "id")
            accounts[row_id] = {
                "id": row_id,
                "oauth_id": _cell(row, "oauth_id"),
                "name": _cell(row, "name"),
                "bracket_id": _cell(row, "bracket_id"),
                "bracket_name": None,
                "hidden": bool(_cell(row, "hidden")),
                "banned": bool(_cell(row, "banned")),
            }
            if row_id > max_id:
                max_id = row_id
        return accounts, max_id

    @staticmethod
    def _load_users(db, bracket_names):
        sql = text(
            """
            SELECT u.id, u.oauth_id, u.name, u.team_id, u.bracket_id,
                   u.hidden, u.banned
            FROM users u
            ORDER BY u.id
            """
        )
        users = {}
        max_id = 0
        for row in db.session.execute(sql):
            row_id = _cell(row, "id")
            bid = _cell(row, "bracket_id")
            users[row_id] = {
                "id": row_id,
                "oauth_id": _cell(row, "oauth_id"),
                "name": _cell(row, "name"),
                "team_id": _cell(row, "team_id"),
                "bracket_id": bid,
                "bracket_name": bracket_names.get(bid) if bid is not None else None,
                "hidden": bool(_cell(row, "hidden")),
                "banned": bool(_cell(row, "banned")),
            }
            if row_id > max_id:
                max_id = row_id
        return users, max_id


# Process-wide singleton.
standings_engine = StandingsEngine()
