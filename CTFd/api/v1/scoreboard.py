from collections import defaultdict

from flask import request
from flask_restx import Namespace, Resource

from CTFd.cache import cache, make_cache_key
from CTFd.utils import get_config
from CTFd.utils.decorators.visibility import (
    check_account_visibility,
    check_score_visibility,
)
from CTFd.utils.modes import TEAMS_MODE, generate_account_url, get_mode_as_word
from CTFd.utils.scoreboard import get_scoreboard_detail
from CTFd.utils.scores import get_standings
from CTFd.utils.standings_engine import standings_engine

scoreboard_namespace = Namespace(
    "scoreboard", description="Endpoint to retrieve scores"
)


@scoreboard_namespace.route("")
class ScoreboardList(Resource):
    @check_account_visibility
    @check_score_visibility
    @cache.cached(timeout=60, key_prefix=make_cache_key)
    def get(self):
        standings = get_standings()
        response = []
        mode = get_config("user_mode")
        account_type = get_mode_as_word()

        if mode == TEAMS_MODE:
            # Build the team -> member map and member scores from the same
            # in-memory snapshot used for the team standings.  This keeps the
            # full scoreboard assembly free of extra full-table SQL queries
            # while preserving the original member fields and the rule that
            # hidden/banned users are excluded from public membership.
            snapshot = standings_engine.get_snapshot()
            # Public endpoint: member scores obey the freeze just like the
            # team scores (pre-freeze aggregates when a freeze is configured).
            member_scores = snapshot.user_pre_score
            membership = defaultdict(dict)
            for team_id, member_ids in snapshot.team_members.items():
                for user_id in member_ids:
                    u = snapshot.users[user_id]
                    if u["hidden"] or u["banned"]:
                        continue
                    membership[team_id][user_id] = {
                        "id": user_id,
                        "oauth_id": u["oauth_id"],
                        "name": u["name"],
                        "score": int(member_scores[user_id]),
                        "bracket_id": u["bracket_id"],
                        "bracket_name": u["bracket_name"],
                    }

        for i, x in enumerate(standings):
            entry = {
                "pos": i + 1,
                "account_id": x.account_id,
                "account_url": generate_account_url(account_id=x.account_id),
                "account_type": account_type,
                "oauth_id": x.oauth_id,
                "name": x.name,
                "score": int(x.score),
                "bracket_id": x.bracket_id,
                "bracket_name": x.bracket_name,
            }

            if mode == TEAMS_MODE:
                entry["members"] = list(
                    membership.get(x.account_id, {}).values()
                )

            response.append(entry)
        return {"success": True, "data": response}


@scoreboard_namespace.route("/top/<int:count>")
@scoreboard_namespace.param("count", "How many top teams to return")
class ScoreboardDetail(Resource):
    @check_account_visibility
    @check_score_visibility
    def get(self, count):
        # Restrict count to some limit
        count = max(1, min(count, 50))
        bracket_id = request.args.get("bracket_id")
        response = get_scoreboard_detail(count=count, bracket_id=bracket_id)
        return {"success": True, "data": response}
