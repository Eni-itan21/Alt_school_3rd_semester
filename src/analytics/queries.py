
from __future__ import annotations

from datetime import datetime, timedelta, timezone


def _window_start(minutes: int) -> datetime:
    return datetime.now(timezone.utc) - timedelta(minutes=minutes)


def top_pages_in_window(window_minutes: int = 5, limit: int = 10) -> list[dict]:
   
    return [
        {
            "$match": {
                "event_time": {"$gte": _window_start(window_minutes)},
                "is_bot": False,
                "namespace": 0,  
            }
        },
        {
            "$group": {
                "_id": {"title": "$title", "domain": "$domain"},
                "edits": {"$sum": 1},
                "editors": {"$addToSet": "$user"},
                "total_delta": {"$sum": "$length.delta"},
                "last_edit": {"$max": "$event_time"},
            }
        },
        {
            "$project": {
                "_id": 0,
                "title": "$_id.title",
                "domain": "$_id.domain",
                "edits": 1,
                "unique_editors": {"$size": "$editors"},
                "total_delta": 1,
                "last_edit": 1,
            }
        },
        {"$sort": {"edits": -1, "last_edit": -1}},
        {"$limit": limit},
    ]


def top_users_in_window(window_minutes: int = 60, limit: int = 10) -> list[dict]:

    return [
        {"$match": {"event_time": {"$gte": _window_start(window_minutes)}}},
        {
            "$group": {
                "_id": {"user": "$user", "is_bot": "$is_bot"},
                "edits": {"$sum": 1},
                "pages": {"$addToSet": "$title"},
                "wikis": {"$addToSet": "$wiki"},
            }
        },
        {
            "$project": {
                "_id": 0,
                "user": "$_id.user",
                "is_bot": "$_id.is_bot",
                "edits": 1,
                "unique_pages": {"$size": "$pages"},
                "unique_wikis": {"$size": "$wikis"},
            }
        },
        {"$sort": {"edits": -1}},
        {"$limit": limit},
    ]


def bot_vs_human_ratio(window_minutes: int = 60) -> list[dict]:

    return [
        {"$match": {"event_time": {"$gte": _window_start(window_minutes)}}},
        {
            "$group": {
                "_id": "$is_bot",
                "edits": {"$sum": 1},
                "unique_users": {"$addToSet": "$user"},
            }
        },
        {
            "$project": {
                "_id": 0,
                "actor": {"$cond": [{"$eq": ["$_id", True]}, "bot", "human"]},
                "edits": 1,
                "unique_users": {"$size": "$unique_users"},
            }
        },
        {"$sort": {"edits": -1}},
    ]


def edits_per_minute(window_minutes: int = 30) -> list[dict]:
    
    return [
        {"$match": {"event_time": {"$gte": _window_start(window_minutes)}}},
        {
            "$group": {
                "_id": {
                    "$dateTrunc": {
                        "date": "$event_time",
                        "unit": "minute",
                    }
                },
                "edits": {"$sum": 1},
                "humans": {
                    "$sum": {"$cond": [{"$eq": ["$is_bot", False]}, 1, 0]}
                },
                "bots": {"$sum": {"$cond": [{"$eq": ["$is_bot", True]}, 1, 0]}},
            }
        },
        {"$sort": {"_id": 1}},
        {
            "$project": {
                "_id": 0,
                "minute": "$_id",
                "edits": 1,
                "humans": 1,
                "bots": 1,
            }
        },
    ]


def page_activity_spike(window_minutes: int = 5, min_edits: int = 5) -> list[dict]:
    

    return [
        {
            "$match": {
                "event_time": {"$gte": _window_start(window_minutes)},
                "is_bot": False,
                "namespace": 0,
            }
        },
        {
            "$group": {
                "_id": {"title": "$title", "domain": "$domain"},
                "edits": {"$sum": 1},
                "editors": {"$addToSet": "$user"},
                "first_seen": {"$min": "$event_time"},
                "last_seen": {"$max": "$event_time"},
            }
        },
        {"$match": {"edits": {"$gte": min_edits}}},
        {
            "$project": {
                "_id": 0,
                "title": "$_id.title",
                "domain": "$_id.domain",
                "edits": 1,
                "unique_editors": {"$size": "$editors"},
                "first_seen": 1,
                "last_seen": 1,
            }
        },
        {"$sort": {"edits": -1}},
    ]


QUERIES = {
    "top_pages_in_window": top_pages_in_window,
    "top_users_in_window": top_users_in_window,
    "bot_vs_human_ratio": bot_vs_human_ratio,
    "edits_per_minute": edits_per_minute,
    "page_activity_spike": page_activity_spike,
}
