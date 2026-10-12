#!/usr/bin/env python3
"""Validate user.json / tweet_0.json / edge.csv against the TwiBot-22 style schema.

Usage:  python validate.py [folder]      (default: current folder)
Exit code 1 if any hard error is found; warnings never fail the run.
"""
import csv
import json
import os
import re
import sys
from collections import Counter

FOLDER = sys.argv[1] if len(sys.argv) > 1 else "."
DATE_RE = re.compile(r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}\+00:00")
errors, warns = Counter(), Counter()

USER_KEYS = [
    "id", "name", "username", "created_at", "description", "location",
    "profile_image_url", "url", "protected", "verified", "pinned_tweet_id",
    "withheld", "public_metrics", "entities",
]
USER_METRICS = ["followers_count", "following_count", "tweet_count", "listed_count"]
TWEET_KEYS = [
    "id", "author_id", "conversation_id", "created_at", "text", "lang", "source",
    "in_reply_to_user_id", "possibly_sensitive", "public_metrics", "entities",
    "attachments", "context_annotations", "geo", "referenced_tweets",
    "reply_settings", "withheld",
]
TWEET_METRICS = ["retweet_count", "reply_count", "like_count", "quote_count"]
TWEET_ENTITY_LISTS = ["hashtags", "symbols", "user_mentions", "urls", "media"]
MENTION_KEYS = ["screen_name", "name", "id", "id_str", "indices"]


def is_int(x):
    return isinstance(x, int) and not isinstance(x, bool)


def err(msg):
    errors[msg] += 1


def warn(msg):
    warns[msg] += 1


def load_json(name):
    path = os.path.join(FOLDER, name)
    if not os.path.exists(path):
        err(f"{name}: file not found")
        return None
    try:
        with open(path, encoding="utf-8") as f:
            data = json.load(f)
    except Exception as e:  # noqa: BLE001
        err(f"{name}: invalid JSON ({e})")
        return None
    if not isinstance(data, list) or not data:
        err(f"{name}: must be a non-empty JSON list")
        return None
    return data


def check_user(u):
    for k in USER_KEYS:
        if k not in u:
            err(f"user: missing key '{k}'")
    if not re.fullmatch(r"u\d+", str(u.get("id", ""))):
        err("user: id must look like 'u<digits>'")
    ca = u.get("created_at")
    if not (isinstance(ca, str) and DATE_RE.fullmatch(ca)):
        err("user: created_at must look like 'YYYY-MM-DD HH:MM:SS+00:00'")
    for k in ("protected", "verified"):
        if k in u and not isinstance(u[k], bool):
            err(f"user: {k} must be bool")
    pm = u.get("public_metrics")
    if not isinstance(pm, dict):
        err("user: public_metrics must be an object")
    else:
        for k in USER_METRICS:
            if k == "listed_count" and pm.get(k) is None:
                warn("user: listed_count is null (fine if the source doesn't provide it)")
            elif not is_int(pm.get(k)):
                err(f"user: public_metrics.{k} must be int")
    ent = u.get("entities")
    if not isinstance(ent, dict):
        err("user: entities must be an object")
        ent = {}
    for part in ("url", "description"):
        sub = ent.get(part)
        if not (isinstance(sub, dict) and isinstance(sub.get("urls"), list)):
            err(f"user: entities.{part}.urls must be a list")
    url = u.get("url")
    if isinstance(url, str) and re.match(r"https?://(www\.)?(x|twitter)\.com/", url):
        warn("user: url is the profile page, not the website link (expected a t.co link or null)")
    desc = u.get("description") or ""
    desc_urls = (ent.get("description") or {}).get("urls") or []
    if "t.co/" in desc and not desc_urls:
        warn("user: description contains t.co links but entities.description.urls is empty")


def check_tweet(t, user_ids):
    for k in TWEET_KEYS:
        if k not in t:
            err(f"tweet: missing key '{k}'")
    if not re.fullmatch(r"t\d+", str(t.get("id", ""))):
        err("tweet: id must look like 't<digits>'")
    for k in ("author_id", "conversation_id"):
        if not is_int(t.get(k)):
            err(f"tweet: {k} must be int (no prefix)")
    rid = t.get("in_reply_to_user_id")
    if rid is not None and not is_int(rid):
        err("tweet: in_reply_to_user_id must be int or null")
    ca = t.get("created_at")
    if not (isinstance(ca, str) and DATE_RE.fullmatch(ca)):
        err("tweet: created_at must look like 'YYYY-MM-DD HH:MM:SS+00:00'")
    if not isinstance(t.get("text"), str):
        err("tweet: text must be str")
    if not isinstance(t.get("possibly_sensitive"), bool):
        err("tweet: possibly_sensitive must be bool")
    pm = t.get("public_metrics")
    if not isinstance(pm, dict):
        err("tweet: public_metrics must be an object")
    else:
        for k in TWEET_METRICS:
            if k not in pm:
                err(f"tweet: public_metrics.{k} missing")
            elif pm[k] is not None and not is_int(pm[k]):
                err(f"tweet: public_metrics.{k} must be int or null")
    ent = t.get("entities")
    if not isinstance(ent, dict):
        err("tweet: entities must be an object")
        ent = {}
    for k in TWEET_ENTITY_LISTS:
        if not isinstance(ent.get(k), list):
            err(f"tweet: entities.{k} must be a list")
    for m in ent.get("user_mentions") or []:
        for k in MENTION_KEYS:
            if k not in m:
                err(f"tweet: user_mentions[] missing '{k}'")
        if "id" in m and not is_int(m["id"]):
            err("tweet: user_mentions[].id must be int")
        if "id_str" in m and not isinstance(m["id_str"], str):
            err("tweet: user_mentions[].id_str must be str")
    if is_int(t.get("author_id")) and f"u{t['author_id']}" not in user_ids:
        err("tweet: author_id has no matching user in user.json")


def check_edges(user_ids):
    path = os.path.join(FOLDER, "edge.csv")
    if not os.path.exists(path):
        warn("edge.csv not found (not checked)")
        return 0
    n = 0
    with open(path, encoding="utf-8", newline="") as f:
        reader = csv.reader(f)
        header = next(reader, None)
        if header != ["source_id", "relation", "target_id"]:
            err("edge.csv: header must be source_id,relation,target_id")
        for row in reader:
            n += 1
            if len(row) != 3:
                err("edge.csv: row without exactly 3 columns")
                continue
            s, rel, t = row
            if rel not in ("following", "followers"):
                err("edge.csv: relation must be 'following' or 'followers'")
            for x in (s, t):
                if not re.fullmatch(r"u\d+", x):
                    err("edge.csv: ids must look like 'u<digits>'")
            if s not in user_ids and t not in user_ids:
                warn("edge.csv: edges touching no user from user.json")
            elif s not in user_ids or t not in user_ids:
                warn("edge.csv: edges with one endpoint outside user.json (open graph)")
    if n == 0:
        warn("edge.csv has no rows")
    return n


def main():
    users = load_json("user.json")
    tweets = load_json("tweet_0.json")
    user_ids = set()
    if users:
        ids = [u.get("id") for u in users]
        user_ids = set(ids)
        if len(ids) != len(user_ids):
            err("user.json: duplicate user ids")
        for u in users:
            check_user(u)
        if all((u.get("public_metrics") or {}).get("listed_count") == 0 for u in users):
            warn("user: listed_count is 0 for every user (default value? use null if unknown)")
    if tweets:
        tids = [t.get("id") for t in tweets]
        if len(tids) != len(set(tids)):
            err("tweet_0.json: duplicate tweet ids")
        for t in tweets:
            check_tweet(t, user_ids)
        if all(not t.get("source") for t in tweets):
            warn("tweet: source is empty for every tweet (use null if unknown)")
        if all(all((v or 0) == 0 for v in (t.get("public_metrics") or {}).values()) for t in tweets):
            warn("tweet: all engagement metrics are 0/null (tweets too fresh, or fields missing)")
        if users:
            with_tweets = {f"u{t['author_id']}" for t in tweets if is_int(t.get("author_id"))}
            missing = len(user_ids - with_tweets)
            if missing:
                warn(f"{missing} user(s) in user.json have no tweet in tweet_0.json")
            print(f"tweets per user: {len(tweets) / len(users):.2f}")
    n_edges = check_edges(user_ids)

    print(f"users: {len(users or [])}   tweets: {len(tweets or [])}   edges: {n_edges}\n")
    print("ERRORS" if errors else "No hard errors.")
    for msg, c in sorted(errors.items()):
        print(f"  [{c}x] {msg}")
    if warns:
        print("\nWARNINGS")
        for msg, c in sorted(warns.items()):
            print(f"  [{c}x] {msg}")
    sys.exit(1 if errors else 0)


if __name__ == "__main__":
    main()
