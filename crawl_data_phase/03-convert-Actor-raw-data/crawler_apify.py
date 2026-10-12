"""Apify -> TwiBot-22 style user.json / tweet_0.json.

Actor: kaitoeasyapi/twitter-x-data-tweet-scraper-pay-per-result-cheapest

Usage (PowerShell):
    $env:APIFY_API_TOKEN="..."
    python crawler_apify.py --smoke     # small test: 30 users, ~50 tweets, 1 search term
    python crawler_apify.py             # full run: 1000 users
    python crawler_apify.py --reuse     # re-convert saved raw_apify.json, spends no credits
(--smoke and --reuse can be combined.)  Then check:  python validate.py .
"""
import json
import os
import sys
from datetime import datetime, timezone

APIFY_API_TOKEN = os.environ.get("APIFY_API_TOKEN", "")  # never hardcode or commit it
ACTOR_ID = "kaitoeasyapi/twitter-x-data-tweet-scraper-pay-per-result-cheapest"
RAW_FILE = "raw_apify.json"

SMOKE = "--smoke" in sys.argv
TARGET_USERS = 30 if SMOKE else 1000
MAX_ITEMS = 50 if SMOKE else 1500  # margin: some authors repeat, then we trim to TARGET_USERS

# Search terms = topic x one-day window. Older windows => real like/retweet counts,
# and several windows => more distinct authors. Adjust the dates freely.
TOPICS = ["AI", "tech", "data science"]
DAY_WINDOWS = [
    ("2026-10-01", "2026-10-02"),
    ("2026-10-02", "2026-10-03"),
    ("2026-10-03", "2026-10-04"),
    ("2026-10-04", "2026-10-05"),
    ("2026-10-05", "2026-10-06"),
]
SEARCH_TERMS = [
    f"{topic} since:{s}_00:00:00_UTC until:{e}_00:00:00_UTC"
    for topic in TOPICS
    for s, e in DAY_WINDOWS
]
if SMOKE:
    SEARCH_TERMS = SEARCH_TERMS[:1]

# Only send the keys we need. Do NOT copy the whole sample input: it contains
# "from": "elonmusk", which would restrict every search to that one account.
RUN_INPUT = {
    "searchTerms": SEARCH_TERMS,
    "maxItems": MAX_ITEMS,  # check the first run: is this per search term or in total?
    "queryType": "Latest",  # "Top" skews toward famous accounts
    "lang": "en",
}


# ----------------------------------------------------------------- helpers --
def to_int(x):
    try:
        return int(x)
    except (TypeError, ValueError):
        return None


def num(x):
    """Keep real numbers, turn missing values into None (not a fake 0)."""
    return x if isinstance(x, int) and not isinstance(x, bool) else None


def fmt_date(s):
    """'Thu Aug 13 14:32:22 +0000 2009' -> '2009-08-13 14:32:22+00:00'."""
    if not s:
        return None
    for pattern in ("%a %b %d %H:%M:%S %z %Y", "%Y-%m-%dT%H:%M:%S.%f%z", "%Y-%m-%dT%H:%M:%S%z"):
        try:
            dt = datetime.strptime(s, pattern).astimezone(timezone.utc)
            return str(dt.replace(microsecond=0))
        except ValueError:
            continue
    return s


def norm_urls(lst):
    out = []
    for u in lst or []:
        idx = u.get("indices") or [u.get("start"), u.get("end")]
        out.append({
            "start": idx[0],
            "end": idx[1],
            "url": u.get("url"),
            "expanded_url": u.get("expanded_url"),
            "display_url": u.get("display_url"),
        })
    return out


def first_urls(*blocks):
    """Return the first non-empty {'urls': [...]} block, normalised."""
    for b in blocks:
        urls = b.get("urls") if isinstance(b, dict) else None
        if urls:
            return norm_urls(urls)
    return []


def norm_mentions(lst):
    out = []
    for m in lst or []:
        id_str = str(m.get("id_str") or m.get("id") or "")
        out.append({
            "screen_name": m.get("screen_name"),
            "name": m.get("name"),
            "id": to_int(id_str),
            "id_str": id_str or None,
            "indices": m.get("indices"),
        })
    return out


# ------------------------------------------------------------ transformers --
def build_user(author, author_id):
    bio = author.get("profile_bio") or {}          # this Actor keeps the real bio + links here
    bio_ent = bio.get("entities") or {}
    ent = author.get("entities") or {}             # often empty ("url": {}), so fall back to bio
    url_urls = first_urls(ent.get("url"), bio_ent.get("url"))
    desc_urls = first_urls(ent.get("description"), bio_ent.get("description"))
    pinned = author.get("pinnedTweetIds") or []
    return {
        "id": f"u{author_id}",
        "name": author.get("name") or "",
        "username": author.get("userName") or "",
        "created_at": fmt_date(author.get("createdAt")),
        "description": author.get("description") or bio.get("description") or "",
        "location": author.get("location") or "",
        "profile_image_url": author.get("profilePicture") or "",
        # Schema 'url' = website link from the profile (t.co), NOT the x.com profile page.
        "url": url_urls[0]["url"] if url_urls else None,
        "protected": bool(author.get("isProtected", False)),
        # Badge shown today (legacy or paid). The 2022 benchmark meant legacy only.
        "verified": bool(author.get("isVerified") or author.get("isBlueVerified")),
        # ASSUMPTION: 't' prefix to match tweet ids. Change here if you prefer the bare number.
        "pinned_tweet_id": f"t{pinned[0]}" if pinned else None,
        "withheld": None,
        "public_metrics": {
            "followers_count": num(author.get("followers")) or 0,
            "following_count": num(author.get("following")) or 0,
            "tweet_count": num(author.get("statusesCount")) or 0,
            "listed_count": num(author.get("listedCount")),  # this Actor doesn't give it -> null
        },
        "entities": {
            "url": {"urls": url_urls},
            "description": {"urls": desc_urls},
        },
    }


def build_tweet(item, tweet_id, author_id):
    ent = item.get("entities") or {}
    return {
        "id": f"t{tweet_id}",
        "author_id": author_id,
        "conversation_id": to_int(item.get("conversationId")) or tweet_id,
        "created_at": fmt_date(item.get("createdAt")),
        "text": item.get("text") or "",
        "lang": item.get("lang") or "en",
        # This Actor gives the plain client name ("Twitter for iPhone"), not the HTML <a> tag.
        "source": item.get("source") or None,
        "in_reply_to_user_id": to_int(item.get("inReplyToUserId")),
        "possibly_sensitive": bool(item.get("possiblySensitive", False)),
        "public_metrics": {
            "retweet_count": num(item.get("retweetCount")),
            "reply_count": num(item.get("replyCount")),
            "like_count": num(item.get("likeCount")),
            "quote_count": num(item.get("quoteCount")),
        },
        "entities": {
            "hashtags": ent.get("hashtags") or [],
            "symbols": ent.get("symbols") or [],
            "user_mentions": norm_mentions(ent.get("user_mentions")),
            "urls": ent.get("urls") or [],
            "media": ent.get("media") or item.get("media") or [],  # media is top-level here
        },
        "attachments": None,
        "context_annotations": None,
        "geo": None,
        "referenced_tweets": None,
        "reply_settings": None,
        "withheld": None,
    }


# ----------------------------------------------------------------- pipeline --
def fetch_raw():
    if "--reuse" in sys.argv and os.path.exists(RAW_FILE):
        print(f"Reusing {RAW_FILE} (no Apify credits spent)")
        with open(RAW_FILE, encoding="utf-8") as f:
            return json.load(f)
    if not APIFY_API_TOKEN:
        sys.exit("Set the APIFY_API_TOKEN environment variable first.")
    from apify_client import ApifyClient

    client = ApifyClient(APIFY_API_TOKEN)
    print(f"Starting scraper run on Apify ({len(SEARCH_TERMS)} search term(s), maxItems={MAX_ITEMS})...")
    run = client.actor(ACTOR_ID).call(run_input=RUN_INPUT)
    dataset_id = run["defaultDatasetId"] if isinstance(run, dict) else run.default_dataset_id
    items = list(client.dataset(dataset_id).iterate_items())
    with open(RAW_FILE, "w", encoding="utf-8") as f:
        json.dump(items, f, ensure_ascii=False)
    print(f"Saved {len(items)} raw items to {RAW_FILE}")
    return items


def transform(items):
    users, tweets, seen = {}, [], set()
    for item in items:
        if item.get("type") not in (None, "tweet"):
            continue  # notices / placeholder items
        author = item.get("author") or {}
        author_id = to_int(author.get("id") or item.get("userId"))
        tweet_id = to_int(item.get("id"))
        if author_id is None or tweet_id is None:
            continue
        uid = f"u{author_id}"
        if uid not in users:
            users[uid] = build_user(author, author_id)
        if tweet_id in seen:
            continue
        seen.add(tweet_id)
        tweets.append(build_tweet(item, tweet_id, author_id))

    keep = set(list(users)[:TARGET_USERS])
    users_list = [u for uid, u in users.items() if uid in keep]
    tweets_list = [t for t in tweets if f"u{t['author_id']}" in keep]
    return users_list, tweets_list


def main():
    users_list, tweets_list = transform(fetch_raw())
    with open("user.json", "w", encoding="utf-8") as f:
        json.dump(users_list, f, indent=2, ensure_ascii=False)
    with open("tweet_0.json", "w", encoding="utf-8") as f:
        json.dump(tweets_list, f, indent=2, ensure_ascii=False)
    print(f"user.json: {len(users_list)} users | tweet_0.json: {len(tweets_list)} tweets")
    if users_list:
        print(f"tweets per user: {len(tweets_list) / len(users_list):.2f}")
    print("edge.csv is NOT produced here (needs a following/followers source).")


if __name__ == "__main__":
    main()
