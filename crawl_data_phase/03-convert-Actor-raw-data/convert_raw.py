#!/usr/bin/env python3
"""Convert raw Apify Actor output into TwiBot-22 style user.json / tweet_0.json.

Reuses build_user / build_tweet from crawler_apify.py (keep both files in the same
folder; crawler_apify.py is imported, never modified).

Usage (PowerShell):
    python convert_raw.py raw_apify.json
    python convert_raw.py elonmusk_tweets.json -o elon_out --max-tweets-per-user 10
    python convert_raw.py raw_apify.json --max-users 30

Accepted input: a JSON list (Apify dataset export / raw_apify.json), a JSON Lines file,
or an object with an "items" list.
Then check the result:  python validate.py twibot_out
"""
import argparse
import json
import os
import sys
from collections import defaultdict

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from crawler_apify import build_tweet, build_user, to_int  # noqa: E402


# ------------------------------------------------------------------ loading --
def load_items(path):
    # utf-8-sig also copes with the BOM that PowerShell's ">" redirection adds
    with open(path, encoding="utf-8-sig") as f:
        text = f.read()
    try:
        data = json.loads(text)
    except json.JSONDecodeError:
        try:
            data = [json.loads(line) for line in text.splitlines() if line.strip()]  # JSONL
        except json.JSONDecodeError:
            sys.exit(f"Could not parse {path} as JSON or JSON Lines.")
    if isinstance(data, dict):
        data = data["items"] if isinstance(data.get("items"), list) else [data]
    if not isinstance(data, list):
        sys.exit("Unrecognised layout: expected a JSON list, JSON Lines, or {'items': [...]}.")
    return [x for x in data if isinstance(x, dict)]


# ----------------------------------------------------------------- grouping --
def completeness(user):
    """How filled-in a built user record is (used to pick the best copy of a repeated account)."""
    keys = ("name", "username", "created_at", "description", "location",
            "profile_image_url", "url", "pinned_tweet_id")
    score = sum(1 for k in keys if user.get(k))
    score += len(user["entities"]["url"]["urls"]) + len(user["entities"]["description"]["urls"])
    score += sum(1 for v in user["public_metrics"].values() if v)
    return score


def convert(items, max_users=None, max_tweets_per_user=None):
    best = {}                      # uid -> ((score, tweet_time), user)
    order = []                     # uids in first-seen order
    tweets_by_uid = defaultdict(list)
    seen_tweets = set()
    uids_by_name = defaultdict(set)
    names_by_uid = defaultdict(set)
    skipped = repeats = 0

    for item in items:
        if item.get("type") not in (None, "tweet"):
            skipped += 1           # notices / placeholder items
            continue
        author = item.get("author") or {}
        author_id = to_int(author.get("id") or item.get("userId"))
        tweet_id = to_int(item.get("id"))
        if author_id is None or tweet_id is None:
            skipped += 1
            continue
        if tweet_id in seen_tweets:
            repeats += 1
            continue
        seen_tweets.add(tweet_id)

        uid = f"u{author_id}"
        tweet = build_tweet(item, tweet_id, author_id)
        user = build_user(author, author_id)

        # Group by account: every record of the same user is merged into ONE entry.
        key = (completeness(user), tweet["created_at"] or "")
        if uid not in best:
            order.append(uid)
            best[uid] = (key, user)
        elif key > best[uid][0]:
            best[uid] = (key, user)
        tweets_by_uid[uid].append(tweet)

        name = (user["username"] or "").lower()
        if name:
            uids_by_name[name].add(uid)
            names_by_uid[uid].add(name)

    if max_users:
        order = order[:max_users]

    users, tweets = [], []
    for uid in order:
        users.append(best[uid][1])
        own = sorted(tweets_by_uid[uid], key=lambda t: t["created_at"] or "", reverse=True)
        tweets.extend(own[:max_tweets_per_user] if max_tweets_per_user else own)

    report = {
        "items_read": len(items),
        "skipped": skipped,
        "repeated_tweets": repeats,
        "accounts_found": len(best),
        "same_username_many_ids": {n: sorted(ids) for n, ids in uids_by_name.items() if len(ids) > 1},
        "same_id_many_usernames": {u: sorted(n) for u, n in names_by_uid.items() if len(n) > 1},
    }
    return users, tweets, report


# --------------------------------------------------------------------- main --
def main():
    ap = argparse.ArgumentParser(description="Raw Apify output -> TwiBot-22 style files")
    ap.add_argument("raw_file", help="path to the raw Actor output (.json / .jsonl)")
    ap.add_argument("-o", "--out-dir", default="twibot_out",
                    help="output folder (default: twibot_out, so existing files are not overwritten)")
    ap.add_argument("--max-users", type=int, help="keep only the first N accounts")
    ap.add_argument("--max-tweets-per-user", type=int, help="keep at most N tweets (newest first) per account")
    args = ap.parse_args()

    items = load_items(args.raw_file)
    users, tweets, rep = convert(items, args.max_users, args.max_tweets_per_user)

    os.makedirs(args.out_dir, exist_ok=True)
    with open(os.path.join(args.out_dir, "user.json"), "w", encoding="utf-8") as f:
        json.dump(users, f, indent=2, ensure_ascii=False)
    with open(os.path.join(args.out_dir, "tweet_0.json"), "w", encoding="utf-8") as f:
        json.dump(tweets, f, indent=2, ensure_ascii=False)

    print(f"Read {rep['items_read']} raw items "
          f"({rep['skipped']} skipped, {rep['repeated_tweets']} repeated tweets dropped)")
    print(f"Merged into {len(users)} accounts and {len(tweets)} tweets -> {args.out_dir}/")
    counts = defaultdict(int)
    for t in tweets:
        counts[t["author_id"]] += 1
    name_of = {int(u["id"][1:]): u["username"] for u in users}
    top = sorted(counts.items(), key=lambda kv: -kv[1])[:5]
    if top:
        print("Most tweets per username: " + ", ".join(f"@{name_of[a]} ({n})" for a, n in top))
    for name, ids in rep["same_username_many_ids"].items():
        print(f"WARNING: username '{name}' belongs to several account ids {ids}; kept as separate users")
    for uid, names in rep["same_id_many_usernames"].items():
        print(f"NOTE: {uid} appears under several usernames {names} (renamed?); merged into one user")
    print("edge.csv is NOT produced here (needs a following/followers source).")


if __name__ == "__main__":
    main()
