# X/Twitter Data Crawling: Big Data Final Project

Last updated: 2026-10-12

This README explains, in plain language, how we collect a small X/Twitter dataset and how anyone on the team can reproduce it.

---

## 1. The goal in one minute

We build a small dataset in the style of **TwiBot-22** (arXiv: 2206.04564). It has three files:

| File | What it holds |
|---|---|
| `user.json` | One profile card per account (name, bio, follower counts, ...) |
| `tweet_0.json` | A list of tweets. Each tweet points to its author through `author_id` |
| `edge.csv` | Who follows whom (`source_id,relation,target_id`) |

We use the **snowball technique**: start with a few accounts, then grow the dataset from the people connected to them.

```mermaid
flowchart TD
    A[Seed: 30 tweets] --> B[30 authors]
    B --> C[Each author:<br/>10 following + 10 followers]
    C --> D[Neighbour accounts]
    D --> E[Each neighbour:<br/>10 tweets]
```

---

## 2. The plan at a glance

| Phase | What we do | Tool | Output | Status |
|---|---|---|---|---|
| 0 | Set up Python, Apify account and token | pip, Apify | working environment | per person |
| 1 | Crawl ~30 tweets and their ~30 authors | `crawler_apify.py` | `user.json`, `tweet_0.json` | Script ready |
| 2 | For each of the 30 users, get 10 following and 10 followers | Follow-list Actor (**not chosen yet**) | `edge.csv` | **To do** |
| 3 | For each neighbour account, crawl 10 tweets | Tweet Actor + `convert_raw.py` | `tweet_1.json`, more rows for `user.json` | Scripts ready, loop and merge **to do** |
| 4 | Check everything with the validator | `validate.py` | a clean report | Script ready |

Expected size, as upper bounds (real numbers will be smaller because accounts overlap):

| After phase | Users | Tweets | Edge rows |
|---|---|---|---|
| 1 | ~30 | ~30 | 0 |
| 2 | ~30 | ~30 | up to 600 (30 users x 20) |
| 3 | up to ~630 | up to ~6,000 | up to 600 |

---

## 3. Tools and Actors we use

An **Actor** is a ready-made scraper on the Apify platform. We call it from Python and download the result.

| Actor | Job | Status |
|---|---|---|
| `kaitoeasyapi/twitter-x-data-tweet-scraper-pay-per-result-cheapest` | Returns tweets and the author profile inside each tweet (phases 1 and 3) | **In use** |
| A following/followers Actor | Returns the accounts a user follows and the accounts that follow them (phase 2) | **Not chosen yet** (see section 5, phase 2) |

We first tried `apidojo/tweet-scraper` and then moved to the Actor above. Direct scraping with `twikit` stopped working (it fails with `Couldn't get KEY_BYTE indices`), so we use Apify.

Scripts in this repo:

| Script | What it does |
|---|---|
| `crawler_apify.py` | Runs the tweet Actor with search terms, then converts the result to `user.json` and `tweet_0.json`. Also holds the shared `build_user` and `build_tweet` functions |
| `convert_raw.py` | Converts a raw Actor output file you already have (no Actor run, no credits). Merges repeated accounts into one user |
| `validate.py` | Checks the output files against the schema and prints errors and warnings |

---

## 4. Setup (once per person)

1. Install Python 3.13. If `pip` is missing, run `python -m ensurepip --upgrade`.
2. Install the Apify client: `python -m pip install apify-client`
3. Create an Apify account and copy your **API token** (Apify Console > Settings > Integrations).
4. Set the token in PowerShell for the current window:

```powershell
$env:APIFY_API_TOKEN="your-token-here"
```

**Never put the token in a file or commit it.** Each person uses their own token and their own credits.

---

## 5. Phase by phase

### Phase 1: seed crawl (~30 tweets, ~30 users)

```powershell
python crawler_apify.py --smoke
python validate.py .
```

`--smoke` is the small test mode: one search term, at most 50 tweets, and the first 30 distinct authors are kept. It writes `user.json`, `tweet_0.json` and `raw_apify.json` (the untouched Actor output) in the current folder.

Spent credits already and only want to redo the conversion for free? Run `python crawler_apify.py --smoke --reuse`.

How the search works: the script builds search terms like `AI since:2026-10-01_00:00:00_UTC until:2026-10-02_00:00:00_UTC`. Older day windows are used on purpose, because brand-new tweets always show 0 likes. Edit `TOPICS` and `DAY_WINDOWS` at the top of `crawler_apify.py` to change them.

### Phase 2: following and followers (10 + 10 per user)

This phase is not built yet. Steps:

1. Take the 30 usernames from `user.json` (`username` field).
2. For each user, run a following/followers Actor limited to 10 results for each list.
3. Write the results to `edge.csv` with this rule: **`source_id` is always the user we crawled, `target_id` is the neighbour, and `relation` says which list it came from.**

```csv
source_id,relation,target_id
u111,following,u222
u111,followers,u333
```

Row 1 means `u111` follows `u222`. Row 2 means `u333` follows `u111`.

4. Collect all neighbour accounts. Remove repeats (use the id) and remove the 30 seed users.

How to choose the Actor: it should return the neighbour's numeric id and username, allow a limit per user, support both followers and following, and use pay-per-result pricing. Test it on **one** user first, and record its name in section 3 when chosen.

### Phase 3: tweets of the neighbours (10 per neighbour)

1. For each neighbour username, run the tweet Actor with the search term `from:<username>` and a limit of 10 items. Example for one account:

```python
# fetch_user_tweets.py  (create this file)
import json, os
from apify_client import ApifyClient

USERNAME = "elonmusk"   # handle without @
client = ApifyClient(os.environ["APIFY_API_TOKEN"])
run = client.actor("kaitoeasyapi/twitter-x-data-tweet-scraper-pay-per-result-cheapest").call(
    run_input={"searchTerms": [f"from:{USERNAME}"], "maxItems": 10,
               "queryType": "Latest", "lang": "en"}
)
items = list(client.dataset(run["defaultDatasetId"]).iterate_items())
with open(f"{USERNAME}_tweets.json", "w", encoding="utf-8") as f:
    json.dump(items, f, ensure_ascii=False, indent=2)
```

   Put the raw outputs of all neighbours into one JSON list file, or convert them one by one.

2. Convert the raw file:

```powershell
python convert_raw.py Actor-raw-data\neighbours_raw.json -o phase3_out --max-tweets-per-user 10
```

   This writes `phase3_out\user.json` and `phase3_out\tweet_0.json`.

3. Rename `phase3_out\tweet_0.json` to `tweet_1.json`, and add the neighbour profiles to the main `user.json` without duplicates (match by `id`). A merge script for this is **still to do**.

Test the loop on **one** neighbour before running all of them.

### Phase 4: final check

```powershell
python validate.py <folder-with-final-files>
```

The check passes when there are **no hard errors**. Warnings are worth reading but are not blockers. Note that `validate.py` only reads `user.json`, `tweet_0.json` and `edge.csv`. It does not read `tweet_1.json`, so check that file by temporarily running the validator on a copy named `tweet_0.json`.

Final folder should look like this:

```
final/
  user.json
  tweet_0.json
  tweet_1.json
  edge.csv
```

---

## 6. Data format cheat sheet

The most common mistakes are with ids and dates.

| Field | Format |
|---|---|
| User `id`, edge `source_id` and `target_id` | `u` + number, e.g. `u44196397` |
| Tweet `id` | `t` + number, e.g. `t1846846285917131130` |
| `author_id`, `conversation_id`, `in_reply_to_user_id` | plain integers, no prefix |
| `created_at` (users and tweets) | `2024-10-17 09:30:41+00:00` |
| Missing values | `null`, not a fake `0` |
| `edge.csv` relation | `following` or `followers` |

Where we differ slightly from the benchmark file (so nobody is surprised):

- `source` holds a plain client name like `Twitter for iPhone`, not an HTML tag.
- `listed_count` is `null` because this Actor does not provide it.
- `user.url` is the website link from the profile (a `t.co` link), not the `x.com` profile page.

---

## 7. Cost and safety rules

- **Always run a small test first** (`--smoke`, or one account) before any bigger run. The Actor charges per result.
- **Check what `maxItems` means** for the Actor (per search term or in total) on your first small run. It changes the cost.
- **Do not copy the Actor's example input.** It contains `"from": "elonmusk"`, which restricts every search to that one account.
- Use `--reuse` or `convert_raw.py` instead of paying again for the same data.
- **Do not commit** the API token, `raw_apify.json`, or raw Actor files. Profiles can contain personal data such as emails. Suggested `.gitignore`:

```
raw_apify.json
Actor-raw-data/
*_tweets.json
__pycache__/
```

- Scraping X is against its terms of service. Use this data for the course project only, and use your own Apify account.

---

## 8. Known gotchas

| Problem | What to do |
|---|---|
| All likes and retweets are 0 | The tweets are too new. Use older date windows |
| Few edges between random users | Expected for topic searches. This is why phase 2 exists |
| About 1 tweet per user after phase 1 | Expected. Phase 3 adds more tweets for the neighbours |
| `An exception has occurred` in Jupyter after the validator | It is just `sys.exit(1)` after errors were found. Run it in a terminal instead |
| Validator says `author_id has no matching user` | A tweet's author is missing from `user.json`. Check ids use the `u` prefix and regenerate |
| Users repeated in `user.json` | Run `convert_raw.py`, which merges the same account into one user |
| Actor returns placeholder items | The scripts skip anything whose `type` is not `tweet` |

---

## 9. Project folder

```
project-root/
  README.md
  crawler_apify.py        # Actor run + conversion + shared build_user / build_tweet
  convert_raw.py          # convert an existing raw file, merge repeated accounts
  validate.py             # schema checker
  Actor-raw-data/         # raw Actor files (not committed)
    Cartasdeovero_tweets.json
  twibot_out/             # default output of convert_raw.py
    user.json
    tweet_0.json
```

All three scripts must stay in the same folder, because `convert_raw.py` imports from `crawler_apify.py`.

---

## 10. Open items and decisions

- [ ] Choose and test the following/followers Actor (phase 2).
- [ ] Write the script that turns follow lists into `edge.csv`.
- [ ] Write the loop for neighbour tweets (phase 3) and the script that merges neighbour profiles into `user.json`.
- [ ] Decide on the graph: keep only edges between users we have (closed), or keep edges to outside accounts too (open). A strict checker may reject edges to accounts missing from `user.json`.
- [ ] Confirm the `tweet_1.json` naming with the instructor, and whether the validator should read it.
- [ ] Confirm two small choices in `build_user`: `verified` is true for any badge (legacy or paid), and `pinned_tweet_id` uses a `t` prefix.
- [ ] Mention in the report that topic-based seed sampling is biased toward people who tweet about the chosen topics.