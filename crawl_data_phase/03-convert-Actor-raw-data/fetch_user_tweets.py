# fetch_user_tweets.py  (separate file, leaves crawler_apify.py untouched)
import json, os
from apify_client import ApifyClient

TOKEN = os.environ["APIFY_API_TOKEN"]
USERNAME = "Cartasdeovero"   # the X handle, without @

client = ApifyClient(TOKEN)
run = client.actor("kaitoeasyapi/twitter-x-data-tweet-scraper-pay-per-result-cheapest").call(
    run_input={ 
        "searchTerms": [f"from:{USERNAME}"],
        "maxItems": 10,
        "queryType": "Latest",
        "lang": "en",
    }
)

# Access the attribute directly using standard Python attribute notation
dataset_id = run.get("defaultDatasetId") if isinstance(run, dict) else run.get("default_dataset_id") if hasattr(run, "get") else getattr(run, "default_dataset_id", None) or run["defaultDatasetId"]

# If above fails, we fallback to converting the run object to a dictionary if possible
if not dataset_id:
    try:
        dataset_id = dict(run).get("defaultDatasetId")
    except:
        dataset_id = run.default_dataset_id

items = list(client.dataset(dataset_id).iterate_items())
with open(f"{USERNAME}_tweets.json", "w", encoding="utf-8") as f:
    json.dump(items, f, ensure_ascii=False, indent=2)
print(f"Saved {len(items)} tweets")