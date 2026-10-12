import json
from apify_client import ApifyClient

# Initialize the ApifyClient with your API token
client = ApifyClient("apify_api_NnTPcC97vbUWDiu3tMHzz8IvsLsJJh0tqdal")

# Prepare the Actor input
run_input = {
    "user_names": ["thiagonmoura40"], # Replace this var with specific usernames
    "user_ids": [],
    "maxFollowers": 200,
    "maxFollowings": 200,
    "getFollowers": True,
    "getFollowing": True,
}

# Run the Actor and wait for it to finish
run = client.actor("C2Wk3I6xAqC4Xi63f").call(run_input=run_input)

# Fetch Actor results using the correct object attribute access
results = []
dataset_id = getattr(run, "default_dataset_id", None)

if dataset_id:
    for item in client.dataset(dataset_id).iterate_items():
        results.append(item)

# Save the results to a JSON file
output_filename = "scraped_profiles.json"
with open(output_filename, "w", encoding="utf-8") as f:
    json.dump(results, f, indent=4, ensure_ascii=False)

print(f"Success! Scraped data has been successfully saved to '{output_filename}'.")
print(f"Total items retrieved: {len(results)}")