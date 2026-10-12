import json

# Load the scraped results
with open('scraped_profiles.json', 'r', encoding='utf-8') as f:
    scraped_data = json.load(f)

# Initialize groups
processed_groups = {
    "followers": [],
    "following": []
}

# Process and categorize each user
for item in scraped_data:
    # Extract necessary details with default fallbacks
    user_info = {
        "screen_name": item.get("screen_name"),
        "follower_count": item.get("followers_count", 0),
        "following_count": item.get("friends_count", 0)  # 'friends_count' represents followings
    }
    
    # Check classification in metadata. Typically the scraper marks type as 'follower' or 'following'
    # Fallback to 'followers' group if type is not specified
    relation_type = item.get("type", "follower") 
    
    if "following" in relation_type.lower():
        processed_groups["following"].append(user_info)
    else:
        processed_groups["followers"].append(user_info)

# Save the categorized lists to a new JSON file
output_grouped_filename = "grouped_profiles.json"
with open(output_grouped_filename, "w", encoding="utf-8") as f:
    json.dump(processed_groups, f, indent=4, ensure_ascii=False)

# Display sample and counts
print(f"Processing Complete! Saved to '{output_grouped_filename}'")
print(f"Total Followers saved: {len(processed_groups['followers'])}")
print(f"Total Following saved: {len(processed_groups['following'])}")

print("\nSample Followers:")
display(processed_groups["followers"][:3])
print("\nSample Following:")
display(processed_groups["following"][:3])