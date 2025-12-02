#!/usr/bin/env python3
"""
Apple Podcast Reviews Scraper

Scrapes reviews for a podcast from Apple Podcasts using their public API.
"""

import argparse
import json
import csv
import os
from datetime import datetime
from typing import Optional
import requests


def get_podcast_id(podcast_url: str) -> str:
    """Extract podcast ID from Apple Podcasts URL or return ID directly."""
    if podcast_url.isdigit():
        return podcast_url

    # Handle URLs like https://podcasts.apple.com/us/podcast/podcast-name/id123456789
    if "/id" in podcast_url:
        id_part = podcast_url.split("/id")[-1]
        return id_part.split("?")[0].split("/")[0]

    raise ValueError(f"Could not extract podcast ID from: {podcast_url}")


def fetch_reviews(
    podcast_id: str,
    country: str = "us",
    max_reviews: Optional[int] = None
) -> list[dict]:
    """
    Fetch reviews for a podcast from Apple Podcasts.

    Args:
        podcast_id: The Apple Podcasts ID
        country: Country code (default: us)
        max_reviews: Maximum number of reviews to fetch (None for all)

    Returns:
        List of review dictionaries
    """
    all_reviews = []
    offset = 0
    page_size = 50  # Apple's API typically returns up to 50 per page

    base_url = f"https://itunes.apple.com/{country}/rss/customerreviews/id={podcast_id}/sortBy=mostRecent/json"

    print(f"Fetching reviews for podcast ID: {podcast_id}")

    # First, try the RSS feed approach
    try:
        response = requests.get(base_url, timeout=30)
        response.raise_for_status()
        data = response.json()

        if "feed" in data and "entry" in data["feed"]:
            entries = data["feed"]["entry"]
            # First entry is usually podcast info, rest are reviews
            for entry in entries:
                if "im:rating" in entry:
                    review = {
                        "id": entry.get("id", {}).get("label", ""),
                        "title": entry.get("title", {}).get("label", ""),
                        "author": entry.get("author", {}).get("name", {}).get("label", ""),
                        "rating": int(entry.get("im:rating", {}).get("label", 0)),
                        "content": entry.get("content", {}).get("label", ""),
                        "version": entry.get("im:version", {}).get("label", ""),
                        "updated": entry.get("updated", {}).get("label", ""),
                        "vote_sum": entry.get("im:voteSum", {}).get("label", "0"),
                        "vote_count": entry.get("im:voteCount", {}).get("label", "0"),
                    }
                    all_reviews.append(review)

                    if max_reviews and len(all_reviews) >= max_reviews:
                        break

            print(f"Fetched {len(all_reviews)} reviews from RSS feed")

    except requests.exceptions.RequestException as e:
        print(f"Error fetching RSS feed: {e}")

    # Try paginated approach for more reviews
    if not max_reviews or len(all_reviews) < max_reviews:
        page = 1
        while True:
            paginated_url = f"https://itunes.apple.com/{country}/rss/customerreviews/page={page}/id={podcast_id}/sortBy=mostRecent/json"

            try:
                response = requests.get(paginated_url, timeout=30)
                if response.status_code != 200:
                    break

                data = response.json()

                if "feed" not in data or "entry" not in data["feed"]:
                    break

                entries = data["feed"]["entry"]
                new_reviews = 0

                for entry in entries:
                    if "im:rating" in entry:
                        review_id = entry.get("id", {}).get("label", "")

                        # Check for duplicates
                        if any(r["id"] == review_id for r in all_reviews):
                            continue

                        review = {
                            "id": review_id,
                            "title": entry.get("title", {}).get("label", ""),
                            "author": entry.get("author", {}).get("name", {}).get("label", ""),
                            "rating": int(entry.get("im:rating", {}).get("label", 0)),
                            "content": entry.get("content", {}).get("label", ""),
                            "version": entry.get("im:version", {}).get("label", ""),
                            "updated": entry.get("updated", {}).get("label", ""),
                            "vote_sum": entry.get("im:voteSum", {}).get("label", "0"),
                            "vote_count": entry.get("im:voteCount", {}).get("label", "0"),
                        }
                        all_reviews.append(review)
                        new_reviews += 1

                        if max_reviews and len(all_reviews) >= max_reviews:
                            break

                print(f"Page {page}: Found {new_reviews} new reviews (Total: {len(all_reviews)})")

                if new_reviews == 0 or (max_reviews and len(all_reviews) >= max_reviews):
                    break

                page += 1

                # Apple limits to 10 pages typically
                if page > 10:
                    print("Reached maximum page limit (10)")
                    break

            except requests.exceptions.RequestException as e:
                print(f"Error fetching page {page}: {e}")
                break
            except (json.JSONDecodeError, KeyError) as e:
                print(f"Error parsing page {page}: {e}")
                break

    return all_reviews


def get_podcast_info(podcast_id: str, country: str = "us") -> dict:
    """Fetch podcast metadata."""
    url = f"https://itunes.apple.com/lookup?id={podcast_id}&country={country}"

    try:
        response = requests.get(url, timeout=30)
        response.raise_for_status()
        data = response.json()

        if data.get("resultCount", 0) > 0:
            result = data["results"][0]
            return {
                "name": result.get("collectionName", "Unknown"),
                "artist": result.get("artistName", "Unknown"),
                "feed_url": result.get("feedUrl", ""),
                "artwork_url": result.get("artworkUrl600", ""),
                "genre": result.get("primaryGenreName", ""),
                "track_count": result.get("trackCount", 0),
            }
    except Exception as e:
        print(f"Error fetching podcast info: {e}")

    return {}


def save_reviews(reviews: list[dict], output_path: str, format: str = "json"):
    """Save reviews to file."""
    if format == "json":
        with open(output_path, "w", encoding="utf-8") as f:
            json.dump(reviews, f, indent=2, ensure_ascii=False)

    elif format == "csv":
        if not reviews:
            print("No reviews to save")
            return

        fieldnames = reviews[0].keys()
        with open(output_path, "w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=fieldnames)
            writer.writeheader()
            writer.writerows(reviews)

    print(f"Saved {len(reviews)} reviews to {output_path}")


def main():
    parser = argparse.ArgumentParser(
        description="Scrape Apple Podcast reviews",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  %(prog)s --podcast-id 1234567890
  %(prog)s --url "https://podcasts.apple.com/us/podcast/my-podcast/id1234567890"
  %(prog)s --podcast-id 1234567890 --country gb --format csv
  %(prog)s --podcast-id 1234567890 --max 100 --output my_reviews.json
        """
    )

    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument(
        "--podcast-id", "-i",
        help="Apple Podcast ID (numeric)"
    )
    group.add_argument(
        "--url", "-u",
        help="Apple Podcasts URL"
    )

    parser.add_argument(
        "--country", "-c",
        default=os.environ.get("PODCAST_COUNTRY", "us"),
        help="Country code (default: us, or PODCAST_COUNTRY env var)"
    )
    parser.add_argument(
        "--max", "-m",
        type=int,
        default=None,
        help="Maximum number of reviews to fetch (default: all)"
    )
    parser.add_argument(
        "--output", "-o",
        default=None,
        help="Output file path (default: reviews_<podcast_id>_<timestamp>.<format>)"
    )
    parser.add_argument(
        "--format", "-f",
        choices=["json", "csv"],
        default="json",
        help="Output format (default: json)"
    )
    parser.add_argument(
        "--info",
        action="store_true",
        help="Also fetch and display podcast info"
    )

    args = parser.parse_args()

    # Get podcast ID
    if args.url:
        podcast_id = get_podcast_id(args.url)
    else:
        podcast_id = args.podcast_id

    print(f"\n{'='*50}")
    print(f"Apple Podcast Reviews Scraper")
    print(f"{'='*50}\n")

    # Fetch podcast info if requested
    if args.info:
        info = get_podcast_info(podcast_id, args.country)
        if info:
            print(f"Podcast: {info.get('name')}")
            print(f"Artist: {info.get('artist')}")
            print(f"Genre: {info.get('genre')}")
            print(f"Episodes: {info.get('track_count')}")
            print()

    # Fetch reviews
    reviews = fetch_reviews(podcast_id, args.country, args.max)

    if not reviews:
        print("No reviews found")
        return

    # Generate output filename if not provided
    if args.output:
        output_path = args.output
    else:
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        output_dir = os.environ.get("OUTPUT_DIR", ".")
        output_path = os.path.join(output_dir, f"reviews_{podcast_id}_{timestamp}.{args.format}")

    # Ensure output directory exists
    os.makedirs(os.path.dirname(output_path) if os.path.dirname(output_path) else ".", exist_ok=True)

    # Save reviews
    save_reviews(reviews, output_path, args.format)

    # Print summary
    print(f"\n{'='*50}")
    print(f"Summary")
    print(f"{'='*50}")
    print(f"Total reviews: {len(reviews)}")

    if reviews:
        ratings = [r["rating"] for r in reviews]
        avg_rating = sum(ratings) / len(ratings)
        print(f"Average rating: {avg_rating:.2f}")

        rating_dist = {i: ratings.count(i) for i in range(1, 6)}
        print(f"Rating distribution:")
        for rating, count in sorted(rating_dist.items(), reverse=True):
            bar = "★" * rating + "☆" * (5 - rating)
            print(f"  {bar}: {count}")


if __name__ == "__main__":
    main()
