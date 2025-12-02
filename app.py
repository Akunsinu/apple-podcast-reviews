#!/usr/bin/env python3
"""
Apple Podcast Reviews Scraper - Web GUI with persistent storage and scheduled sync
Supports multi-country syncing to capture more reviews.
"""

import os
import json
import sqlite3
import threading
import time
from datetime import datetime
from contextlib import contextmanager
from flask import Flask, render_template_string, request, jsonify
from apscheduler.schedulers.background import BackgroundScheduler
from apscheduler.triggers.cron import CronTrigger
import requests

app = Flask(__name__)

# Configuration
DATA_DIR = os.environ.get("DATA_DIR", "./data")
DB_PATH = os.path.join(DATA_DIR, "reviews.db")
SYNC_HOUR = int(os.environ.get("SYNC_HOUR", "3"))
SYNC_MINUTE = int(os.environ.get("SYNC_MINUTE", "0"))

# Ensure data directory exists
os.makedirs(DATA_DIR, exist_ok=True)

# All available Apple Podcasts countries (175+ storefronts)
# Each country can have up to 500 unique reviews
ALL_COUNTRIES = {
    # Major English-speaking
    "us": "United States",
    "gb": "United Kingdom",
    "ca": "Canada",
    "au": "Australia",
    "nz": "New Zealand",
    "ie": "Ireland",
    "za": "South Africa",
    # Europe
    "de": "Germany",
    "fr": "France",
    "es": "Spain",
    "it": "Italy",
    "nl": "Netherlands",
    "be": "Belgium",
    "at": "Austria",
    "ch": "Switzerland",
    "pt": "Portugal",
    "pl": "Poland",
    "se": "Sweden",
    "no": "Norway",
    "dk": "Denmark",
    "fi": "Finland",
    "gr": "Greece",
    "cz": "Czech Republic",
    "hu": "Hungary",
    "ro": "Romania",
    "sk": "Slovakia",
    "bg": "Bulgaria",
    "hr": "Croatia",
    "si": "Slovenia",
    "ee": "Estonia",
    "lv": "Latvia",
    "lt": "Lithuania",
    "lu": "Luxembourg",
    "mt": "Malta",
    "cy": "Cyprus",
    "is": "Iceland",
    "ua": "Ukraine",
    "ru": "Russia",
    "tr": "Turkey",
    # Asia Pacific
    "jp": "Japan",
    "cn": "China",
    "hk": "Hong Kong",
    "tw": "Taiwan",
    "kr": "South Korea",
    "in": "India",
    "sg": "Singapore",
    "my": "Malaysia",
    "ph": "Philippines",
    "id": "Indonesia",
    "th": "Thailand",
    "vn": "Vietnam",
    "pk": "Pakistan",
    "bd": "Bangladesh",
    "lk": "Sri Lanka",
    "np": "Nepal",
    "kh": "Cambodia",
    "la": "Laos",
    "mm": "Myanmar",
    "mn": "Mongolia",
    # Middle East
    "ae": "United Arab Emirates",
    "sa": "Saudi Arabia",
    "il": "Israel",
    "eg": "Egypt",
    "qa": "Qatar",
    "kw": "Kuwait",
    "bh": "Bahrain",
    "om": "Oman",
    "jo": "Jordan",
    "lb": "Lebanon",
    # Latin America
    "mx": "Mexico",
    "br": "Brazil",
    "ar": "Argentina",
    "cl": "Chile",
    "co": "Colombia",
    "pe": "Peru",
    "ve": "Venezuela",
    "ec": "Ecuador",
    "gt": "Guatemala",
    "cr": "Costa Rica",
    "pa": "Panama",
    "do": "Dominican Republic",
    "pr": "Puerto Rico",
    "uy": "Uruguay",
    "py": "Paraguay",
    "bo": "Bolivia",
    "hn": "Honduras",
    "sv": "El Salvador",
    "ni": "Nicaragua",
    "jm": "Jamaica",
    "tt": "Trinidad and Tobago",
    # Africa
    "ng": "Nigeria",
    "ke": "Kenya",
    "gh": "Ghana",
    "tz": "Tanzania",
    "ug": "Uganda",
    "sn": "Senegal",
    "ci": "Ivory Coast",
    "cm": "Cameroon",
    "ma": "Morocco",
    "tn": "Tunisia",
    "dz": "Algeria",
    # Others
    "mo": "Macau",
    "bn": "Brunei",
    "mv": "Maldives",
    "kz": "Kazakhstan",
    "uz": "Uzbekistan",
    "az": "Azerbaijan",
    "ge": "Georgia",
    "am": "Armenia",
}

# Preset country groups for easy selection
COUNTRY_PRESETS = {
    "english": ["us", "gb", "ca", "au", "nz", "ie", "za"],
    "europe": ["gb", "de", "fr", "es", "it", "nl", "be", "at", "ch", "pt", "pl", "se", "no", "dk", "fi"],
    "asia": ["jp", "cn", "hk", "tw", "kr", "in", "sg", "my", "ph", "id", "th"],
    "americas": ["us", "ca", "mx", "br", "ar", "cl", "co", "pe"],
    "all_major": ["us", "gb", "ca", "au", "de", "fr", "jp", "br", "mx", "in", "es", "it", "nl", "kr", "se"],
}

# Thread-local storage for database connections
_local = threading.local()


@contextmanager
def get_db():
    """Get a database connection for the current thread."""
    if not hasattr(_local, "conn"):
        _local.conn = sqlite3.connect(DB_PATH, check_same_thread=False)
        _local.conn.row_factory = sqlite3.Row
    try:
        yield _local.conn
    finally:
        pass


def init_db():
    """Initialize the database schema."""
    with get_db() as conn:
        conn.executescript("""
            CREATE TABLE IF NOT EXISTS podcasts (
                id TEXT PRIMARY KEY,
                name TEXT,
                artist TEXT,
                artwork_url TEXT,
                genre TEXT,
                feed_url TEXT,
                countries TEXT DEFAULT 'us',
                auto_sync INTEGER DEFAULT 1,
                created_at TEXT,
                last_synced TEXT
            );

            CREATE TABLE IF NOT EXISTS reviews (
                id TEXT PRIMARY KEY,
                podcast_id TEXT,
                country TEXT DEFAULT 'us',
                title TEXT,
                author TEXT,
                rating INTEGER,
                content TEXT,
                version TEXT,
                updated TEXT,
                vote_sum TEXT,
                vote_count TEXT,
                first_seen TEXT,
                FOREIGN KEY (podcast_id) REFERENCES podcasts(id)
            );

            CREATE TABLE IF NOT EXISTS sync_logs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                podcast_id TEXT,
                country TEXT,
                synced_at TEXT,
                reviews_added INTEGER,
                status TEXT,
                message TEXT
            );

            CREATE INDEX IF NOT EXISTS idx_reviews_podcast ON reviews(podcast_id);
            CREATE INDEX IF NOT EXISTS idx_reviews_country ON reviews(country);
            CREATE INDEX IF NOT EXISTS idx_reviews_updated ON reviews(updated);
        """)

        # Migration: add country column if it doesn't exist
        try:
            conn.execute("SELECT country FROM reviews LIMIT 1")
        except sqlite3.OperationalError:
            conn.execute("ALTER TABLE reviews ADD COLUMN country TEXT DEFAULT 'us'")

        # Migration: rename 'country' to 'countries' in podcasts if needed
        try:
            conn.execute("SELECT countries FROM podcasts LIMIT 1")
        except sqlite3.OperationalError:
            try:
                conn.execute("ALTER TABLE podcasts ADD COLUMN countries TEXT DEFAULT 'us'")
                conn.execute("UPDATE podcasts SET countries = country WHERE countries IS NULL OR countries = ''")
            except:
                pass

        conn.commit()


def get_podcast_id(podcast_url: str) -> str:
    """Extract podcast ID from Apple Podcasts URL or return ID directly."""
    if podcast_url.isdigit():
        return podcast_url
    if "/id" in podcast_url:
        id_part = podcast_url.split("/id")[-1]
        return id_part.split("?")[0].split("/")[0]
    raise ValueError(f"Could not extract podcast ID from: {podcast_url}")


def get_podcast_info(podcast_id: str, country: str = "us") -> dict:
    """Fetch podcast metadata from Apple."""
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
            }
    except Exception as e:
        print(f"Error fetching podcast info: {e}")
    return {}


def fetch_reviews_from_apple(podcast_id: str, country: str = "us") -> list:
    """Fetch reviews from Apple Podcasts API for a specific country."""
    all_reviews = []

    for page in range(1, 11):
        url = f"https://itunes.apple.com/{country}/rss/customerreviews/page={page}/id={podcast_id}/sortBy=mostRecent/json"
        try:
            response = requests.get(url, timeout=30)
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
                    if any(r["id"] == review_id for r in all_reviews):
                        continue

                    review = {
                        "id": review_id,
                        "country": country,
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

            if new_reviews == 0:
                break

        except Exception as e:
            print(f"Error fetching page {page} for {country}: {e}")
            break

    return all_reviews


def save_podcast(podcast_id: str, info: dict, countries: list):
    """Save or update podcast in database."""
    with get_db() as conn:
        now = datetime.utcnow().isoformat()
        countries_str = ",".join(countries)
        conn.execute("""
            INSERT INTO podcasts (id, name, artist, artwork_url, genre, feed_url, countries, created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(id) DO UPDATE SET
                name = excluded.name,
                artist = excluded.artist,
                artwork_url = excluded.artwork_url,
                genre = excluded.genre,
                feed_url = excluded.feed_url,
                countries = excluded.countries
        """, (podcast_id, info.get("name"), info.get("artist"), info.get("artwork_url"),
              info.get("genre"), info.get("feed_url"), countries_str, now))
        conn.commit()


def save_reviews(podcast_id: str, reviews: list, country: str) -> int:
    """Save reviews to database, returns count of new reviews."""
    with get_db() as conn:
        now = datetime.utcnow().isoformat()
        new_count = 0

        for review in reviews:
            cursor = conn.execute("SELECT id FROM reviews WHERE id = ?", (review["id"],))
            if cursor.fetchone() is None:
                conn.execute("""
                    INSERT INTO reviews (id, podcast_id, country, title, author, rating, content, version, updated, vote_sum, vote_count, first_seen)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """, (review["id"], podcast_id, country, review["title"], review["author"],
                      review["rating"], review["content"], review["version"],
                      review["updated"], review["vote_sum"], review["vote_count"], now))
                new_count += 1

        conn.commit()
        return new_count


def update_podcast_sync_time(podcast_id: str):
    """Update the last_synced timestamp for a podcast."""
    with get_db() as conn:
        now = datetime.utcnow().isoformat()
        conn.execute("UPDATE podcasts SET last_synced = ? WHERE id = ?", (now, podcast_id))
        conn.commit()


def get_saved_podcasts() -> list:
    """Get all saved podcasts."""
    with get_db() as conn:
        cursor = conn.execute("""
            SELECT p.*, COUNT(r.id) as review_count
            FROM podcasts p
            LEFT JOIN reviews r ON p.id = r.podcast_id
            GROUP BY p.id
            ORDER BY p.name
        """)
        return [dict(row) for row in cursor.fetchall()]


def get_saved_reviews(podcast_id: str) -> list:
    """Get all saved reviews for a podcast."""
    with get_db() as conn:
        cursor = conn.execute("""
            SELECT * FROM reviews
            WHERE podcast_id = ?
            ORDER BY updated DESC
        """, (podcast_id,))
        return [dict(row) for row in cursor.fetchall()]


def get_review_stats_by_country(podcast_id: str) -> dict:
    """Get review counts grouped by country."""
    with get_db() as conn:
        cursor = conn.execute("""
            SELECT country, COUNT(*) as count
            FROM reviews
            WHERE podcast_id = ?
            GROUP BY country
            ORDER BY count DESC
        """, (podcast_id,))
        return {row["country"]: row["count"] for row in cursor.fetchall()}


def get_sync_logs(podcast_id: str = None, limit: int = 50) -> list:
    """Get sync logs."""
    with get_db() as conn:
        if podcast_id:
            cursor = conn.execute("""
                SELECT * FROM sync_logs WHERE podcast_id = ? ORDER BY synced_at DESC LIMIT ?
            """, (podcast_id, limit))
        else:
            cursor = conn.execute("""
                SELECT * FROM sync_logs ORDER BY synced_at DESC LIMIT ?
            """, (limit,))
        return [dict(row) for row in cursor.fetchall()]


def log_sync(podcast_id: str, country: str, reviews_added: int, status: str, message: str = ""):
    """Log a sync operation."""
    with get_db() as conn:
        conn.execute("""
            INSERT INTO sync_logs (podcast_id, country, synced_at, reviews_added, status, message)
            VALUES (?, ?, ?, ?, ?, ?)
        """, (podcast_id, country, datetime.utcnow().isoformat(), reviews_added, status, message))
        conn.commit()


def sync_podcast_country(podcast_id: str, country: str) -> dict:
    """Sync reviews for a single country."""
    try:
        reviews = fetch_reviews_from_apple(podcast_id, country)
        new_count = save_reviews(podcast_id, reviews, country)
        log_sync(podcast_id, country, new_count, "success", f"Fetched {len(reviews)}, {new_count} new")
        return {"success": True, "country": country, "total": len(reviews), "new": new_count}
    except Exception as e:
        log_sync(podcast_id, country, 0, "error", str(e))
        return {"success": False, "country": country, "error": str(e)}


def sync_podcast(podcast_id: str, countries: list) -> dict:
    """Sync a podcast across all its configured countries."""
    results = {"success": True, "countries": [], "total_new": 0, "total_fetched": 0}

    for country in countries:
        result = sync_podcast_country(podcast_id, country)
        results["countries"].append(result)
        if result["success"]:
            results["total_new"] += result["new"]
            results["total_fetched"] += result["total"]
        else:
            results["success"] = False

        # Small delay to be respectful to Apple's servers
        time.sleep(0.5)

    update_podcast_sync_time(podcast_id)
    return results


def sync_all_podcasts():
    """Sync all podcasts with auto_sync enabled."""
    print(f"[{datetime.now()}] Starting scheduled sync...")
    with get_db() as conn:
        cursor = conn.execute("SELECT id, countries FROM podcasts WHERE auto_sync = 1")
        podcasts = cursor.fetchall()

    for podcast in podcasts:
        countries = podcast["countries"].split(",") if podcast["countries"] else ["us"]
        print(f"  Syncing podcast {podcast['id']} for {len(countries)} countries...")
        result = sync_podcast(podcast["id"], countries)
        print(f"    Result: {result['total_new']} new reviews from {result['total_fetched']} fetched")

    print(f"[{datetime.now()}] Scheduled sync complete.")


# Initialize scheduler
scheduler = BackgroundScheduler()


def start_scheduler():
    """Start the background scheduler."""
    scheduler.add_job(
        sync_all_podcasts,
        CronTrigger(hour=SYNC_HOUR, minute=SYNC_MINUTE),
        id="daily_sync",
        replace_existing=True
    )
    scheduler.start()
    print(f"Scheduler started. Daily sync at {SYNC_HOUR:02d}:{SYNC_MINUTE:02d}")


HTML_TEMPLATE = """
<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>Apple Podcast Reviews</title>
    <style>
        * { box-sizing: border-box; margin: 0; padding: 0; }
        body {
            font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif;
            background: linear-gradient(135deg, #1a1a2e 0%, #16213e 100%);
            min-height: 100vh;
            color: #fff;
            padding: 20px;
        }
        .container { max-width: 1200px; margin: 0 auto; }
        header { text-align: center; padding: 30px 0; }
        h1 {
            font-size: 2.2rem;
            margin-bottom: 8px;
            background: linear-gradient(90deg, #ff6b6b, #feca57);
            -webkit-background-clip: text;
            -webkit-text-fill-color: transparent;
            background-clip: text;
        }
        .subtitle { color: #a0a0a0; font-size: 1rem; }
        .tabs {
            display: flex;
            gap: 10px;
            margin-bottom: 20px;
            border-bottom: 1px solid rgba(255,255,255,0.1);
            padding-bottom: 10px;
            flex-wrap: wrap;
        }
        .tab {
            padding: 10px 20px;
            background: rgba(255,255,255,0.05);
            border: none;
            border-radius: 8px 8px 0 0;
            color: #888;
            cursor: pointer;
            font-size: 1rem;
            transition: all 0.2s;
        }
        .tab:hover { background: rgba(255,255,255,0.1); color: #fff; }
        .tab.active { background: rgba(255,107,107,0.2); color: #ff6b6b; }
        .card {
            background: rgba(255,255,255,0.05);
            border-radius: 16px;
            padding: 25px;
            margin-bottom: 20px;
            border: 1px solid rgba(255,255,255,0.1);
        }
        .form-group { margin-bottom: 15px; }
        label { display: block; margin-bottom: 6px; color: #ccc; font-size: 0.9rem; }
        input, select, textarea {
            width: 100%;
            padding: 12px;
            border: 1px solid rgba(255,255,255,0.2);
            border-radius: 8px;
            background: rgba(255,255,255,0.1);
            color: #fff;
            font-size: 1rem;
        }
        input:focus, select:focus, textarea:focus { outline: none; border-color: #ff6b6b; }
        input::placeholder { color: #666; }
        .form-row { display: grid; grid-template-columns: 1fr 1fr; gap: 15px; }
        @media (max-width: 600px) { .form-row { grid-template-columns: 1fr; } }
        button, .btn {
            background: linear-gradient(90deg, #ff6b6b, #ee5a5a);
            color: white;
            border: none;
            padding: 12px 24px;
            border-radius: 8px;
            font-size: 1rem;
            font-weight: 600;
            cursor: pointer;
            transition: transform 0.2s, box-shadow 0.2s;
        }
        button:hover, .btn:hover {
            transform: translateY(-2px);
            box-shadow: 0 4px 15px rgba(255,107,107,0.4);
        }
        button:disabled { background: #444; cursor: not-allowed; transform: none; box-shadow: none; }
        .btn-secondary { background: rgba(255,255,255,0.1); }
        .btn-secondary:hover { background: rgba(255,255,255,0.2); box-shadow: none; }
        .btn-small { padding: 8px 16px; font-size: 0.85rem; }
        .btn-danger { background: linear-gradient(90deg, #e74c3c, #c0392b); }
        .podcast-grid {
            display: grid;
            grid-template-columns: repeat(auto-fill, minmax(300px, 1fr));
            gap: 15px;
        }
        .podcast-card {
            background: rgba(255,255,255,0.03);
            border-radius: 12px;
            padding: 15px;
            display: flex;
            gap: 15px;
            cursor: pointer;
            transition: background 0.2s;
            border: 1px solid transparent;
        }
        .podcast-card:hover { background: rgba(255,255,255,0.08); border-color: rgba(255,107,107,0.3); }
        .podcast-card img {
            width: 70px;
            height: 70px;
            border-radius: 10px;
            object-fit: cover;
        }
        .podcast-card-info { flex: 1; min-width: 0; }
        .podcast-card-info h3 {
            font-size: 1rem;
            margin-bottom: 4px;
            white-space: nowrap;
            overflow: hidden;
            text-overflow: ellipsis;
        }
        .podcast-card-info p { color: #888; font-size: 0.85rem; margin-bottom: 2px; }
        .podcast-card-meta { display: flex; gap: 15px; margin-top: 8px; font-size: 0.8rem; color: #666; flex-wrap: wrap; }
        .country-tag {
            display: inline-block;
            padding: 2px 8px;
            background: rgba(255,107,107,0.2);
            border-radius: 10px;
            font-size: 0.7rem;
            color: #ff6b6b;
            margin-right: 4px;
            margin-bottom: 4px;
        }
        .stats { display: grid; grid-template-columns: repeat(auto-fit, minmax(120px, 1fr)); gap: 12px; margin-bottom: 20px; }
        .stat-card { background: rgba(255,255,255,0.05); padding: 15px; border-radius: 10px; text-align: center; }
        .stat-value { font-size: 1.8rem; font-weight: 700; color: #feca57; }
        .stat-label { color: #888; font-size: 0.8rem; margin-top: 4px; }
        .rating-bar { display: flex; align-items: center; gap: 8px; margin-bottom: 6px; }
        .rating-stars { min-width: 90px; color: #feca57; font-size: 0.9rem; }
        .rating-progress { flex: 1; height: 6px; background: rgba(255,255,255,0.1); border-radius: 3px; overflow: hidden; }
        .rating-fill { height: 100%; background: linear-gradient(90deg, #ff6b6b, #feca57); border-radius: 3px; }
        .rating-count { min-width: 40px; text-align: right; color: #888; font-size: 0.85rem; }
        .reviews-list { max-height: 500px; overflow-y: auto; }
        .review {
            background: rgba(255,255,255,0.03);
            padding: 15px;
            border-radius: 10px;
            margin-bottom: 12px;
            border-left: 3px solid #ff6b6b;
        }
        .review-header { display: flex; justify-content: space-between; margin-bottom: 8px; flex-wrap: wrap; gap: 8px; }
        .review-title { font-weight: 600; }
        .review-rating { color: #feca57; }
        .review-meta { color: #666; font-size: 0.8rem; margin-bottom: 8px; }
        .review-content { line-height: 1.5; color: #ccc; font-size: 0.95rem; }
        .sync-status {
            display: inline-flex;
            align-items: center;
            gap: 6px;
            padding: 4px 10px;
            border-radius: 20px;
            font-size: 0.75rem;
            background: rgba(46,204,113,0.2);
            color: #2ecc71;
        }
        .sync-status.syncing { background: rgba(241,196,15,0.2); color: #f1c40f; }
        .log-entry { padding: 10px; border-bottom: 1px solid rgba(255,255,255,0.05); font-size: 0.85rem; }
        .log-entry:last-child { border-bottom: none; }
        .log-time { color: #666; }
        .log-success { color: #2ecc71; }
        .log-error { color: #e74c3c; }
        .hidden { display: none; }
        .loading { text-align: center; padding: 30px; }
        .spinner {
            width: 40px;
            height: 40px;
            border: 3px solid rgba(255,255,255,0.1);
            border-top-color: #ff6b6b;
            border-radius: 50%;
            animation: spin 1s linear infinite;
            margin: 0 auto 15px;
        }
        @keyframes spin { to { transform: rotate(360deg); } }
        .error { background: rgba(255,107,107,0.2); border: 1px solid #ff6b6b; padding: 12px; border-radius: 8px; margin-bottom: 15px; }
        .back-btn { margin-bottom: 15px; }
        .header-actions { display: flex; gap: 10px; margin-top: 15px; justify-content: center; flex-wrap: wrap; }
        .checkbox-label { display: flex; align-items: center; gap: 8px; cursor: pointer; }
        .checkbox-label input { width: auto; }
        .empty-state { text-align: center; padding: 40px; color: #666; }
        .empty-state p { margin-bottom: 20px; }
        .download-row { display: flex; gap: 10px; margin-top: 15px; flex-wrap: wrap; }
        .download-row button { flex: 1; min-width: 120px; }
        .country-selector { margin-bottom: 15px; }
        .country-presets { display: flex; gap: 8px; margin-bottom: 10px; flex-wrap: wrap; }
        .country-presets button { padding: 6px 12px; font-size: 0.8rem; }
        .country-grid {
            display: grid;
            grid-template-columns: repeat(auto-fill, minmax(150px, 1fr));
            gap: 8px;
            max-height: 300px;
            overflow-y: auto;
            padding: 10px;
            background: rgba(0,0,0,0.2);
            border-radius: 8px;
        }
        .country-checkbox {
            display: flex;
            align-items: center;
            gap: 6px;
            font-size: 0.85rem;
            cursor: pointer;
        }
        .country-checkbox input { width: auto; margin: 0; }
        .country-stats {
            display: flex;
            flex-wrap: wrap;
            gap: 8px;
            margin-top: 10px;
        }
        .country-stat {
            padding: 4px 10px;
            background: rgba(255,255,255,0.05);
            border-radius: 15px;
            font-size: 0.8rem;
        }
        .country-stat .code { color: #ff6b6b; font-weight: 600; }
        .country-stat .count { color: #888; }
        h3 { margin-bottom: 15px; }
        .section-header { display: flex; justify-content: space-between; align-items: center; margin-bottom: 15px; flex-wrap: wrap; gap: 10px; }
    </style>
</head>
<body>
    <div class="container">
        <header>
            <h1>Apple Podcast Reviews</h1>
            <p class="subtitle">Multi-country review tracking and archival</p>
            <div class="header-actions">
                <span class="sync-status" id="syncStatus">Next sync: <span id="nextSync">--:--</span></span>
                <button class="btn btn-secondary btn-small" onclick="syncAllNow()">Sync All Now</button>
            </div>
        </header>

        <div class="tabs">
            <button class="tab active" data-tab="podcasts">My Podcasts</button>
            <button class="tab" data-tab="add">Add Podcast</button>
            <button class="tab" data-tab="logs">Sync Logs</button>
        </div>

        <!-- Podcasts Tab -->
        <div id="tab-podcasts" class="tab-content">
            <div id="podcastsList"></div>
        </div>

        <!-- Add Podcast Tab -->
        <div id="tab-add" class="tab-content hidden">
            <div class="card">
                <form id="addForm">
                    <div class="form-group">
                        <label>Podcast URL or ID</label>
                        <input type="text" id="podcastInput" placeholder="https://podcasts.apple.com/us/podcast/name/id1234567890" required>
                    </div>

                    <div class="form-group country-selector">
                        <label>Countries to Sync (each country can have up to 500 unique reviews)</label>
                        <div class="country-presets">
                            <button type="button" class="btn btn-secondary btn-small" onclick="selectPreset('english')">English</button>
                            <button type="button" class="btn btn-secondary btn-small" onclick="selectPreset('europe')">Europe</button>
                            <button type="button" class="btn btn-secondary btn-small" onclick="selectPreset('asia')">Asia</button>
                            <button type="button" class="btn btn-secondary btn-small" onclick="selectPreset('americas')">Americas</button>
                            <button type="button" class="btn btn-secondary btn-small" onclick="selectPreset('all_major')">All Major</button>
                            <button type="button" class="btn btn-secondary btn-small" onclick="selectAll()">Select All</button>
                            <button type="button" class="btn btn-secondary btn-small" onclick="selectNone()">Clear</button>
                        </div>
                        <div class="country-grid" id="countryGrid"></div>
                    </div>

                    <div class="form-group">
                        <label class="checkbox-label">
                            <input type="checkbox" id="autoSync" checked>
                            Enable daily auto-sync
                        </label>
                    </div>

                    <button type="submit" id="addBtn">Add & Fetch Reviews</button>
                </form>
            </div>
            <div id="addLoading" class="card hidden">
                <div class="loading">
                    <div class="spinner"></div>
                    <p id="addProgress">Fetching podcast info...</p>
                </div>
            </div>
            <div id="addError" class="error hidden"></div>
        </div>

        <!-- Logs Tab -->
        <div id="tab-logs" class="tab-content hidden">
            <div class="card">
                <h3>Recent Sync Activity</h3>
                <div id="logsList"></div>
            </div>
        </div>

        <!-- Podcast Detail View -->
        <div id="podcastDetail" class="hidden">
            <button class="btn btn-secondary btn-small back-btn" onclick="showPodcastsList()">← Back to Podcasts</button>
            <div id="detailContent"></div>
        </div>
    </div>

    <script>
        const ALL_COUNTRIES = COUNTRIES_JSON;
        const PRESETS = PRESETS_JSON;

        let currentPodcastId = null;
        let allReviews = [];

        // Initialize country grid
        function initCountryGrid() {
            const grid = document.getElementById('countryGrid');
            grid.innerHTML = Object.entries(ALL_COUNTRIES)
                .sort((a, b) => a[1].localeCompare(b[1]))
                .map(([code, name]) => `
                    <label class="country-checkbox">
                        <input type="checkbox" name="country" value="${code}" ${code === 'us' ? 'checked' : ''}>
                        ${name}
                    </label>
                `).join('');
        }

        function selectPreset(preset) {
            const countries = PRESETS[preset] || [];
            document.querySelectorAll('input[name="country"]').forEach(cb => {
                cb.checked = countries.includes(cb.value);
            });
        }

        function selectAll() {
            document.querySelectorAll('input[name="country"]').forEach(cb => cb.checked = true);
        }

        function selectNone() {
            document.querySelectorAll('input[name="country"]').forEach(cb => cb.checked = false);
        }

        function getSelectedCountries() {
            return Array.from(document.querySelectorAll('input[name="country"]:checked')).map(cb => cb.value);
        }

        // Tab switching
        document.querySelectorAll('.tab').forEach(tab => {
            tab.addEventListener('click', () => {
                document.querySelectorAll('.tab').forEach(t => t.classList.remove('active'));
                document.querySelectorAll('.tab-content').forEach(c => c.classList.add('hidden'));
                tab.classList.add('active');
                document.getElementById('tab-' + tab.dataset.tab).classList.remove('hidden');
                document.getElementById('podcastDetail').classList.add('hidden');

                if (tab.dataset.tab === 'podcasts') loadPodcasts();
                if (tab.dataset.tab === 'logs') loadLogs();
                if (tab.dataset.tab === 'add') initCountryGrid();
            });
        });

        // Load podcasts on page load
        loadPodcasts();
        updateNextSync();
        initCountryGrid();

        async function loadPodcasts() {
            const container = document.getElementById('podcastsList');
            try {
                const res = await fetch('/api/podcasts');
                const podcasts = await res.json();

                if (podcasts.length === 0) {
                    container.innerHTML = `
                        <div class="empty-state">
                            <p>No podcasts added yet.</p>
                            <button onclick="document.querySelector('[data-tab=add]').click()">Add Your First Podcast</button>
                        </div>
                    `;
                    return;
                }

                container.innerHTML = '<div class="podcast-grid">' + podcasts.map(p => {
                    const countries = (p.countries || 'us').split(',');
                    return `
                    <div class="podcast-card" onclick="showPodcastDetail('${p.id}')">
                        <img src="${p.artwork_url || ''}" alt="" onerror="this.style.display='none'">
                        <div class="podcast-card-info">
                            <h3>${escapeHtml(p.name || 'Unknown')}</h3>
                            <p>${escapeHtml(p.artist || '')}</p>
                            <div class="podcast-card-meta">
                                <span><strong>${p.review_count || 0}</strong> reviews</span>
                                <span>${countries.length} ${countries.length === 1 ? 'country' : 'countries'}</span>
                            </div>
                            <div style="margin-top: 6px;">
                                ${countries.slice(0, 5).map(c => `<span class="country-tag">${c.toUpperCase()}</span>`).join('')}
                                ${countries.length > 5 ? `<span class="country-tag">+${countries.length - 5}</span>` : ''}
                            </div>
                        </div>
                    </div>
                `}).join('') + '</div>';
            } catch (err) {
                container.innerHTML = `<div class="error">${err.message}</div>`;
            }
        }

        async function showPodcastDetail(podcastId) {
            currentPodcastId = podcastId;
            document.querySelectorAll('.tab-content').forEach(c => c.classList.add('hidden'));
            const detail = document.getElementById('podcastDetail');
            detail.classList.remove('hidden');

            const content = document.getElementById('detailContent');
            content.innerHTML = '<div class="loading"><div class="spinner"></div><p>Loading...</p></div>';

            try {
                const [podcastRes, reviewsRes, statsRes] = await Promise.all([
                    fetch('/api/podcasts'),
                    fetch(`/api/reviews/${podcastId}`),
                    fetch(`/api/reviews/${podcastId}/stats`)
                ]);

                const podcasts = await podcastRes.json();
                const reviews = await reviewsRes.json();
                const countryStats = await statsRes.json();
                allReviews = reviews;

                const podcast = podcasts.find(p => p.id === podcastId);
                if (!podcast) throw new Error('Podcast not found');

                const countries = (podcast.countries || 'us').split(',');
                const ratings = reviews.map(r => r.rating);
                const avg = ratings.length ? (ratings.reduce((a,b) => a+b, 0) / ratings.length).toFixed(1) : '0.0';
                const dist = {5:0, 4:0, 3:0, 2:0, 1:0};
                ratings.forEach(r => dist[r]++);
                const maxCount = Math.max(...Object.values(dist), 1);

                content.innerHTML = `
                    <div class="card">
                        <div style="display: flex; gap: 20px; align-items: flex-start; margin-bottom: 20px; flex-wrap: wrap;">
                            <img src="${podcast.artwork_url || ''}" style="width: 100px; height: 100px; border-radius: 12px;" onerror="this.style.display='none'">
                            <div style="flex: 1; min-width: 200px;">
                                <h2 style="margin-bottom: 5px;">${escapeHtml(podcast.name)}</h2>
                                <p style="color: #888;">${escapeHtml(podcast.artist)}</p>
                                <p style="color: #666; font-size: 0.85rem;">${podcast.genre || ''}</p>
                                <div style="margin-top: 8px;">
                                    ${countries.map(c => `<span class="country-tag">${c.toUpperCase()}</span>`).join('')}
                                </div>
                            </div>
                            <div style="display: flex; gap: 8px; flex-wrap: wrap;">
                                <button class="btn btn-small" onclick="syncPodcast('${podcastId}')">Sync Now</button>
                                <button class="btn btn-small btn-secondary" onclick="editCountries('${podcastId}')">Edit Countries</button>
                                <button class="btn btn-small btn-danger" onclick="deletePodcast('${podcastId}')">Delete</button>
                            </div>
                        </div>

                        <div class="stats">
                            <div class="stat-card">
                                <div class="stat-value">${reviews.length}</div>
                                <div class="stat-label">Total Reviews</div>
                            </div>
                            <div class="stat-card">
                                <div class="stat-value">${avg}</div>
                                <div class="stat-label">Average Rating</div>
                            </div>
                            <div class="stat-card">
                                <div class="stat-value">${countries.length}</div>
                                <div class="stat-label">Countries</div>
                            </div>
                            <div class="stat-card">
                                <div class="stat-value">${podcast.last_synced ? formatDate(podcast.last_synced) : 'Never'}</div>
                                <div class="stat-label">Last Synced</div>
                            </div>
                        </div>

                        <div style="margin-bottom: 20px;">
                            <h4 style="margin-bottom: 10px; color: #888;">Reviews by Country</h4>
                            <div class="country-stats">
                                ${Object.entries(countryStats)
                                    .sort((a, b) => b[1] - a[1])
                                    .map(([code, count]) => `
                                        <span class="country-stat">
                                            <span class="code">${code.toUpperCase()}</span>
                                            <span class="count">${count}</span>
                                        </span>
                                    `).join('')}
                            </div>
                        </div>

                        <div style="margin-bottom: 20px;">
                            ${[5,4,3,2,1].map(i => `
                                <div class="rating-bar">
                                    <span class="rating-stars">${'★'.repeat(i)}${'☆'.repeat(5-i)}</span>
                                    <div class="rating-progress">
                                        <div class="rating-fill" style="width: ${(dist[i]/maxCount)*100}%"></div>
                                    </div>
                                    <span class="rating-count">${dist[i]}</span>
                                </div>
                            `).join('')}
                        </div>

                        <div class="download-row">
                            <button class="btn btn-secondary" onclick="downloadJSON()">Download JSON</button>
                            <button class="btn btn-secondary" onclick="downloadCSV()">Download CSV</button>
                        </div>
                    </div>

                    <div class="card">
                        <div class="section-header">
                            <h3>Reviews (<span id="reviewCount">${reviews.length}</span>)</h3>
                            <div style="display: flex; gap: 10px; align-items: center; flex-wrap: wrap;">
                                <input type="text" id="searchInput" placeholder="Search author, title, or content..."
                                       oninput="filterReviews()" style="width: 250px; padding: 8px;">
                                <select id="countryFilter" onchange="filterReviews()" style="width: auto; padding: 8px;">
                                    <option value="">All Countries</option>
                                    ${Object.entries(countryStats)
                                        .sort((a, b) => b[1] - a[1])
                                        .map(([code, count]) => `<option value="${code}">${code.toUpperCase()} (${count})</option>`)
                                        .join('')}
                                </select>
                                <select id="ratingFilter" onchange="filterReviews()" style="width: auto; padding: 8px;">
                                    <option value="">All Ratings</option>
                                    <option value="5">★★★★★ (5)</option>
                                    <option value="4">★★★★☆ (4)</option>
                                    <option value="3">★★★☆☆ (3)</option>
                                    <option value="2">★★☆☆☆ (2)</option>
                                    <option value="1">★☆☆☆☆ (1)</option>
                                </select>
                            </div>
                        </div>
                        <div class="reviews-list" id="reviewsList">
                            ${renderReviews(reviews)}
                        </div>
                    </div>
                `;
            } catch (err) {
                content.innerHTML = `<div class="error">${err.message}</div>`;
            }
        }

        function renderReviews(reviews, searchTerm = '') {
            if (reviews.length === 0) return '<p style="color: #666;">No reviews found.</p>';

            function highlightText(text, term) {
                if (!term || !text) return escapeHtml(text);
                const escaped = escapeHtml(text);
                const regex = new RegExp('(' + term.replace(/[.*+?^${}()|[\\]\\\\]/g, '\\\\$&') + ')', 'gi');
                return escaped.replace(regex, '<mark style="background: #feca57; color: #000; padding: 0 2px; border-radius: 2px;">$1</mark>');
            }

            return reviews.map(r => `
                <div class="review">
                    <div class="review-header">
                        <span class="review-title">${highlightText(r.title, searchTerm)}</span>
                        <span>
                            <span class="country-tag">${(r.country || 'us').toUpperCase()}</span>
                            <span class="review-rating">${'★'.repeat(r.rating)}${'☆'.repeat(5-r.rating)}</span>
                        </span>
                    </div>
                    <div class="review-meta">By ${highlightText(r.author, searchTerm)} • ${formatDate(r.updated)}</div>
                    <div class="review-content">${highlightText(r.content, searchTerm)}</div>
                </div>
            `).join('');
        }

        function filterReviews() {
            const country = document.getElementById('countryFilter').value;
            const rating = document.getElementById('ratingFilter').value;
            const search = (document.getElementById('searchInput').value || '').toLowerCase().trim();

            let filtered = allReviews;

            if (country) {
                filtered = filtered.filter(r => r.country === country);
            }

            if (rating) {
                filtered = filtered.filter(r => r.rating === parseInt(rating));
            }

            if (search) {
                filtered = filtered.filter(r =>
                    (r.author || '').toLowerCase().includes(search) ||
                    (r.title || '').toLowerCase().includes(search) ||
                    (r.content || '').toLowerCase().includes(search)
                );
            }

            document.getElementById('reviewCount').textContent = filtered.length;
            document.getElementById('reviewsList').innerHTML = renderReviews(filtered, search);
        }

        function showPodcastsList() {
            document.getElementById('podcastDetail').classList.add('hidden');
            document.getElementById('tab-podcasts').classList.remove('hidden');
            loadPodcasts();
        }

        async function editCountries(podcastId) {
            const res = await fetch('/api/podcasts');
            const podcasts = await res.json();
            const podcast = podcasts.find(p => p.id === podcastId);
            const currentCountries = (podcast.countries || 'us').split(',');

            const modal = document.createElement('div');
            modal.style.cssText = 'position:fixed;top:0;left:0;right:0;bottom:0;background:rgba(0,0,0,0.8);display:flex;align-items:center;justify-content:center;z-index:1000;padding:20px;';
            modal.innerHTML = `
                <div class="card" style="max-width:600px;max-height:80vh;overflow-y:auto;">
                    <h3>Edit Countries for ${escapeHtml(podcast.name)}</h3>
                    <div class="country-presets" style="margin: 15px 0;">
                        <button type="button" class="btn btn-secondary btn-small" onclick="modalSelectPreset('english')">English</button>
                        <button type="button" class="btn btn-secondary btn-small" onclick="modalSelectPreset('europe')">Europe</button>
                        <button type="button" class="btn btn-secondary btn-small" onclick="modalSelectPreset('asia')">Asia</button>
                        <button type="button" class="btn btn-secondary btn-small" onclick="modalSelectPreset('all_major')">All Major</button>
                        <button type="button" class="btn btn-secondary btn-small" onclick="modalSelectAll()">All</button>
                        <button type="button" class="btn btn-secondary btn-small" onclick="modalSelectNone()">None</button>
                    </div>
                    <div class="country-grid" id="modalCountryGrid">
                        ${Object.entries(ALL_COUNTRIES)
                            .sort((a, b) => a[1].localeCompare(b[1]))
                            .map(([code, name]) => `
                                <label class="country-checkbox">
                                    <input type="checkbox" name="modal-country" value="${code}" ${currentCountries.includes(code) ? 'checked' : ''}>
                                    ${name}
                                </label>
                            `).join('')}
                    </div>
                    <div style="display:flex;gap:10px;margin-top:20px;">
                        <button class="btn" onclick="saveCountries('${podcastId}')">Save & Sync</button>
                        <button class="btn btn-secondary" onclick="this.closest('div[style]').remove()">Cancel</button>
                    </div>
                </div>
            `;
            document.body.appendChild(modal);
        }

        window.modalSelectPreset = function(preset) {
            const countries = PRESETS[preset] || [];
            document.querySelectorAll('input[name="modal-country"]').forEach(cb => {
                cb.checked = countries.includes(cb.value);
            });
        };
        window.modalSelectAll = function() {
            document.querySelectorAll('input[name="modal-country"]').forEach(cb => cb.checked = true);
        };
        window.modalSelectNone = function() {
            document.querySelectorAll('input[name="modal-country"]').forEach(cb => cb.checked = false);
        };

        window.saveCountries = async function(podcastId) {
            const countries = Array.from(document.querySelectorAll('input[name="modal-country"]:checked')).map(cb => cb.value);
            if (countries.length === 0) {
                alert('Please select at least one country');
                return;
            }

            try {
                const res = await fetch(`/api/podcasts/${podcastId}/countries`, {
                    method: 'POST',
                    headers: {'Content-Type': 'application/json'},
                    body: JSON.stringify({countries})
                });
                const data = await res.json();
                if (data.error) throw new Error(data.error);

                document.querySelector('div[style*="position:fixed"]').remove();
                showPodcastDetail(podcastId);
            } catch (err) {
                alert('Error: ' + err.message);
            }
        };

        // Add podcast form
        document.getElementById('addForm').addEventListener('submit', async (e) => {
            e.preventDefault();

            const input = document.getElementById('podcastInput').value.trim();
            const countries = getSelectedCountries();
            const autoSync = document.getElementById('autoSync').checked;

            if (countries.length === 0) {
                alert('Please select at least one country');
                return;
            }

            document.getElementById('addLoading').classList.remove('hidden');
            document.getElementById('addError').classList.add('hidden');
            document.getElementById('addBtn').disabled = true;
            document.getElementById('addProgress').textContent = `Fetching from ${countries.length} countries...`;

            try {
                const res = await fetch('/api/podcasts/add', {
                    method: 'POST',
                    headers: {'Content-Type': 'application/json'},
                    body: JSON.stringify({podcast: input, countries, auto_sync: autoSync})
                });

                const data = await res.json();
                if (data.error) throw new Error(data.error);

                document.getElementById('podcastInput').value = '';
                document.querySelector('[data-tab=podcasts]').click();

            } catch (err) {
                document.getElementById('addError').textContent = err.message;
                document.getElementById('addError').classList.remove('hidden');
            } finally {
                document.getElementById('addLoading').classList.add('hidden');
                document.getElementById('addBtn').disabled = false;
            }
        });

        async function syncPodcast(podcastId) {
            try {
                const btn = event.target;
                btn.disabled = true;
                btn.textContent = 'Syncing...';

                const res = await fetch(`/api/podcasts/${podcastId}/sync`, {method: 'POST'});
                const data = await res.json();
                if (data.error) throw new Error(data.error);

                alert(`Synced ${data.countries_synced} countries! ${data.total_new} new reviews found.`);
                showPodcastDetail(podcastId);
            } catch (err) {
                alert('Sync failed: ' + err.message);
            }
        }

        async function syncAllNow() {
            document.getElementById('syncStatus').classList.add('syncing');
            document.getElementById('syncStatus').innerHTML = 'Syncing all...';

            try {
                const res = await fetch('/api/sync-all', {method: 'POST'});
                const data = await res.json();
                alert(`Sync complete! ${data.total_new} new reviews across ${data.podcasts_synced} podcasts.`);
                loadPodcasts();
            } catch (err) {
                alert('Sync failed: ' + err.message);
            } finally {
                updateNextSync();
            }
        }

        async function deletePodcast(podcastId) {
            if (!confirm('Are you sure you want to delete this podcast and all its reviews?')) return;

            try {
                const res = await fetch(`/api/podcasts/${podcastId}`, {method: 'DELETE'});
                const data = await res.json();
                if (data.error) throw new Error(data.error);
                showPodcastsList();
            } catch (err) {
                alert('Delete failed: ' + err.message);
            }
        }

        async function loadLogs() {
            const container = document.getElementById('logsList');
            try {
                const res = await fetch('/api/logs');
                const logs = await res.json();

                if (logs.length === 0) {
                    container.innerHTML = '<p style="color: #666;">No sync activity yet.</p>';
                    return;
                }

                container.innerHTML = logs.map(log => `
                    <div class="log-entry">
                        <span class="log-time">${formatDateTime(log.synced_at)}</span>
                        <span class="country-tag">${(log.country || '??').toUpperCase()}</span>
                        <span class="${log.status === 'success' ? 'log-success' : 'log-error'}">
                            [${log.status}]
                        </span>
                        ${log.podcast_id}: ${log.message}
                    </div>
                `).join('');
            } catch (err) {
                container.innerHTML = `<div class="error">${err.message}</div>`;
            }
        }

        function updateNextSync() {
            const status = document.getElementById('syncStatus');
            status.classList.remove('syncing');
            fetch('/api/next-sync')
                .then(r => r.json())
                .then(data => {
                    status.innerHTML = `Next sync: ${data.next_sync}`;
                })
                .catch(() => {
                    status.innerHTML = 'Sync scheduled daily';
                });
        }

        function downloadJSON() {
            const blob = new Blob([JSON.stringify(allReviews, null, 2)], {type: 'application/json'});
            const url = URL.createObjectURL(blob);
            const a = document.createElement('a');
            a.href = url;
            a.download = `reviews_${currentPodcastId}_${Date.now()}.json`;
            a.click();
            URL.revokeObjectURL(url);
        }

        function downloadCSV() {
            if (allReviews.length === 0) return;
            const headers = ['id', 'country', 'title', 'author', 'rating', 'content', 'updated'];
            const csv = [
                headers.join(','),
                ...allReviews.map(row => headers.map(h => `"${String(row[h] || '').replace(/"/g, '""')}"`).join(','))
            ].join('\\n');
            const blob = new Blob([csv], {type: 'text/csv'});
            const url = URL.createObjectURL(blob);
            const a = document.createElement('a');
            a.href = url;
            a.download = `reviews_${currentPodcastId}_${Date.now()}.csv`;
            a.click();
            URL.revokeObjectURL(url);
        }

        function escapeHtml(text) {
            const div = document.createElement('div');
            div.textContent = text || '';
            return div.innerHTML;
        }

        function formatDate(dateStr) {
            if (!dateStr) return '';
            const d = new Date(dateStr);
            return d.toLocaleDateString();
        }

        function formatDateTime(dateStr) {
            if (!dateStr) return '';
            const d = new Date(dateStr);
            return d.toLocaleString();
        }
    </script>
</body>
</html>
""".replace('COUNTRIES_JSON', json.dumps(ALL_COUNTRIES)).replace('PRESETS_JSON', json.dumps(COUNTRY_PRESETS))


@app.route("/")
def index():
    return render_template_string(HTML_TEMPLATE)


@app.route("/api/podcasts")
def api_podcasts():
    return jsonify(get_saved_podcasts())


@app.route("/api/podcasts/add", methods=["POST"])
def api_add_podcast():
    data = request.json
    podcast_input = data.get("podcast", "")
    countries = data.get("countries", ["us"])
    auto_sync = data.get("auto_sync", True)

    if not podcast_input:
        return jsonify({"error": "Please provide a podcast URL or ID"}), 400

    if not countries:
        return jsonify({"error": "Please select at least one country"}), 400

    try:
        podcast_id = get_podcast_id(podcast_input)
    except ValueError as e:
        return jsonify({"error": str(e)}), 400

    # Fetch podcast info from first country
    info = get_podcast_info(podcast_id, countries[0])
    if not info:
        return jsonify({"error": "Could not find podcast"}), 404

    # Save podcast
    save_podcast(podcast_id, info, countries)

    # Update auto_sync setting
    with get_db() as conn:
        conn.execute("UPDATE podcasts SET auto_sync = ? WHERE id = ?", (1 if auto_sync else 0, podcast_id))
        conn.commit()

    # Fetch and save reviews from all countries
    total_reviews = 0
    total_new = 0
    for country in countries:
        reviews = fetch_reviews_from_apple(podcast_id, country)
        new_count = save_reviews(podcast_id, reviews, country)
        total_reviews += len(reviews)
        total_new += new_count
        log_sync(podcast_id, country, new_count, "success", f"Initial: {len(reviews)} fetched, {new_count} new")
        time.sleep(0.3)  # Small delay between requests

    update_podcast_sync_time(podcast_id)

    return jsonify({
        "podcast_id": podcast_id,
        "name": info.get("name"),
        "countries": len(countries),
        "reviews_fetched": total_reviews,
        "reviews_new": total_new
    })


@app.route("/api/podcasts/<podcast_id>", methods=["DELETE"])
def api_delete_podcast(podcast_id):
    with get_db() as conn:
        conn.execute("DELETE FROM reviews WHERE podcast_id = ?", (podcast_id,))
        conn.execute("DELETE FROM sync_logs WHERE podcast_id = ?", (podcast_id,))
        conn.execute("DELETE FROM podcasts WHERE id = ?", (podcast_id,))
        conn.commit()
    return jsonify({"success": True})


@app.route("/api/podcasts/<podcast_id>/countries", methods=["POST"])
def api_update_countries(podcast_id):
    data = request.json
    countries = data.get("countries", [])

    if not countries:
        return jsonify({"error": "Please select at least one country"}), 400

    with get_db() as conn:
        conn.execute("UPDATE podcasts SET countries = ? WHERE id = ?", (",".join(countries), podcast_id))
        conn.commit()

    # Sync the new countries
    result = sync_podcast(podcast_id, countries)

    return jsonify({
        "success": True,
        "countries": len(countries),
        "total_new": result["total_new"]
    })


@app.route("/api/podcasts/<podcast_id>/sync", methods=["POST"])
def api_sync_podcast(podcast_id):
    with get_db() as conn:
        cursor = conn.execute("SELECT countries FROM podcasts WHERE id = ?", (podcast_id,))
        row = cursor.fetchone()
        if not row:
            return jsonify({"error": "Podcast not found"}), 404
        countries = row["countries"].split(",") if row["countries"] else ["us"]

    result = sync_podcast(podcast_id, countries)

    return jsonify({
        "success": result["success"],
        "countries_synced": len(countries),
        "total_new": result["total_new"],
        "total_fetched": result["total_fetched"]
    })


@app.route("/api/sync-all", methods=["POST"])
def api_sync_all():
    podcasts = get_saved_podcasts()
    total_new = 0
    synced = 0

    for podcast in podcasts:
        countries = podcast["countries"].split(",") if podcast.get("countries") else ["us"]
        result = sync_podcast(podcast["id"], countries)
        if result["success"]:
            total_new += result["total_new"]
            synced += 1

    return jsonify({"podcasts_synced": synced, "total_new": total_new})


@app.route("/api/reviews/<podcast_id>")
def api_reviews(podcast_id):
    return jsonify(get_saved_reviews(podcast_id))


@app.route("/api/reviews/<podcast_id>/stats")
def api_review_stats(podcast_id):
    return jsonify(get_review_stats_by_country(podcast_id))


@app.route("/api/logs")
def api_logs():
    return jsonify(get_sync_logs())


@app.route("/api/next-sync")
def api_next_sync():
    job = scheduler.get_job("daily_sync")
    if job and job.next_run_time:
        return jsonify({"next_sync": job.next_run_time.strftime("%H:%M")})
    return jsonify({"next_sync": f"{SYNC_HOUR:02d}:{SYNC_MINUTE:02d}"})


if __name__ == "__main__":
    init_db()
    start_scheduler()

    port = int(os.environ.get("PORT", 5000))
    debug = os.environ.get("DEBUG", "false").lower() == "true"

    try:
        app.run(host="0.0.0.0", port=port, debug=debug, use_reloader=False)
    finally:
        scheduler.shutdown()
