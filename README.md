# Apple Podcast Reviews Scraper

A self-hosted web app to scrape, archive, and analyze Apple Podcast reviews with multi-country support and daily auto-sync.

## Features

- **Multi-country syncing** - Fetch reviews from 100+ Apple Podcasts storefronts (each can have up to 500 reviews)
- **Persistent storage** - SQLite database preserves reviews even after they're removed from Apple
- **Daily auto-sync** - Scheduled background sync to capture new reviews
- **Search & filter** - Search by author, title, or content; filter by country and rating
- **Export** - Download reviews as JSON or CSV
- **Docker ready** - Easy deployment on Unraid or any Docker host

## Quick Start

### Docker Compose (Recommended)

```bash
docker-compose up -d --build
```

Access the web UI at `http://localhost:8080`

### Manual Docker

```bash
docker build -t podcast-reviews .
docker run -d -p 8080:5000 -v ./data:/data podcast-reviews
```

## Configuration

Environment variables:

| Variable | Default | Description |
|----------|---------|-------------|
| `PORT` | `5000` | Web server port |
| `DATA_DIR` | `/data` | SQLite database location |
| `SYNC_HOUR` | `3` | Hour for daily sync (0-23) |
| `SYNC_MINUTE` | `0` | Minute for daily sync (0-59) |

## Unraid Deployment

1. Copy files to your Unraid server
2. Update `docker-compose.yml` volume path:
   ```yaml
   volumes:
     - /mnt/user/appdata/podcast-reviews:/data
   ```
3. Run `docker-compose up -d --build`
4. Access at `http://your-unraid-ip:8080`

## Usage

1. Click "Add Podcast"
2. Paste an Apple Podcasts URL or podcast ID
3. Select countries to sync (use presets for quick selection)
4. Click "Add & Fetch Reviews"

Reviews are automatically synced daily at 3:00 AM (configurable).

## API Endpoints

- `GET /api/podcasts` - List all podcasts
- `POST /api/podcasts/add` - Add a new podcast
- `GET /api/reviews/<podcast_id>` - Get reviews for a podcast
- `POST /api/podcasts/<podcast_id>/sync` - Sync a podcast
- `POST /api/sync-all` - Sync all podcasts

## Limitations

Apple's RSS API limits reviews to ~500 per country. This app works around this by:
- Syncing from multiple countries (each has separate reviews)
- Daily syncing to capture new reviews before they rotate out
- Storing reviews permanently in SQLite
