# Italian TV EPG Schedule Extractor & Cloudflare R2 Sync

Automated pipeline to scrape Electronic Program Guide (EPG) schedules for Italian TV channels, download and optimize show logos to WebP format, and sync everything directly to Cloudflare R2 with automatic CDN cache purging and Vercel frontend rebuild triggers.

## Architecture & Workflow

```mermaid
flowchart LR
    A["EPG Sources (XML / XML.GZ)"] --> B["epg_ripper.py"]
    F["filter.txt"] --> B
    B --> C["schedule/*.json (Today & Tomorrow)"]
    C --> D["update_logos.py"]
    D --> E["downloaded-images/* (WebP)"]
    D --> C
    C --> G["Cloudflare R2 (s3://italian-site/)"]
    E --> G
    G --> H["Purge Cloudflare Cache"]
    H --> I["Trigger Vercel Frontend Rebuild"]
```

1. **Scraping (`epg_ripper.py`)**:
   - Downloads XMLTV data from `EPG_URLS` in priority order:
     - **Primary**: `https://epgshare01.online/epgshare01/epg_ripper_IT1.xml.gz`
     - **Fallback**: `https://iptv-epg.org/files/epg-it.xml`
   - Matches channel IDs (primary and `|`-separated fallback IDs) from [`filter.txt`](filter.txt) while preserving exact output channel/file names.
   - Converts broadcast times to Italian local time (`Europe/Rome`).
   - Extracts up to **7 days** of schedules starting from Today, preferring the primary source per channel/date and falling back to the secondary source when a channel or date is missing; empty dates are skipped.
   - Extracts `category` (multiple `<category>` tags joined with `"/ "`), `release` (`<date>`), `episode` (`<episode-num>`), and `show_desc` (`<desc>` with leading `<episode-num>` prefixes stripped).
   - Outputs minified per-channel JSON files in `schedule/` and a Today-only consolidated `schedule/all-channel.json` master file.
   - Logs per-channel, per-day source usage to `scrape.log`.

2. **Logo Optimization (`update_logos.py`)**:
   - Concurrently downloads show banners/logos using 32 worker threads.
   - Converts images to WebP format (`WEBP_QUALITY = 80`).
   - Saves images categorized into `downloaded-images/<channel-folder>/<show-slug>.webp`.
   - Processes individual channel files first, then reuses existing images for `all-channel.json`.
   - Rewrites `logo` URLs in the JSON files to the Cloudflare CDN (`https://cdn.tv-programma.it/...`), or `FALLBACK_LOGO_URL` (`https://tv-programma.it/wp-content/uploads/2026/02/sample-image.webp`) when a show has no logo or download fails.
   - Preserves minified JSON formatting by default to minimize bandwidth.

3. **CI/CD Automation (`.github/workflows/merge-workflow.yml`)**:
   - Runs on GitHub Actions daily at **23:30 UTC** (00:30 CET / 01:30 CEST).
   - Can also be triggered manually via `workflow_dispatch`.
   - Syncs schedules and WebP images to Cloudflare R2 bucket (`s3://italian-site/`).
   - Purges Cloudflare edge cache (`/purge_cache`).
   - Fired deploy hook triggers Vercel to rebuild the frontend.

---

## Configuration

### 1. Channels (`filter.txt`)

Configure channels in [`filter.txt`](filter.txt) using `primary_id [| fallback_id], channel_name`:

```txt
# Format: primary_id [| fallback_id], channel_name
Sky.Crime.it | SkyCrime.it, Sky Crime
Sky.Investigation.it | SkyInvestigation.it, Sky Investigation
20.it | Mediaset20.it, 20
Rai.1.HD..101.it | Rai1.it, Rai 1 HD  101
TV8.HD.it | TV8.it, TV8 HD
cielo.it, cielo
```

- Lines starting with `#` are treated as comments.
- Multiple IDs on the left of `,` are separated by `|` and checked in order so both primary and fallback XML sources map to the same channel name and JSON filename.

#### Channel Reference Table (`filter.txt`)

| # | Channel Name | Primary ID (`epg_ripper_IT1.xml.gz`) | Fallback ID (`epg-it.xml`) | Output JSON |
| --- | --- | --- | --- | --- |
| 1 | Sky Crime | `Sky.Crime.it` | `SkyCrime.it` | `schedule/Sky-Crime.json` |
| 2 | Sky Investigation | `Sky.Investigation.it` | `SkyInvestigation.it` | `schedule/Sky-Investigation.json` |
| 3 | Top Crime | `Top.Crime.it` | `TOPcrime.it` | `schedule/Top-Crime.json` |
| 4 | cielo | `cielo.it` | `cielo.it` | `schedule/cielo.json` |
| 5 | Virgin Radio | `Virgin.Radio.it` | — | `schedule/Virgin-Radio.json` |
| 6 | VALUE 24 TV | `VALUE.24.TV.it` | — | `schedule/VALUE-24-TV.json` |
| 7 | TV8 HD | `TV8.HD.it` | `TV8.it` | `schedule/TV8-HD.json` |
| 8 | TRM h24 | `TRM.h24.it` | `TRMh24.it` | `schedule/TRM-h24.json` |
| 9 | TOPcrime HD  168 | `TOPcrime.HD..168.it` | `TOPcrime.it` | `schedule/TOPcrime-HD-168.json` |
| 10 | TGCom | `TGCom.it` | `TgCom24.it` | `schedule/TGCom.json` |
| 11 | Milan TV | `Milan.TV.it` | `MilanTV.it` | `schedule/Milan-TV.json` |
| 12 | Sky Sport Legend | `Sky.Sport.Legend.it` | `SkySportLegend.it` | `schedule/Sky-Sport-Legend.json` |
| 13 | Sky Nature | `Sky.Nature.it` | `SkyNature.it` | `schedule/Sky-Nature.json` |
| 14 | ACI Sport Tv | `ACI.Sport.Tv.it` | `ACISportTv.it` | `schedule/ACI-Sport-Tv.json` |
| 15 | Sky Sport Max | `Sky.Sport.Max.it` | `SkySportMax.it` | `schedule/Sky-Sport-Max.json` |
| 16 | Sky Sport Mix | `Sky.Sport.Mix.it` | — | `schedule/Sky-Sport-Mix.json` |
| 17 | 27 Twentyseven | `27.Twentyseven.it` | `Mediaset27Twentyseven.it` | `schedule/27-Twentyseven.json` |
| 18 | Sky Sport NBA | `Sky.Sport.NBA.it` | `SkySportNBA.it` | `schedule/Sky-Sport-NBA.json` |
| 19 | 20 | `20.it` | `Mediaset20.it` | `schedule/20.json` |
| 20 | Solocalcio | `Solocalcio.it.it` | — | `schedule/Solocalcio.json` |
| 21 | Rete 4 | `Rete.4.it` | `Rete4.it` | `schedule/Rete-4.json` |
| 22 | San Marino RTV | `San.Marino.RTV.it` | `SanMarinoRTV.it` | `schedule/San-Marino-RTV.json` |
| 23 | Sky Arte | `Sky.Arte.it` | `SkyArte.it` | `schedule/Sky-Arte.json` |
| 24 | Comedy Central | `Comedy.Central.it` | `ComedyCentral.it` | `schedule/Comedy-Central.json` |
| 25 | MTV Music | `MTV.Music.it` | `MTVMusic.it` | `schedule/MTV-Music.json` |
| 26 | Sky Cinema Action | `Sky.Cinema.Action.it` | `SkyCinemaAction.it` | `schedule/Sky-Cinema-Action.json` |
| 27 | Boing | `Boing.it` | `Boing.it` | `schedule/Boing.json` |
| 28 | Cartoonito | `Cartoonito.it` | `CARTOONITO.it` | `schedule/Cartoonito.json` |
| 29 | RMC | `RMC.it` | `RadioMonteCarlo.it` | `schedule/RMC.json` |
| 30 | Cine34 | `Cine34.it` | `Cine34.it` | `schedule/Cine34.json` |
| 31 | Rai Premium  5025 | `Rai.Premium..5025.it` | `RaiPremium.it` | `schedule/Rai-Premium-5025.json` |
| 32 | RAI Sport   227 | `RAI.Sport...227.it` | `RAISport.it` | `schedule/RAI-Sport-227.json` |
| 33 | Sportitalia | `Sportitalia.it` | `Sportitalia.it` | `schedule/Sportitalia.json` |
| 34 | Rai Yoyo  5043 | `Rai.Yoyo..5043.it` | `RaiYoyo.it` | `schedule/Rai-Yoyo-5043.json` |
| 35 | Rai News 24  508 | `Rai.News.24..508.it` | `RaiNews.it` | `schedule/Rai-News-24-508.json` |
| 36 | Rai 1 HD  101 | `Rai.1.HD..101.it` | `Rai1.it` | `schedule/Rai-1-HD-101.json` |
| 37 | Rai Movie  5024 | `Rai.Movie..5024.it` | `RaiMovie.it` | `schedule/Rai-Movie-5024.json` |
| 38 | Iris | `Iris.it` | `Iris.it` | `schedule/Iris.json` |
| 39 | Super! | `Super!.it` | `Super!.it` | `schedule/Super.json` |
| 40 | Giallo TV | `Giallo.TV.it` | `GIALLO.it` | `schedule/Giallo-TV.json` |

### 2. EPG Sources (`epg_ripper.py`)

Add or update EPG XML/GZ feed URLs in priority order in `EPG_URLS` inside [`epg_ripper.py`](epg_ripper.py):

```python
EPG_URLS = [
    "https://epgshare01.online/epgshare01/epg_ripper_IT1.xml.gz",
    "https://iptv-epg.org/files/epg-it.xml",
]
```

### 3. GitHub Secrets

Ensure the following repository secrets are configured in **Settings → Secrets and variables → Actions**:

| Secret Name | Description |
| --- | --- |
| `R2_ACCESS_KEY_ID` | Cloudflare R2 S3 API access key ID |
| `R2_SECRET_ACCESS_KEY` | Cloudflare R2 S3 API secret access key |
| `CF_ZONE_ID` | Cloudflare Zone ID for cache purging |
| `CF_API_TOKEN` | Cloudflare API Token with Cache Purge permissions |

---

## Output Data Structure

### Individual Channel Schedule (`schedule/<Channel-Slug>.json`)

Contains up to 7 days of schedules (omitting any empty dates):

```json
{
  "channel_name": "Sky Crime",
  "days": [
    {
      "date": "2026-12-10",
      "programs": [
        {
          "name": "Il crimine tra noi",
          "start": "00:00",
          "end": "00:05",
          "logo": "https://cdn.tv-programma.it/wp-content/uploads/downloaded-images/Sky-Crime/il-crimine-tra-noi.webp",
          "episode": "S1 E25",
          "category": "Mondo e Tendenze/ Documentario",
          "release": "2024",
          "show_desc": "Descrizione del programma..."
        }
      ]
    }
  ]
}
```

### Master Schedule (`schedule/all-channel.json`)

Contains all filtered channels with Today's programs in a single file:

```json
[
  {
    "channel_name": "Sky Crime",
    "programs": [
      {
        "name": "Il crimine tra noi",
        "start": "00:00",
        "end": "00:05",
        "logo": "https://cdn.tv-programma.it/wp-content/uploads/downloaded-images/Sky-Crime/il-crimine-tra-noi.webp",
        "episode": "S1 E25",
        "category": "Mondo e Tendenze"
      }
    ]
  }
]
```

---

## Local Development & Testing

### Installation

```bash
# Clone the repository
git clone https://github.com/rishipandey6565/italian-guide.git
cd italian-guide

# Install dependencies
pip install -r requirements.txt
```

### Run the Scraper

```bash
# Step 1: Scrape EPG XML and generate schedules
python epg_ripper.py

# Step 2: Download logos and convert to WebP
python update_logos.py
```

Optional flags for `update_logos.py`:
- `--workers 16`: Adjust the number of concurrent download threads (default: 32).
- `--pretty`: Format the output JSON with indentation instead of minification.
- `--base-url <url>`: Override the CDN base URL.

---

## License

MIT License.
