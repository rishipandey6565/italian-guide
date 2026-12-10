import os
import gzip
import json
import requests
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta, time
import pytz
import re

# --- Configuration ---
EPG_URLS = [
    "https://epgshare01.online/epgshare01/epg_ripper_IT1.xml.gz",
    "https://iptv-epg.org/files/epg-it.xml",
]

OUTPUT_DIR = "schedule"
FILTER_FILE = "filter.txt"
LOG_FILE = "scrape.log"
TZ_ITALY = pytz.timezone('Europe/Rome')
DAYS_AHEAD = 7

def load_filter(filepath):
    """
    Reads filter.txt and returns (allowed_channels, channel_entries):
      - allowed_channels: dict mapping every channel ID -> list of channel names
      - channel_entries: list of (c_ids_list, channel_name) in file order
    Expects format: Channel.ID [| Fallback.ID ...], Channel Name
    """
    allowed_channels = {}
    channel_entries = []
    if not os.path.exists(filepath):
        print(f"Error: {filepath} not found in the current directory.")
        return allowed_channels, channel_entries

    with open(filepath, 'r', encoding='utf-8') as f:
        for line in f:
            line = line.strip()
            if line and not line.startswith('#'):
                parts = line.split(',', 1)
                if len(parts) == 2:
                    raw_ids, c_name = parts[0].strip(), parts[1].strip()
                    c_ids = [cid.strip() for cid in raw_ids.split('|') if cid.strip()]
                    for c_id in c_ids:
                        allowed_channels.setdefault(c_id, []).append(c_name)
                    if c_ids:
                        channel_entries.append((c_ids, c_name))
    return allowed_channels, channel_entries

def get_xml_root(url):
    """
    Downloads and parses XML from a URL (handles .gz and raw .xml).
    """
    try:
        print(f"Downloading: {url}")
        response = requests.get(url, timeout=60)
        response.raise_for_status()
        
        content = response.content
        
        if url.endswith('.gz') or content[:2] == b'\x1f\x8b':
            try:
                content = gzip.decompress(content)
            except OSError:
                print("Warning: Failed to decompress. Trying as plain text.")
        
        return ET.fromstring(content)
    except Exception as e:
        print(f"Error processing {url}: {e}")
        return None

def parse_xmltv_date(date_str):
    """
    Parses XMLTV date format: YYYYMMDDHHMMSS +0000
    Returns a timezone-aware datetime object.
    """
    if not date_str:
        return None
    date_str = re.sub(r'\s+([+-]\d{4})$', r'\1', date_str.strip())
    try:
        dt = datetime.strptime(date_str, "%Y%m%d%H%M%S%z")
        return dt
    except ValueError:
        return None


def clean_description(desc_text, ep_text):
    """
    Strips leading episode prefix (e.g. 'S2 E6 — ' or 'S2 E6\\n') from description.
    """
    if not desc_text:
        return ""
    desc_text = desc_text.strip()
    if ep_text and desc_text.startswith(ep_text):
        desc_text = re.sub(
            r'^' + re.escape(ep_text) + r'\s*[—–-]?\s*',
            '',
            desc_text,
        ).lstrip()
    else:
        desc_text = re.sub(r'^S\d+\s*E\d+\s*[—–-]\s*', '', desc_text).lstrip()
    return desc_text


def parse_source_programs(root, allowed_channels, channel_entries):
    """
    Extracts programmes from an XMLTV root for channels in allowed_channels.
    For each channel entry, picks the first ID in its ID list that has programs
    in this XML so duplicate IDs in the same feed are never merged.
    Returns a dict: {channel_name: [program_data, ...]}.
    """
    xml_channel_ids = {channel.get('id') for channel in root.findall('channel') if channel.get('id')}
    matched_xml_ids = xml_channel_ids & set(allowed_channels.keys())
    print(f"Found {len(matched_xml_ids)} filtered channel IDs in XML.")

    by_id = {}
    count_progs = 0
    for prog in root.findall('programme'):
        channel_id = prog.get('channel')
        if channel_id not in matched_xml_ids:
            continue

        start_utc = parse_xmltv_date(prog.get('start'))
        stop_utc = parse_xmltv_date(prog.get('stop'))
        if not start_utc or not stop_utc:
            continue

        start_it = start_utc.astimezone(TZ_ITALY)
        stop_it = stop_utc.astimezone(TZ_ITALY)

        title_el = prog.find('title')
        cat_els = prog.findall('category')
        icon_el = prog.find('icon')
        ep_el = prog.find('episode-num')
        date_el = prog.find('date')
        desc_el = prog.find('desc')

        categories = [c.text.strip() for c in cat_els if c.text and c.text.strip()]
        ep_text = ep_el.text.strip() if ep_el is not None and ep_el.text else ""
        desc_raw = desc_el.text if desc_el is not None and desc_el.text else ""
        show_desc = clean_description(desc_raw, ep_text)
        release = date_el.text.strip() if date_el is not None and date_el.text else ""
        show_name = title_el.text.strip() if title_el is not None and title_el.text else "No Title"
        logo_url = icon_el.get('src', '').strip() if icon_el is not None else ""

        program_data = {
            "show_name": show_name,
            "category": "/ ".join(categories),
            "start_dt": start_it,
            "end_dt": stop_it,
            "logo_url": logo_url,
            "episode": ep_text,
            "release": release,
            "show_desc": show_desc,
        }

        by_id.setdefault(channel_id, []).append(program_data)
        count_progs += 1

    for programs in by_id.values():
        programs.sort(key=lambda x: x['start_dt'])

    source_data = {}
    for c_ids, ch_name in channel_entries:
        for c_id in c_ids:
            if by_id.get(c_id):
                source_data[ch_name] = by_id[c_id]
                break

    print(f"Extracted {count_progs} programs for filtered channels.")
    return source_data


def build_daily_schedule(programs, target_date):
    """
    Builds the list of program dicts for target_date in Europe/Rome timezone.
    """
    daily_schedule = []
    day_start = TZ_ITALY.localize(datetime.combine(target_date, time.min))
    day_end = TZ_ITALY.localize(datetime.combine(target_date, time.max))
    time_fmt = "%H:%M"

    for p in programs:
        p_start = p['start_dt']
        p_end = p['end_dt']

        if p_start <= day_end and p_end >= day_start:
            display_start = p_start if p_start >= day_start else day_start

            entry = {
                "name": p['show_name'],
                "start": display_start.strftime(time_fmt),
                "end": p_end.strftime(time_fmt),
            }

            if p['logo_url']:
                entry["logo"] = p['logo_url']
            if p['episode']:
                entry["episode"] = p['episode']
            if p['category']:
                entry["category"] = p['category']
            if p['release']:
                entry["release"] = p['release']
            if p['show_desc']:
                entry["show_desc"] = p['show_desc']

            daily_schedule.append(entry)

    return daily_schedule

def sanitize_filename(name):
    """Converts 'Sky Serie' to 'Sky-Serie' and removes illegal chars"""
    clean_name = re.sub(r'[^a-zA-Z0-9]', '-', name).strip('-')
    clean_name = re.sub(r'-+', '-', clean_name)
    return clean_name

def extract_schedule():
    allowed_channels, channel_entries = load_filter(FILTER_FILE)
    if not allowed_channels:
        print(f"No channels loaded from {FILTER_FILE}. Exiting.")
        return

    # Keep extracted programs per source in priority order (primary first, fallback next)
    sources_data = []
    for idx, url in enumerate(EPG_URLS, start=1):
        root = get_xml_root(url)
        if root is None:
            print(f"Source {idx} failed or returned no XML; skipping.")
            continue

        print(f"Parsing XML data from source {idx}...")
        sources_data.append((idx, parse_source_programs(root, allowed_channels, channel_entries)))

    if not sources_data:
        print("All EPG sources failed. Exiting.")
        return

    # Process and Save Data
    now_italy = datetime.now(TZ_ITALY)
    today_date = now_italy.date()
    target_dates = [today_date + timedelta(days=i) for i in range(DAYS_AHEAD)]

    os.makedirs(OUTPUT_DIR, exist_ok=True)

    print(f"Saving schedules (up to {DAYS_AHEAD} days) and generating master JSON for {today_date}...")

    files_saved = 0
    master_today_data = []  # Stores all channels for 'Today'

    with open(LOG_FILE, 'w', encoding='utf-8') as log_f:
        log_f.write(f"--- Scrape Log: {now_italy.strftime('%Y-%m-%d %H:%M:%S')} ---\n\n")

        for c_ids, ch_name in channel_entries:
            log_f.write(f"[{ch_name} (ID: {' | '.join(c_ids)})]\n")

            channel_schedule = {
                "channel_name": ch_name,
                "days": []
            }

            has_data = False

            for day_idx, target_date in enumerate(target_dates):
                day_label = "Today" if day_idx == 0 else ("Tomorrow" if day_idx == 1 else f"Day+{day_idx}")
                daily_schedule = []
                used_source = None

                # Prefer primary source; fall back to subsequent sources if empty for this date
                for src_idx, src_map in sources_data:
                    programs = src_map.get(ch_name, [])
                    if not programs:
                        continue
                    candidate = build_daily_schedule(programs, target_date)
                    if candidate:
                        daily_schedule = candidate
                        used_source = src_idx
                        break

                if daily_schedule:
                    channel_schedule["days"].append({
                        "date": str(target_date),
                        "programs": daily_schedule
                    })
                    has_data = True

                    if target_date == today_date:
                        master_today_data.append({
                            "channel_name": ch_name,
                            "programs": daily_schedule
                        })

                    log_f.write(
                        f"  -> {day_label} ({target_date}): SUCCESS [source {used_source}] - Processed {len(daily_schedule)} programs.\n"
                    )
                else:
                    log_f.write(f"  -> {day_label} ({target_date}): SKIPPED - No programs scheduled for this date.\n")

            if has_data:
                filename = f"{sanitize_filename(ch_name)}.json"
                file_path = os.path.join(OUTPUT_DIR, filename)

                try:
                    with open(file_path, 'w', encoding='utf-8') as f:
                        json.dump(channel_schedule, f, separators=(',', ':'), ensure_ascii=False)
                    files_saved += 1
                    log_f.write(f"  -> Merged File Saved: {file_path}\n")
                except OSError as e:
                    log_f.write(f"  -> FAILED - OS Error while saving file: {e}\n")
                    print(f"Error saving file for {ch_name}: {e}")
            else:
                log_f.write(f"  -> FAILED - No data to save for any of the next {DAYS_AHEAD} days.\n")

            log_f.write("\n")

    # Save the Master JSON file for Today
    if master_today_data:
        master_file_path = os.path.join(OUTPUT_DIR, "all-channel.json")
        try:
            with open(master_file_path, 'w', encoding='utf-8') as f:
                json.dump(master_today_data, f, separators=(',', ':'), ensure_ascii=False)
            print(f"Successfully saved Master JSON: {master_file_path}")
        except OSError as e:
            print(f"Error saving master file: {e}")

    print(f"Done! Saved {files_saved} individual channel files and 1 master file in /{OUTPUT_DIR}/. Check {LOG_FILE} for full details.")

if __name__ == "__main__":
    extract_schedule()
