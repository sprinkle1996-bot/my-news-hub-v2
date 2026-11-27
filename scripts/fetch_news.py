import json
import os
import re
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import feedparser
import requests
from googlenewsdecoder import gnewsdecoder

# (Source Name, Feed URL, Default Tag)
FEEDS = [
    # News & World
    ("BBC", "https://feeds.bbci.co.uk/news/rss.xml", "World"),
    ("NPR", "https://feeds.npr.org/1001/rss.xml", "News"),
    ("Reuters", "https://news.google.com/rss/search?q=site:reuters.com+when:1d&hl=en-US&gl=US&ceid=US:en", "News"),
    ("AP", "https://news.google.com/rss/search?q=site:apnews.com+when:1d&hl=en-US&gl=US&ceid=US:en", "News"),

    # Politics
    ("Politico", "https://www.politico.com/rss/politicopicks.xml", "Politics"),
    ("The Hill", "https://thehill.com/homenews/feed/", "Politics"),
    ("Axios", "https://api.axios.com/feed/top/", "Politics"),
    ("NPR Politics", "https://feeds.npr.org/1014/rss.xml", "Politics"),
    ("NYT Politics", "https://rss.nytimes.com/services/xml/rss/nyt/Politics.xml", "Politics"),

    # Tech
    ("Ars Technica", "https://feeds.arstechnica.com/arstechnica/index", "Tech"),
    ("The Verge", "https://www.theverge.com/rss/index.xml", "Tech"),
    ("TechCrunch", "https://techcrunch.com/feed/", "Tech"),
    ("WIRED", "https://www.wired.com/feed/rss", "Tech"),
    ("MIT Tech Review", "https://www.technologyreview.com/feed/", "Tech"),

    # Finance
    ("WSJ", "https://feeds.content.dowjones.io/public/rss/RSSWorldNews", "World"),
    ("WSJ", "https://feeds.content.dowjones.io/public/rss/RSSMarketsMain", "Finance"),
    ("Financial Times", "https://news.google.com/rss/search?q=site:ft.com+when:1d&hl=en-US&gl=US&ceid=US:en", "Finance"),
    ("Bloomberg", "https://news.google.com/rss/search?q=site:bloomberg.com+when:1d&hl=en-US&gl=US&ceid=US:en", "Finance"),

    # Sports
    ("ESPN", "https://www.espn.com/espn/rss/news", "Sports"),
    ("The Athletic", "https://news.google.com/rss/search?q=site:nytimes.com/athletic+when:1d&hl=en-US&gl=US&ceid=US:en", "Sports"),
]

MAX_PER_FEED = 7

# Sources whose stories should always keep their dedicated category tag
LOCKED_TAGS = {"Sports", "Tech", "Politics"}

TAG_KEYWORDS = {
    "Sports": r"\b(nfl|nba|mlb|nhl|ncaa|fifa|soccer|football|basketball|baseball|hockey|golf|tennis|f1|formula 1|olympics|playoffs|quarterback|coach|stadium)\b",
    "Tech": r"\b(ai|artificial intelligence|openai|anthropic|google|apple|microsoft|meta|amazon|nvidia|chip|semiconductor|cyber|cybersecurity|software|startup|robot|spacex|nasa|llm|quantum)\b",
    "Finance": r"\b(stock|stocks|market|markets|fed|federal reserve|inflation|gdp|earnings|wall street|ipo|crypto|bitcoin|bank|banking|tariff|tariffs|economy|economic|bond|yield|investor|recession)\b",
    "Politics": r"\b(senate|congress|white house|president|election|gop|democrat|republican|supreme court|legislation|policy|governor|cabinet|pentagon|diplomat|campaign|midterm|voters|house bill)\b",
    "World": r"\b(ukraine|russia|china|gaza|israel|iran|europe|eu|nato|uk|britain|france|germany|japan|india|middle east|un|united nations|foreign)\b",
}


def classify_story(title: str, default_tag: str) -> str:
    if default_tag in LOCKED_TAGS:
        return default_tag
    lower = title.lower()
    for tag, pattern in TAG_KEYWORDS.items():
        if re.search(pattern, lower):
            return tag
    return default_tag


def resolve_url(url: str) -> str:
    if "news.google.com" not in url:
        return url
    try:
        result = gnewsdecoder(url, interval=0.25)
        if result.get("success") and result.get("decoded_url"):
            return result["decoded_url"]
    except Exception:
        pass
    return url


def get_archive_url(url: str) -> dict:
    if "news.google.com" in url:
        return {"available": False, "url": None}
    try:
        resp = requests.get(
            "https://archive.org/wayback/available",
            params={"url": url},
            timeout=4,
        )
        data = resp.json()
        closest = data.get("archived_snapshots", {}).get("closest", {})
        if closest.get("available") and closest.get("url"):
            return {"available": True, "url": closest["url"]}
    except Exception:
        pass

    return {
        "available": False,
        "url": f"https://web.archive.org/web/*/{url}",
    }


def enrich_article(item: dict) -> dict:
    """Decode Google News links and look up Wayback snapshots in parallel."""
    link = resolve_url(item["raw_link"])
    archive_info = get_archive_url(link)
    return {
        "source": item["source"],
        "tag": item["tag"],
        "title": item["title"],
        "link": link,
        "timestamp": item["timestamp"],
        "archive_available": archive_info["available"],
        "archive_url": archive_info["url"],
    }


def main():
    raw_items = []
    seen_titles = set()

    for source, feed_url, default_tag in FEEDS:
        try:
            parsed = feedparser.parse(feed_url)
        except Exception:
            continue

        for entry in parsed.entries[:MAX_PER_FEED]:
            title = entry.get("title", "Untitled").strip()
            # Strip trailing outlet suffix from Google News RSS titles
            title = re.sub(
                r"\s+-\s+(Reuters|AP News|Financial Times|Bloomberg|The Athletic)$",
                "",
                title,
            )

            key = title.lower()
            if key in seen_titles:
                continue
            seen_titles.add(key)

            published_ts = 0
            if entry.get("published_parsed"):
                published_ts = int(
                    datetime(*entry.published_parsed[:6], tzinfo=timezone.utc).timestamp()
                )

            raw_items.append({
                "source": source,
                "tag": classify_story(title, default_tag),
                "title": title,
                "raw_link": entry.get("link", ""),
                "timestamp": published_ts,
            })

    # Run URL decoding and Wayback lookups concurrently
    with ThreadPoolExecutor(max_workers=8) as executor:
        articles = list(executor.map(enrich_article, raw_items))

    articles.sort(key=lambda x: x["timestamp"], reverse=True)

    os.makedirs("data", exist_ok=True)
    payload = {
        "updated_at": datetime.now(timezone.utc).isoformat(),
        "articles": articles,
    }

    with open("data/news.json", "w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2, ensure_ascii=False)


if __name__ == "__main__":
    main()
