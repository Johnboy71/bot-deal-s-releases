#!/usr/bin/env python3
"""Bot Deals By John - free automated deal scraper (Python 3 stdlib only).

Sources (public, no API keys):
  * Amazon Today's Deals pages (embedded productSearchResponse JSON), paginated
  * CamelCamelCamel top price drops RSS (all + electronics)
  * DealNews RSS (electronics + all); store URL resolved via DealNews click redirect
  * TechBargains RSS (direct store URLs; used when a list/regular price is stated)
  * Slickdeals RSS (frontpage + popular); thread page gives store, final & list price

Publishes to https://bot-deals.apps.grok.bot:
  POST /api/deals           high-end electronics >= 30% off (merged with existing feed)
  POST /api/flash-deals     Amazon Lightning / Limited-Time deals >= 30% off (merged)
  POST /api/scan-heartbeat  always, {"storesScanned": 15}

Auth token: env BOT_DEALS_PUBLISH_TOKEN, or (local only) publishToken in
$BOT_DEALS_CONFIG (default /workspace/bot-deals/feed-config.json). Never printed.

Usage: python3 scrape_deals.py [--dry-run] [--verbose]
"""
import argparse
import concurrent.futures as cf
import html
import gzip
import shutil
import subprocess
import zlib
import http.client
import json
import os
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime

BASE = "https://bot-deals.apps.grok.bot"
MIN_DISCOUNT = 30
FLASH_CAP = 200
UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/131.0 Safari/537.36")
VERBOSE = False


def log(*a):
    print(*a, flush=True)


def vlog(*a):
    if VERBOSE:
        print("  ", *a, flush=True)


def now_iso():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


# ---------------------------------------------------------------- HTTP helpers
_HAVE_CURL = shutil.which("curl") is not None


def fetch_curl(url, timeout=25, referer=None):
    cmd = ["curl", "-s", "-L", "--compressed", "--max-time", str(timeout), "-A", UA,
           "-H", "Accept: text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
           "-H", "Accept-Language: en-US,en;q=0.9", "-w", "\n__CURL_STATUS__%{http_code} %{url_effective}"]
    if referer:
        cmd += ["-e", referer]
    cmd.append(url)
    out = subprocess.run(cmd, capture_output=True, timeout=timeout + 10).stdout.decode("utf-8", "replace")
    i = out.rfind("\n__CURL_STATUS__")
    if i < 0:
        raise RuntimeError("curl failed")
    body = out[:i]
    parts = out[i + len("\n__CURL_STATUS__"):].split(" ", 1)
    status = int(parts[0] or 0)
    final = parts[1].strip() if len(parts) > 1 else url
    if status == 0:
        raise RuntimeError("curl no response")
    if status >= 400:
        raise urllib.error.HTTPError(url, status, "curl", None, None)
    return status, body, final


def fetch(url, timeout=25, referer=None, retries=1):
    if _HAVE_CURL:
        last = None
        for attempt in range(retries + 1):
            try:
                return fetch_curl(url, timeout=timeout, referer=referer)
            except urllib.error.HTTPError as e:
                last = "HTTP %s" % e.code
                if e.code in (403, 404, 410):
                    break
            except Exception as e:  # noqa
                last = type(e).__name__
            time.sleep(1.5 * (attempt + 1))
        # fall through to urllib
    return fetch_urllib(url, timeout=timeout, referer=referer, retries=retries)


def fetch_urllib(url, timeout=25, referer=None, retries=1):
    headers = {
        "User-Agent": UA,
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Accept-Language": "en-US,en;q=0.9",
        "Accept-Encoding": "gzip, deflate",
    }
    if referer:
        headers["Referer"] = referer
    last = None
    for attempt in range(retries + 1):
        try:
            req = urllib.request.Request(url, headers=headers)
            with urllib.request.urlopen(req, timeout=timeout) as r:
                raw = r.read()
                enc = (r.headers.get("Content-Encoding") or "").lower()
                if enc == "gzip":
                    raw = gzip.decompress(raw)
                elif enc == "deflate":
                    raw = zlib.decompress(raw)
                return r.status, raw.decode("utf-8", "replace"), r.geturl()
        except urllib.error.HTTPError as e:
            last = "HTTP %s" % e.code
            if e.code in (403, 404, 410):
                break
        except http.client.IncompleteRead as e:
            partial = e.partial.decode("utf-8", "replace") if isinstance(e.partial, bytes) else str(e.partial)
            if '"productSearchResponse":' in partial and partial.count('"asin"') > 5:
                return 206, partial, url
            last = "IncompleteRead"
        except Exception as e:  # noqa
            last = type(e).__name__
        time.sleep(1.5 * (attempt + 1))
    raise RuntimeError("%s: %s" % (urllib.parse.urlparse(url).netloc, last))


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


_noredirect = urllib.request.build_opener(NoRedirect)


def resolve_redirect(url, referer=None, max_hops=6):
    """Follow redirects manually and return the final URL (no body download of store pages)."""
    headers = {"User-Agent": UA, "Accept-Language": "en-US,en;q=0.9"}
    if referer:
        headers["Referer"] = referer
    cur = url
    for _ in range(max_hops):
        req = urllib.request.Request(cur, headers=headers)
        try:
            resp = _noredirect.open(req, timeout=20)
            body = resp.read().decode("utf-8", "replace")
            code = resp.status
        except urllib.error.HTTPError as e:
            if e.code in (301, 302, 303, 307, 308) and e.headers.get("Location"):
                cur = urllib.parse.urljoin(cur, e.headers["Location"])
                continue
            return None
        except Exception:
            return None
        if code == 200:
            m = re.search(r"location\.replace\(['\"]([^'\"]+)['\"]\)", body) or \
                re.search(r'http-equiv=["\']refresh["\'][^>]*url=([^"\'>]+)', body, re.I)
            if m:
                nxt = html.unescape(m.group(1))
                if nxt != cur:
                    cur = nxt
                    continue
            return cur
    return cur


def api_get(path):
    status, body, _ = fetch(BASE + path, timeout=40, retries=2)
    return json.loads(body)


def api_post(path, payload, token):
    data = json.dumps(payload).encode()
    req = urllib.request.Request(
        BASE + path, data=data, method="POST",
        headers={"Authorization": "Bearer " + token, "Content-Type": "application/json",
                 "User-Agent": "bot-deals-scraper/1.0"})
    try:
        with urllib.request.urlopen(req, timeout=60) as r:
            body = r.read().decode("utf-8", "replace")
            try:
                parsed = json.loads(body)
            except Exception:
                parsed = {}
            return r.status, parsed
    except urllib.error.HTTPError as e:
        return e.code, {"error": e.read().decode("utf-8", "replace")[:200]}


def load_token():
    tok = os.environ.get("BOT_DEALS_PUBLISH_TOKEN", "").strip()
    if tok:
        return tok
    cfg = os.environ.get("BOT_DEALS_CONFIG", "/workspace/bot-deals/feed-config.json")
    try:
        with open(cfg) as f:
            return str(json.load(f).get("publishToken", "")).strip()
    except Exception:
        return ""


# ---------------------------------------------------------------- parsing utils
MONEY = r"\$\s?(\d{1,3}(?:,\d{3})+(?:\.\d{1,2})?|\d+(?:\.\d{1,2})?)"


def to_float(s):
    if s is None:
        return None
    if isinstance(s, (int, float)):
        return float(s)
    m = re.search(r"(\d{1,3}(?:,\d{3})+(?:\.\d{1,2})?|\d+(?:\.\d{1,2})?)", str(s))
    if not m:
        return None
    try:
        return float(m.group(1).replace(",", ""))
    except ValueError:
        return None


def money(v):
    return "$%s" % format(float(v), ",.2f")


def strip_tags(s):
    return re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", " ", s or ""))).strip()


def discount(price, list_price):
    if not price or not list_price or list_price <= price or price <= 0:
        return None
    return int(round((list_price - price) / list_price * 100.0))


def plausible(price, list_price):
    """Reject absurd list prices (e.g. fake MSRP 20x the price)."""
    if not price or not list_price:
        return False
    return list_price <= price * 12


STORE_DOMAINS = [
    ("amazon.", "Amazon"),
    ("bestbuy.com", "Best Buy"),
    ("newegg.com", "Newegg"),
    ("bhphotovideo.com", "B&H Photo"),
    ("walmart.com", "Walmart"),
    ("target.com", "Target"),
    ("costco.com", "Costco"),
    ("samsclub.com", "Sam's Club"),
    ("bjs.com", "BJ's Wholesale"),
    ("crutchfield.com", "Crutchfield"),
    ("staples.com", "Staples"),
    ("officedepot.com", "Office Depot"),
    ("gamestop.com", "GameStop"),
    ("kohls.com", "Kohl's"),
    ("macys.com", "Macy's"),
]
STORE_NAMES = {
    "amazon": "Amazon", "amazon.com": "Amazon", "best buy": "Best Buy", "bestbuy": "Best Buy",
    "newegg": "Newegg", "b&h": "B&H Photo", "b&h photo": "B&H Photo", "b&h photo video": "B&H Photo",
    "b&h photo video pro audio": "B&H Photo", "walmart": "Walmart", "walmart.com": "Walmart",
    "target": "Target", "costco": "Costco", "sam's club": "Sam's Club", "sams club": "Sam's Club",
    "bj's": "BJ's Wholesale", "bj's wholesale": "BJ's Wholesale", "bj's wholesale club": "BJ's Wholesale",
    "crutchfield": "Crutchfield", "staples": "Staples", "office depot": "Office Depot",
    "officedepot": "Office Depot", "gamestop": "GameStop", "kohl's": "Kohl's",
    "kohls": "Kohl's", "macy's": "Macy's", "macys": "Macy's",
}


def store_from_url(url):
    try:
        host = urllib.parse.urlparse(url).netloc.lower()
    except Exception:
        return None
    for dom, name in STORE_DOMAINS:
        if dom in host:
            return name
    return None


def store_from_name(name):
    if not name:
        return None
    n = html.unescape(name).strip().lower()
    if n in STORE_NAMES:
        return STORE_NAMES[n]
    for k, v in STORE_NAMES.items():
        if n.startswith(k):
            return v
    return None


def is_ebay_deal(d):
    store = (d.get("store") or "").strip().lower()
    url = (d.get("url") or "").lower()
    return store == "ebay" or "ebay.com" in url


TRACKING_PARAMS = re.compile(
    r"^(tag|ref|ref_|linkCode|creative|camp|ascsubtag|irgwc|afsrc|irclickid|loc|mpid|acampid|"
    r"utm_\w+|clickid|aff\w*|sid|cjevent|cjdata|ranMID|ranEAID|ranSiteID|mkcid|mkrid|siteid|"
    r"campid|customid|toolid|mkevt|sscid|awc|source|th|psc|smid|content-id|pd_rd_\w+|pf_rd_\w+|"
    r"_encoding|qid|sr|dib|dib_tag|keywords|crid|sprefix|sprefid|linkId|language|ascsubtag)$", re.I)


def canonical_url(url):
    """Normalize a store URL for display + dedupe."""
    if not url:
        return None
    url = html.unescape(url.strip())
    p = urllib.parse.urlparse(url)
    host = p.netloc.lower()
    store = store_from_url(url)
    if store == "Amazon":
        m = re.search(r"/(?:dp|gp/product|gp/aw/d|product)/([A-Z0-9]{10})(?:[/?]|$)", p.path)
        if m:
            return "https://www.amazon.com/dp/" + m.group(1)
    if store == "Walmart":
        m = re.search(r"/ip/(?:[^/]+/)?(\d+)", p.path)
        if m:
            return "https://www.walmart.com/ip/" + m.group(1)
    if store == "Best Buy":
        m = re.search(r"/sku/(\d+)", p.path)
        if m:
            return "https://www.bestbuy.com" + p.path
        q = urllib.parse.parse_qs(p.query)
        if "skuId" in q:
            return "https://www.bestbuy.com/site/-/%s.p?skuId=%s" % (q["skuId"][0], q["skuId"][0])
    if store == "Target":
        m = re.search(r"/-/A-(\d+)", p.path)
        if m:
            return "https://www.target.com" + p.path[: m.end()]
    q = [(k, v) for k, v in urllib.parse.parse_qsl(p.query, keep_blank_values=False)
         if not TRACKING_PARAMS.match(k)]
    path = p.path.rstrip("/") if len(p.path) > 1 else p.path
    return urllib.parse.urlunparse(("https", host, path, "", urllib.parse.urlencode(q), ""))


def asin_of(url):
    if not url:
        return None
    m = re.search(r"amazon\.[a-z.]+/(?:[^/]+/)?(?:dp|gp/product|gp/aw/d)/([A-Z0-9]{10})", url)
    return m.group(1) if m else None


def norm_title(t):
    t = html.unescape(t or "").lower()
    t = re.sub(r"[^a-z0-9]+", " ", t)
    return " ".join(t.split())


def slug(s, n=60):
    s = re.sub(r"[^a-z0-9]+", "-", (s or "").lower()).strip("-")
    return s[:n].strip("-")


# ---------------------------------------------------------------- classification
HIGH_END_BRANDS = re.compile(
    r"\b(apple|samsung|sony|lg|bose|sennheiser|sonos|microsoft|dell|alienware|hp|lenovo|asus|rog|"
    r"acer|msi|razer|nvidia|geforce|amd|radeon|intel|canon|nikon|fujifilm|panasonic|gopro|dji|"
    r"garmin|google|pixel|beats|jbl|bose|bowers|wilkins|klipsch|denon|marantz|yamaha|shure|"
    r"audio-technica|tcl|hisense|vizio|roku|logitech|steelseries|corsair|meta|quest|oculus|"
    r"nintendo|playstation|xbox|valve|steam deck|oneplus|motorola|nothing|anker|soundcore|"
    r"skullcandy|jabra|bang|olufsen|epson|benq|viewsonic|gigabyte|zotac|sapphire|xfx|leica|"
    r"olympus|om system|insta360|dyson|shark|irobot|roborock|ecovacs|bose|philips hue|kindle|"
    r"fire tv|surface|macbook|ipad|iphone|airpods|galaxy|thinkpad|zenbook|vivobook|inspiron|"
    r"xps|spectre|envy|omen|legion|yoga|predator|nitro|zephyrus|tuf|strix|katana|razer blade|"
    r"fitbit|ouraring|oura|whoop|bose|polk|klipsch|svs|martinlogan| kef|kef|wiim|bluesound)\b", re.I)

CATEGORY_PATTERNS = [
    ("tv", re.compile(r"\b(tv|tvs|television|oled|qled|mini[- ]led|bravia)\b(?!.*\bstand\b)", re.I)),
    ("laptop", re.compile(r"\b(laptop|notebook|macbook|chromebook|ultrabook|zenbook|thinkpad|surface laptop|surface pro)\b", re.I)),
    ("desktop", re.compile(r"\b(desktop (pc|computer)|gaming pc|gaming desktop|imac|mac mini|mac studio|mini pc)\b", re.I)),
    ("gpu", re.compile(r"\b(graphics card|gpu|geforce|rtx\s?\d{4}|radeon rx|video card)\b", re.I)),
    ("headphones", re.compile(r"\b(headphones?|earbuds?|earphones?|airpods|headset|iem)\b", re.I)),
    ("camera", re.compile(r"\b(camera|dslr|mirrorless|gopro|lens)\b", re.I)),
    ("monitor", re.compile(r"\bmonitor\b", re.I)),
    ("phone", re.compile(r"\b(smartphone|iphone|galaxy s\d+|galaxy z|pixel \d+|unlocked phone|cell phone)\b", re.I)),
    ("tablet", re.compile(r"\b(tablet|ipad|galaxy tab)\b", re.I)),
    ("audio", re.compile(r"\b(soundbar|sound bar|speaker|receiver|amplifier|turntable|subwoofer|home theater)\b", re.I)),
    ("gaming", re.compile(r"\b(playstation|ps5|xbox|nintendo switch|steam deck|gaming console|meta quest|vr headset|rog ally|legion go)\b", re.I)),
    ("watch", re.compile(r"\b(smartwatch|smart watch|apple watch|galaxy watch|pixel watch|garmin)\b", re.I)),
    ("computer", re.compile(r"\b(cpu|processor|motherboard|ssd|nvme|ddr[45]|ram kit|power supply)\b", re.I)),
    ("ereader", re.compile(r"\b(kindle|e-reader|ereader|remarkable)\b", re.I)),
    ("drone", re.compile(r"\bdrone\b", re.I)),
    ("projector", re.compile(r"\bprojector\b", re.I)),
    ("smarthome", re.compile(r"\b(robot vacuum|robotic vacuum|roborock|roomba|dyson)\b", re.I)),
    ("printer", re.compile(r"\b(printer|laserjet|officejet)\b", re.I)),
]

ACCESSORY_RE = re.compile(
    r"\b(case|cases|cover|covers|screen protector|protector|cable|cables|charger|charging cable|"
    r"adapter|mount|stand for|wall mount|holder|strap|band for|replacement|skin|sleeve|"
    r"keyboard cover|stylus tips?|ear tips|earpads|ear pads|dock cover|hub for|usb hub|"
    r"cleaning|sticker|decal|bag for|backpack for|tripod for|remote control for|batteries for|"
    r"battery for|filter for|gift card|egift|subscription|protection plan|warranty|"
    r"toy|kids'? camera|kids camera|for kids|membership|game pass|"
    r"security cam\w*|eufycam|blink|outdoor cam|indoor cam|video doorbell|doorbell|"
    r"robot vacuum|robotic vacuum|roomba|roborock|ecovacs|cordless vacuum|stick vacuum|vacuum|"
    r"tv stand|monitor stand|monitor arm|screenbar|power bank|memory card|microsd|sd card|"
    r"usb flash|flash drive|filament|thermostat|smart plug|light bulb)\b", re.I)

# Budget / low-end hardware that is not "high-end" even when deeply discounted.
LOW_END_RE = re.compile(
    r"\b(intel\s+)?(n95|n100|n150|n200|celeron|pentium|athlon)\b|\b(kids|kid's|toddler)\b", re.I)

MIN_PRICE_BY_CATEGORY = {
    "tv": 200, "laptop": 400, "desktop": 400, "gpu": 250, "headphones": 70, "camera": 200,
    "monitor": 150, "phone": 250, "tablet": 150, "audio": 80, "gaming": 150, "watch": 120,
    "computer": 80, "ereader": 90, "drone": 150, "projector": 150, "smarthome": 150, "printer": 100,
}


def high_end_category(title, price, hint=""):
    t = title or ""
    if ACCESSORY_RE.search(t) or LOW_END_RE.search(t):
        return None
    text = t + " " + (hint or "")
    for cat, pat in CATEGORY_PATTERNS:
        if pat.search(t) or (hint and pat.search(hint)):
            if price is not None and price < MIN_PRICE_BY_CATEGORY.get(cat, 50):
                return None
            # require a recognizable brand OR a premium price to avoid no-name junk
            if HIGH_END_BRANDS.search(text) or (price is not None and price >= 300):
                return cat
            return None
    return None


def condition_flag(text):
    return bool(re.search(r"\b(renewed|refurbished|refurb|open[- ]box|used|pre-owned|restored)\b", text or "", re.I))


# ---------------------------------------------------------------- candidate model
class Cand:
    def __init__(self, source, title, store, url, price, list_price, image=None, details="",
                 category_hint="", deal_type=None, ends_at=None, claimed=None, amazon_category=None,
                 resolve=None):
        self.source = source
        self.title = strip_tags(title)[:240]
        self.store = store
        self.url = url
        self.price = price
        self.list_price = list_price
        self.image = image if image and str(image).startswith("https://") else None
        self.details = details
        self.category_hint = category_hint
        self.deal_type = deal_type
        self.ends_at = ends_at
        self.claimed = claimed
        self.amazon_category = amazon_category
        self.resolve = resolve  # callable -> store url, for sources linking to their own site

    truncated = False

    @property
    def pct(self):
        return discount(self.price, self.list_price)


# ---------------------------------------------------------------- Amazon deals pages
AMZ_CATEGORY = {
    "gl_home": "Home & Kitchen", "gl_kitchen": "Home & Kitchen", "gl_drugstore": "Health & Household",
    "gl_beauty": "Beauty & Personal Care", "gl_apparel": "Fashion", "gl_shoes": "Fashion",
    "gl_sports": "Sports & Outdoors", "gl_pet_products": "Pet Supplies",
    "gl_wireless": "Cell Phones & Accessories", "gl_pc": "Electronics", "gl_electronics": "Electronics",
    "gl_camera": "Electronics", "gl_video_games": "Gaming", "gl_toy": "Toys & Games",
    "gl_office_product": "Office Products", "gl_automotive": "Automotive", "gl_furniture": "Home & Kitchen",
    "gl_digital_devices_4": "Electronics", "gl_digital_devices": "Electronics",
    "gl_digital_products_3": "Electronics", "gl_digital_text": "Electronics",
    "gl_digital_text_2": "Electronics", "gl_vdo_devices": "Electronics",
    "gl_home_improvement": "Tools & Home Improvement", "gl_tools": "Tools & Home Improvement",
    "gl_lawn_and_garden": "Patio, Lawn & Garden", "gl_baby": "Baby", "gl_baby_product": "Baby",
    "gl_biss": "Home & Kitchen",
}


def extract_psr(raw):
    key = '"productSearchResponse":'
    i = raw.find(key)
    if i < 0:
        return None
    try:
        obj, _ = json.JSONDecoder().raw_decode(raw[i + len(key):])
        return obj
    except Exception:
        return None


def amz_badge_pct(p):
    try:
        t = p["dealBadge"]["label"]["content"]["fragments"][0]["text"]
        m = re.search(r"(\d+)%", t)
        return int(m.group(1)) if m else None
    except Exception:
        return None


def amz_ends(p):
    try:
        for fr in p["dealBadge"]["messaging"]["content"]["fragments"]:
            if "countdownTimer" in fr:
                return fr["countdownTimer"].get("targetTime")
    except Exception:
        pass
    return None


def amz_image(p):
    try:
        img = p.get("image") or {}
        hi = img.get("hiRes") or img.get("lowRes") or {}
        if hi.get("baseUrl"):
            return hi["baseUrl"] + "." + (hi.get("extension") or "jpg")
    except Exception:
        pass
    return None


def amz_price(p, key):
    try:
        return float(p["price"][key]["price"])
    except Exception:
        return None


def scrape_amazon(max_pages=12):
    products = {}
    start = 0
    pages = 0
    errors = []
    while pages < max_pages:
        url = "https://www.amazon.com/deals?promotionsSearchStartIndex=%d&promotionsSearchPageSize=90" % start
        try:
            _, raw, _ = fetch(url, timeout=30, retries=1)
        except Exception as e:
            errors.append(str(e))
            break
        resp = extract_psr(raw)
        if not resp:
            errors.append("no productSearchResponse (blocked?)")
            break
        ps = resp.get("products") or []
        for p in ps:
            if p.get("asin"):
                products.setdefault(p["asin"], p)
        pages += 1
        nxt = resp.get("nextIndex")
        if not ps or not isinstance(nxt, int) or nxt <= start:
            break
        start = nxt
        time.sleep(0.7)
    cands = []
    for asin, p in products.items():
        price = amz_price(p, "priceToPay")
        basis = amz_price(p, "basisPrice")
        if price is None:
            continue
        pct = discount(price, basis)
        if pct is None:
            continue
        dtype_raw = (p.get("dealDetails") or {}).get("type") or ""
        deal_type = {"LIGHTNING_DEAL": "Lightning Deal", "BEST_DEAL": "Limited-Time Deal"}.get(
            dtype_raw, "Price Drop")
        claimed = (p.get("dealDetails") or {}).get("percentClaimed")
        claimed_i = int(claimed) if isinstance(claimed, (int, float)) else None
        pc = p.get("productCategory") or {}
        sym = pc.get("symbol") if isinstance(pc, dict) else ""
        ptype = (pc.get("productType") or "") if isinstance(pc, dict) else ""
        basis_label = ""
        try:
            basis_label = p["price"]["basisPrice"].get("label") or ""
        except Exception:
            pass
        c = Cand(
            source="Amazon Today's Deals", title=p.get("title") or "", store="Amazon",
            url="https://www.amazon.com/dp/" + asin, price=price, list_price=basis,
            image=amz_image(p), deal_type=deal_type, ends_at=amz_ends(p), claimed=claimed_i,
            amazon_category=AMZ_CATEGORY.get(sym, "Amazon"),
            category_hint=ptype.replace("_", " ").lower(),
        )
        c.basis_label = basis_label.strip(": ") or "list price"
        cands.append(c)
    return cands, {"pages": pages, "products": len(products), "errors": errors}


# ---------------------------------------------------------------- RSS helpers
def parse_rss(body):
    try:
        root = ET.fromstring(body.encode("utf-8"))
    except ET.ParseError:
        body2 = re.sub(r"&(?!(?:amp|lt|gt|quot|apos|#\d+|#x[0-9a-fA-F]+);)", "&amp;", body)
        root = ET.fromstring(body2.encode("utf-8"))
    return root.findall(".//item")


def child_text(item, local):
    for ch in item:
        if ch.tag.split("}")[-1] == local:
            return (ch.text or "").strip()
    return ""


def child_attr(item, local, attr):
    for ch in item:
        if ch.tag.split("}")[-1] == local:
            return ch.attrib.get(attr)
    return None


def fetch_feed(name, url):
    try:
        status, body, _ = fetch(url, timeout=25, retries=1)
        items = parse_rss(body)
        return name, items, None
    except Exception as e:
        return name, [], str(e)


# ---------------------------------------------------------------- CamelCamelCamel
CCC_RE = re.compile(
    r"^(?P<title>.+?)\s+-\s+down\s+(?P<pct>[\d.]+)%\s+\(\$[\d,.]+\)\s+to\s+\$(?P<to>[\d,.]+)\s+from\s+\$(?P<from>[\d,.]+)\s*$")


def scrape_ccc(feeds):
    cands = []
    stats = {}
    for name, url in feeds:
        _, items, err = fetch_feed(name, url)
        stats[name] = {"items": len(items), "error": err}
        for it in items:
            title = html.unescape(child_text(it, "title"))
            m = CCC_RE.match(title)
            link = child_text(it, "link")
            am = re.search(r"/product/([A-Z0-9]{10})", link)
            if not m or not am:
                continue
            price = to_float(m.group("to"))
            prev = to_float(m.group("from"))
            c = Cand(source="CamelCamelCamel", title=m.group("title"), store="Amazon",
                     url="https://www.amazon.com/dp/" + am.group(1), price=price, list_price=prev,
                     details="Amazon price drop tracked by CamelCamelCamel: down %s%% to %s from %s." % (
                         m.group("pct"), money(price or 0), money(prev or 0)))
            cands.append(c)
    return cands, stats


# ---------------------------------------------------------------- DealNews
DN_NS = "{https://www.dealnews.com/ns/rss/1.1.htm}"


def dn_summary(item):
    d = child_text(item, "description")
    m = re.search(r'class="snippet summary" title="([^"]*)"', d)
    if m:
        return html.unescape(m.group(1)).replace("\xa0", " ")
    return strip_tags(d)


def infer_list_price(price, text):
    """Derive a list/regular price from deal text: 'NN% off', '$NN off', 'reg. $NN', 'was $NN'."""
    if not price or not text:
        return None, None
    t = text.replace("\xa0", " ")
    m = re.search(r"(?:regular(?:\s+price)?|reg\.?|list(?:\s+price)?|originally|was|normally|msrp)\s*(?:price\s*)?(?:of\s*)?\$\s?([\d,]+(?:\.\d{1,2})?)", t, re.I)
    if m:
        lp = to_float(m.group(1))
        if lp and lp > price:
            return lp, "stated"
    m = re.search(r"\$\s?([\d,]+(?:\.\d{1,2})?)\s+off\b", t, re.I)
    if m and not re.search(r"up to\s+\$", t, re.I):
        off = to_float(m.group(1))
        if off and off > 0:
            return price + off, "amount off"
    m = re.search(r"down from\s+\$\s?([\d,]+(?:\.\d{1,2})?)", t, re.I)
    if m:
        lp = to_float(m.group(1))
        if lp and lp > price:
            return lp, "stated"
    m = re.search(r"(\d{1,2})%\s*off", t, re.I)
    if m and not re.search(r"up to\s+\d+%", t, re.I):
        pct = int(m.group(1))
        if 0 < pct < 95:
            return round(price / (1 - pct / 100.0), 2), "percent off"
    return None, None


def scrape_dealnews(feeds):
    cands = []
    stats = {}
    seen_links = set()
    for name, url in feeds:
        _, items, err = fetch_feed(name, url)
        stats[name] = {"items": len(items), "error": err}
        for it in items:
            link = child_text(it, "link")
            if link in seen_links:
                continue
            seen_links.add(link)
            retailer = ""
            for ch in it:
                if ch.tag == DN_NS + "retailer":
                    retailer = (ch.text or "").strip()
            store = store_from_name(retailer)
            if not store:
                continue
            dtype = ""
            cat = ""
            for ch in it:
                if ch.tag == DN_NS + "dealType":
                    dtype = (ch.text or "").strip()
                if ch.tag == DN_NS + "category":
                    cat = (ch.text or "").strip()
            if dtype and dtype != "deal":
                continue  # skip sale roundups
            price = to_float(child_text(it, "price"))
            title = html.unescape(child_text(it, "title"))
            if price is None:
                m = re.search(r"for\s+" + MONEY, title)
                price = to_float(m.group(1)) if m else None
            if price is None:
                continue
            summary = dn_summary(it)
            lp, how = infer_list_price(price, summary)
            if lp is None:
                continue
            img = child_attr(it, "content", "url")
            if img:
                img = html.unescape(img)
            clean_title = re.sub(r"\s+for\s+\$[\d,.]+.*$", "", title).strip()
            c = Cand(source="DealNews", title=clean_title or title, store=store, url=None,
                     price=price, list_price=lp, image=img, category_hint=cat,
                     details="DealNews: " + summary[:400])
            c.dn_link = link
            cands.append(c)
    return cands, stats


def resolve_dealnews(c):
    try:
        _, page, _ = fetch(c.dn_link, timeout=25)
    except Exception:
        return None
    links = re.findall(r'href="(https://www\.dealnews\.com/lw/click\.html\?[^"]+)"[^>]*>\s*(?:Buy|Shop) Now at ([^<]+)<', page)
    if not links:
        return None
    chosen = None
    for href, retailer in links:
        if store_from_name(strip_tags(retailer)) == c.store:
            chosen = href
            break
    if chosen is None:
        chosen = links[0][0]
    final = resolve_redirect(html.unescape(chosen), referer="https://www.dealnews.com/")
    if final and store_from_url(final):
        return final
    return None


# ---------------------------------------------------------------- TechBargains
def scrape_techbargains(feeds):
    cands = []
    stats = {}
    for name, url in feeds:
        _, items, err = fetch_feed(name, url)
        stats[name] = {"items": len(items), "error": err}
        for it in items:
            link = html.unescape(child_text(it, "link"))
            store = store_from_url(link) or store_from_name(child_text(it, "vendorname"))
            if not store or not store_from_url(link):
                continue
            title = html.unescape(child_text(it, "title"))
            prices = [to_float(x) for x in re.findall(MONEY, title)]
            prices = [p for p in prices if p]
            if not prices:
                continue
            price = prices[-1]
            lp, how = infer_list_price(price, title)
            if lp is None and len(prices) >= 2 and prices[-2] > price and re.search(r"reg|was|list", title, re.I):
                lp = prices[-2]
            if lp is None:
                continue
            img = child_text(it, "imagelink") or None
            clean_title = re.sub(r"\s+\$[\d,.]+.*$", "", title).strip()
            cands.append(Cand(source="TechBargains", title=clean_title or title, store=store, url=link,
                              price=price, list_price=lp, image=img,
                              category_hint=html.unescape(child_text(it, "category")),
                              details="TechBargains listing at %s: %s" % (store, title[:200])))
    return cands, stats


# ---------------------------------------------------------------- Slickdeals
def scrape_slickdeals(feeds, max_threads=30):
    stats = {}
    threads = []
    seen = set()
    for name, url in feeds:
        _, items, err = fetch_feed(name, url)
        stats[name] = {"items": len(items), "error": err}
        for it in items:
            link = html.unescape(child_text(it, "link"))
            m = re.search(r"slickdeals\.net/f/(\d+)", link)
            if not m or m.group(1) in seen:
                continue
            seen.add(m.group(1))
            enc = ""
            for ch in it:
                if ch.tag.endswith("encoded"):
                    enc = ch.text or ""
            img = None
            im = re.search(r'<img[^>]+src="([^"]+)"', enc)
            if im:
                img = html.unescape(im.group(1))
            threads.append((m.group(1), link.split("?")[0], html.unescape(child_text(it, "title")), img))
    threads = threads[:max_threads]

    def one(t):
        tid, url, title, img = t
        try:
            _, page, _ = fetch(url, timeout=25)
        except Exception as e:
            return None
        i = page.find('"product":{')
        if i < 0:
            return None
        try:
            prod, _ = json.JSONDecoder().raw_decode(page[i + len('"product":'):])
        except Exception:
            return None
        if str(prod.get("isExpiredDeal", "No")).lower() == "yes":
            return None
        store = store_from_name(prod.get("store"))
        if not store:
            return None
        price = to_float(prod.get("finalPrice"))
        lp = to_float(prod.get("listPrice"))
        if not price:
            return None
        if not lp or lp <= price:
            lp2, _ = infer_list_price(price, title + " " + strip_tags(page[page.find("dealDetails"):page.find("dealDetails") + 3000] if "dealDetails" in page else ""))
            lp = lp2
        if not lp or lp <= price:
            return None
        # store URL: look for a direct product link in the thread
        store_url = None
        for pat in [r"https?://(?:www\.)?amazon\.com/(?:[^\"/\s]+/)?(?:dp|gp/product)/[A-Z0-9]{10}",
                    r"https?://(?:www\.)?bestbuy\.com/(?:site|product)/[^\"\s<>]+",
                    r"https?://(?:www\.)?walmart\.com/ip/[^\"\s<>]+",
                    r"https?://(?:www\.)?target\.com/p/[^\"\s<>]+",
                    r"https?://(?:www\.)?newegg\.com/[^\"\s<>]+/p/[^\"\s<>]+",
                    r"https?://(?:www\.)?bhphotovideo\.com/c/product/[^\"\s<>]+",
                    r"https?://(?:www\.)?costco\.com/[^\"\s<>]+\.product\.\d+\.html"]:
            mm = re.search(pat, html.unescape(page))
            if mm and store_from_url(mm.group(0)) == store:
                store_url = mm.group(0)
                break
        if not store_url:
            store_url = url  # fall back to the Slickdeals thread (has the Get Deal button)
        cat = prod.get("category") or ""
        c = Cand(source="Slickdeals", title=prod.get("title") or title, store=store, url=store_url,
                 price=price, list_price=lp, image=img, category_hint=cat,
                 details="Slickdeals community deal at %s: %s. Thread: %s" % (store, (prod.get("title") or title)[:160], url))
        return c

    cands = []
    with cf.ThreadPoolExecutor(max_workers=5) as ex:
        for c in ex.map(one, threads):
            if c:
                cands.append(c)
    stats["slickdeals_threads_checked"] = len(threads)
    return cands, stats


# ---------------------------------------------------------------- merging
def deal_keys(d):
    keys = set()
    u = d.get("url") or ""
    cu = canonical_url(u) if u else None
    if cu:
        keys.add("u:" + cu.lower())
    a = asin_of(u)
    if a:
        keys.add("a:" + a)
    nt = norm_title(d.get("title"))
    if nt:
        keys.add("t:" + (d.get("store") or "") + "|" + nt)
        keys.add("tn:" + nt)
    return keys


def build_high_end(cands, existing, now):
    merged = [dict(d) for d in existing]
    index = {}
    for i, d in enumerate(merged):
        for k in deal_keys(d):
            index.setdefault(k, i)
    added, updated, skipped = [], [], []
    pending_resolve = []
    qualified = []
    for c in cands:
        pct = c.pct
        if pct is None or pct < MIN_DISCOUNT or not plausible(c.price, c.list_price):
            continue
        cat = high_end_category(c.title, c.price, c.category_hint)
        if not cat:
            continue
        if condition_flag(c.title):
            continue
        if not c.store:
            continue
        if "..." in c.title or "…" in c.title:
            c.truncated = True
        qualified.append((c, pct, cat))

    # resolve DealNews store URLs only for qualified candidates
    todo = [c for c, _, _ in qualified if c.url is None and c.source == "DealNews"]
    if todo:
        with cf.ThreadPoolExecutor(max_workers=4) as ex:
            results = list(ex.map(resolve_dealnews, todo))
        for c, u in zip(todo, results):
            c.url = u

    full_titles = {}
    for c, _, _ in qualified:
        if c.url and not getattr(c, "truncated", False):
            a = asin_of(c.url)
            if a:
                full_titles.setdefault(a, c.title)
    for d in existing:
        a = asin_of(d.get("url") or "")
        if a and d.get("title"):
            full_titles.setdefault(a, d["title"])

    for c, pct, cat in qualified:
        if not c.url:
            skipped.append((c.title, "no store url"))
            continue
        if getattr(c, "truncated", False):
            a = asin_of(c.url)
            if a and a in full_titles:
                c.title = full_titles[a]
            else:
                skipped.append((c.title, "truncated title"))
                continue
        st = store_from_url(c.url)
        if st:
            c.store = st
        url = canonical_url(c.url)
        a = asin_of(url)
        ident = a.lower() if a else slug(url.split("//")[-1], 40)
        store_slug = slug(c.store, 20)
        new = {
            "id": "%s-%s-%s" % (slug(c.title, 50), store_slug, ident[:12]),
            "title": c.title,
            "store": c.store,
            "price": money(c.price),
            "listPrice": money(c.list_price),
            "discountPercent": pct,
            "details": c.details or ("%s at %s, %d%% off %s." % (c.title, c.store, pct, money(c.list_price))),
            "url": url,
            "imageUrl": c.image,
            "publishedAt": now,
        }
        if c.source == "Amazon Today's Deals":
            new["details"] = "%s on Amazon, %s, %d%% off its %s of %s. Found by the automated deal scraper." % (
                c.title, c.deal_type or "deal", pct, getattr(c, "basis_label", "list price"), money(c.list_price))
        elif c.source == "CamelCamelCamel":
            new["details"] = "%s at Amazon, now %s, down %d%% from %s (price drop tracked by CamelCamelCamel). Found by the automated deal scraper." % (
                c.title, money(c.price), pct, money(c.list_price))
        else:
            new["details"] = "%s at %s, %s, %d%% off %s. Source: %s. %s" % (
                c.title, c.store, money(c.price), pct, money(c.list_price), c.source,
                (c.details.split(": ", 1)[-1][:300] if c.source == "DealNews" else ""))
            new["details"] = new["details"].strip()
        keys = deal_keys(new)
        hit = None
        for k in keys:
            if k in index:
                hit = index[k]
                break
        if hit is None:
            merged.append(new)
            for k in keys:
                index.setdefault(k, len(merged) - 1)
            added.append(new)
        else:
            old = merged[hit]
            old_price = to_float(old.get("price"))
            if old_price and c.price < old_price - 0.009:
                old["price"] = new["price"]
                old["listPrice"] = new["listPrice"]
                old["discountPercent"] = pct
                old["publishedAt"] = now
                if not old.get("imageUrl") and new.get("imageUrl"):
                    old["imageUrl"] = new["imageUrl"]
                updated.append(old)
    return merged, added, updated, skipped, len(qualified)


def parse_iso(s):
    if not s:
        return None
    try:
        return datetime.fromisoformat(s.replace("Z", "+00:00"))
    except Exception:
        return None


def build_flash(amz_cands, existing, now, amazon_ok):
    nowdt = datetime.now(timezone.utc)
    by_asin = {}
    order = []
    for d in existing:
        a = asin_of(d.get("url") or "") or (d.get("id") or "").replace("amz-flash-", "").upper()
        if not a:
            continue
        ends = parse_iso(d.get("endsAt"))
        if ends and ends < nowdt:
            continue  # expired
        by_asin[a] = dict(d)
        order.append(a)
    added = updated = 0
    seen_now = set()
    for c in amz_cands:
        pct = c.pct
        if pct is None or pct < MIN_DISCOUNT or not plausible(c.price, c.list_price):
            continue
        a = asin_of(c.url)
        if not a:
            continue
        seen_now.add(a)
        if a in by_asin:
            old = by_asin[a]
            changed = False
            if to_float(old.get("price")) != c.price:
                old["price"] = money(c.price)
                changed = True
            old["listPrice"] = money(c.list_price)
            old["discountPercent"] = pct
            if c.deal_type:
                old["dealType"] = c.deal_type
            if c.claimed is not None:
                old["percentClaimed"] = c.claimed
            if c.ends_at:
                old["endsAt"] = c.ends_at
            if c.image and not old.get("imageUrl"):
                old["imageUrl"] = c.image
            if changed:
                updated += 1
        else:
            by_asin[a] = {
                "id": "amz-flash-" + a.lower(),
                "title": c.title,
                "category": c.amazon_category or "Amazon",
                "dealType": c.deal_type or "Price Drop",
                "price": money(c.price),
                "listPrice": money(c.list_price),
                "discountPercent": pct,
                "percentClaimed": c.claimed,
                "endsAt": c.ends_at,
                "details": "%s on Amazon, %d%% off its %s of %s. Seen on Amazon's Today's Deals." % (
                    c.deal_type or "Deal", pct, getattr(c, "basis_label", "list price"), money(c.list_price)),
                "url": "https://www.amazon.com/dp/" + a,
                "imageUrl": c.image,
                "publishedAt": now,
            }
            order.append(a)
            added += 1
    existing_asins = set()
    for d in existing:
        a = asin_of(d.get("url") or "") or (d.get("id") or "").replace("amz-flash-", "").upper()
        if a:
            existing_asins.add(a)
    kept_existing = [by_asin[a] for a in order if a in by_asin and a in existing_asins]
    fresh = [by_asin[a] for a in order if a in by_asin and a not in existing_asins]
    kept_existing.sort(key=lambda d: -(d.get("discountPercent") or 0))
    fresh.sort(key=lambda d: -(d.get("discountPercent") or 0))
    out = kept_existing + fresh
    # If Amazon was reachable, drop deals not seen in this scan that have no end time and are older than 24h
    if amazon_ok and seen_now:
        keep = []
        for d in out:
            a = asin_of(d.get("url") or "")
            if a in seen_now or d.get("endsAt"):
                keep.append(d)
                continue
            pub = parse_iso(d.get("publishedAt"))
            if pub and (nowdt - pub).total_seconds() < 24 * 3600:
                keep.append(d)
        out = keep
    if len(out) > FLASH_CAP:
        # keep every surviving existing deal; fill remaining slots with the deepest new discounts
        keep_old = kept_existing[:FLASH_CAP]
        room = FLASH_CAP - len(keep_old)
        out = keep_old + fresh[:max(room, 0)]
    out.sort(key=lambda d: -(d.get("discountPercent") or 0))
    return out[:FLASH_CAP], added, updated


# ---------------------------------------------------------------- main
def main():
    global VERBOSE
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true", help="scrape and merge but do not POST")
    ap.add_argument("--verbose", action="store_true")
    ap.add_argument("--amazon-pages", type=int, default=12)
    args = ap.parse_args()
    VERBOSE = args.verbose
    now = now_iso()
    log("Bot Deals scraper start", now, "(dry-run)" if args.dry_run else "")

    # 1. existing feeds
    existing_deals_raw = api_get("/api/deals").get("deals", [])
    existing_deals = [d for d in existing_deals_raw if not is_ebay_deal(d)]
    ebay_removed = len(existing_deals) != len(existing_deals_raw)
    existing_flash = api_get("/api/flash-deals").get("deals", [])
    log("Existing feed: %d high-end deals, %d flash deals" % (len(existing_deals), len(existing_flash)))
    if ebay_removed:
        log("Dropped %d existing eBay deal(s) from the high-end feed." % (
            len(existing_deals_raw) - len(existing_deals)))

    # 2. sources in parallel
    results = {}
    with cf.ThreadPoolExecutor(max_workers=5) as ex:
        futs = {
            "amazon": ex.submit(scrape_amazon, args.amazon_pages),
            "ccc": ex.submit(scrape_ccc, [
                ("camelcamelcamel top drops", "https://camelcamelcamel.com/top_drops/feed"),
                ("camelcamelcamel electronics", "https://camelcamelcamel.com/top_drops/feed?bn=electronics"),
            ]),
            "dealnews": ex.submit(scrape_dealnews, [
                ("dealnews electronics", "https://www.dealnews.com/c142/Electronics/?rss=1"),
                ("dealnews all", "https://www.dealnews.com/?rss=1"),
            ]),
            "techbargains": ex.submit(scrape_techbargains, [
                ("techbargains", "https://www.techbargains.com/rss.xml"),
            ]),
            "slickdeals": ex.submit(scrape_slickdeals, [
                ("slickdeals frontpage", "https://slickdeals.net/newsearch.php?mode=frontpage&searcharea=deals&searchin=first&rss=1"),
                ("slickdeals popular", "https://slickdeals.net/newsearch.php?mode=popdeals&searcharea=deals&searchin=first&rss=1"),
            ]),
        }
        for k, f in futs.items():
            try:
                results[k] = f.result()
            except Exception as e:
                results[k] = ([], {"error": "%s: %s" % (type(e).__name__, e)})

    amz_cands, amz_stats = results["amazon"]
    amazon_ok = amz_stats.get("products", 0) > 0
    log("Amazon Today's Deals: pages=%s products=%s errors=%s" % (
        amz_stats.get("pages"), amz_stats.get("products"), amz_stats.get("errors")))
    all_cands = list(amz_cands)
    for k in ("ccc", "dealnews", "techbargains", "slickdeals"):
        cands, stats = results[k]
        log("%s: candidates with price+list=%d %s" % (k, len(cands), json.dumps(stats)))
        all_cands.extend(cands)
    stores_seen = sorted({c.store for c in all_cands if c.store})
    log("Stores represented in candidates: %s" % ", ".join(stores_seen))

    # 3. high-end merge
    merged, added, updated, skipped, nqual = build_high_end(all_cands, existing_deals, now)
    merged = [d for d in merged if not is_ebay_deal(d)]
    log("High-end qualifying candidates: %d | new: %d | price drops on existing: %d | skipped: %d" % (
        nqual, len(added), len(updated), len(skipped)))
    for d in added:
        log("  NEW  [%s] %s | %s (list %s, %s%% off) | %s" % (
            d["store"], d["title"][:90], d["price"], d["listPrice"], d["discountPercent"], d["url"]))
    for d in updated:
        log("  DROP [%s] %s | now %s (%s%% off) | %s" % (
            d["store"], d["title"][:90], d["price"], d["discountPercent"], d["url"]))
    for t, why in skipped:
        vlog("skip", t[:80], why)

    # 4. flash merge
    flash, f_added, f_updated = build_flash(amz_cands, existing_flash, now, amazon_ok)
    amz_flash_now = sum(1 for c in amz_cands if (c.pct or 0) >= MIN_DISCOUNT)
    log("Amazon flash/price-drop deals >= %d%% seen now: %d | flash feed: %d -> %d (added %d, price-updated %d)" % (
        MIN_DISCOUNT, amz_flash_now, len(existing_flash), len(flash), f_added, f_updated))

    if args.dry_run:
        log("Dry run: nothing posted.")
        return 0

    token = load_token()
    if not token:
        log("ERROR: BOT_DEALS_PUBLISH_TOKEN is not set; cannot publish.")
        return 2
    rc = 0
    if added or updated or ebay_removed:
        st, resp = api_post("/api/deals", {"deals": merged}, token)
        log("POST /api/deals -> %s (feed now %s)" % (st, len(resp.get("deals", [])) if isinstance(resp, dict) else "?"))
        rc |= 0 if st == 200 else 1
    else:
        log("No new high-end deals or further drops; /api/deals not posted.")
    if amazon_ok and (f_added or f_updated or len(flash) != len(existing_flash)):
        st, resp = api_post("/api/flash-deals", {"deals": flash}, token)
        log("POST /api/flash-deals -> %s (feed now %s)" % (st, len(resp.get("deals", [])) if isinstance(resp, dict) else "?"))
        rc |= 0 if st == 200 else 1
    else:
        log("Flash feed unchanged or Amazon unavailable; /api/flash-deals not posted.")
    st, resp = api_post("/api/scan-heartbeat", {"storesScanned": 15}, token)
    log("POST /api/scan-heartbeat -> %s %s" % (st, json.dumps(resp)[:200] if resp else ""))
    rc |= 0 if st == 200 else 1
    return rc


if __name__ == "__main__":
    sys.exit(main())
