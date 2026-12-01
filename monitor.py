import asyncio
import json
import os
import re
import time
from contextlib import asynccontextmanager
from datetime import datetime, timedelta
from pathlib import Path
from typing import Optional, List, Dict, Any, Tuple
from urllib.parse import urlparse

import aiohttp
from curl_cffi.requests import AsyncSession
from bs4 import BeautifulSoup
from PySide6.QtCore import QThread, Signal

from notifier import DiscordNotifier
from database import ANY_PRICE_TARGET
import fastparse
import aodparse

# lxml parses Amazon's ~0.5MB HTML 5-10x faster than the pure-Python
# html.parser. At wishlist fan-out rates (~13 parses/sec) that's the
# single biggest CPU saving in the app. Fall back gracefully if lxml
# isn't installed.
try:
    import lxml  # noqa: F401
    SOUP_PARSER = "lxml"
except ImportError:
    SOUP_PARSER = "html.parser"


PROXIES_FILE = Path("proxies.txt")

HTTP_TIMEOUT_SECONDS = 3
HTTP_CONCURRENCY = 80

# Only the head of an Amazon product page is parsed. Measured over 21
# real pages: title lands by 355KB and corePrice by 369KB, while the
# pages themselves run 1.3-1.8MB. Parsing the whole thing cost 2.79s
# versus 1.01s for the head, and was 63% of total request time.
# 512KB keeps ~143KB of headroom over the deepest field observed.
PARSE_HTML_MAX_BYTES = 512 * 1024

# Captcha/robot pages are small and say so near the top, so only the
# head needs lowercasing. Lowercasing a 1.5MB body per request was pure
# waste (a full string copy) just to run two substring checks.
CAPTCHA_SCAN_BYTES = 64 * 1024

# ---------------------------------------------------------------------
# CHEAP VERDICT
#
# Most scans land on a page that cannot possibly ping: no buy box, or a
# definitive out-of-stock. Those need a yes/no, not a parsed document,
# and string scanning answers that in ~35ms where BeautifulSoup takes
# ~1050ms on this box. Verified to agree with _parse_dom on the stock
# field for every cached page.
#
# Plain `in` checks rather than an alternation regex: str.find runs at C
# speed while alternation walks the buffer once per branch. Nothing
# lowercases the whole page either; only the short availability slice is
# folded, which is the one place Amazon varies case.
# ---------------------------------------------------------------------
_BTN_LITERALS = ('id="add-to-cart-button"', 'name="submit.add-to-cart"',
                 'name="submit.addToCart"', 'id="buy-now-button"',
                 'name="submit.buy-now"', 'name="submit.buyNow"')
_PRE_LITERALS = ('id="preorder-button"', 'id="placePreOrderButton"',
                 'name="submit.preorder"', 'name="submit.preorder-update"',
                 'name="submit.pre-order"')
_OOS_PHRASES = ("currently unavailable", "temporarily out of stock",
                "out of stock")
_OOS_BACK = "we don't know when or if this item will be back"
_RE_TAGS = re.compile(r"<[^>]+>")
_RE_CHEAP_PRICE = re.compile(r'class="a-offscreen"\s*>\s*(\$[\d,]+\.\d{2})')
_RE_CHEAP_TITLE = re.compile(r'id="productTitle"[^>]*>([^<]{1,300})<')
_RE_PREORDER_TEXT = re.compile(r"pre-?order now", re.I)


def cheap_verdict(head: str):
    """(stock, price, title) from string scanning alone.

    Returns the same stock value _parse_dom would, so a caller can use
    it to decide whether the expensive parse is worth running.
    """
    title = ""
    tm = _RE_CHEAP_TITLE.search(head)
    if tm:
        title = clean(tm.group(1))

    avail = ""
    i = head.find('id="availability"')
    if i != -1:
        avail = _RE_TAGS.sub(" ", head[i:i + 600]).lower()

    if ('id="outOfStock"' in head
            or any(p in avail for p in _OOS_PHRASES)
            or _OOS_BACK in head
            or _OOS_BACK.capitalize() in head):
        return "Out of stock", "", title

    pm = _RE_CHEAP_PRICE.search(head)
    price = pm.group(1) if pm else ""
    has_btn = any(b in head for b in _BTN_LITERALS)
    has_pre = (any(b in head for b in _PRE_LITERALS)
               or bool(_RE_PREORDER_TEXT.search(head)))

    if (has_btn or has_pre) and price:
        return ("Pre-order" if has_pre and not has_btn else "In stock"), price, title
    return "Unknown", "", title

# Optional secondary Discord webhook. Leave empty to disable. Posts
# the SAME stock-ping payload as the primary — useful for routing
# alerts to both a personal channel and a team channel.
#
# Do NOT commit a real webhook URL here. For deployments where you
# want a secondary channel, set the AMP_SECONDARY_WEBHOOK environment
# variable instead.
DISCORD_SECONDARY_WEBHOOK = os.environ.get("AMP_SECONDARY_WEBHOOK", "")

CHECK_INTERVAL_FALLBACK_SECONDS = 1.0

# Proxy cooldown / stats.
PROXY_MIN_CHECKS_BEFORE_COOLDOWN = 50
PROXY_BLOCK_RATE_COOLDOWN_THRESHOLD = 0.70
PROXY_ERROR_RATE_COOLDOWN_THRESHOLD = 0.50
# How long a blocked proxy sits out.
#
# Was 15 minutes, which was costing far more capacity than it saved.
# Measured on the live pool: 11 of 15 proxies were benched inside a
# single 15-minute window, so the bot was frequently rotating over only
# 4-8 usable IPs and blocking hit 93%.
#
# Amazon's blocks are demonstrably shorter than the bench was: the pool
# recovered from 93% blocked to 22% in about four minutes on its own. A
# 15-minute timeout therefore kept IPs sidelined long after Amazon had
# forgiven them. Five minutes still sheds a genuinely hot proxy but
# returns it while it is still useful.
PROXY_BLOCK_COOLDOWN_MINUTES = 5
PROXY_ERROR_COOLDOWN_MINUTES = 10

# Per-ASIN cursed detection — high HTTP fail-rate ASINs get a parallel
# race across multiple proxies on every scan to maximize the chance one
# slips past Amazon's WAF.
ASIN_FALLBACK_MIN_CHECKS = 30
ASIN_FALLBACK_FAIL_RATE = 0.55
ASIN_FALLBACK_RECOVER_RATE = 0.30
CURSED_PARALLEL_PROXIES = 3
CURSED_SCAN_INTERVAL = 0.5

# TLS impersonation profile.
# When PROFILE_ROTATION_ENABLED is False, use STATIC_IMPERSONATE_PROFILE
# for the whole session lifetime. When True, cycle through
# IMPERSONATE_PROFILES adaptively based on health.
PROFILE_ROTATION_ENABLED = False
STATIC_IMPERSONATE_PROFILE = "chrome146"

# Browser fingerprints the rotating/ISP path cycles through.
#
# chrome146 is NOT in here on purpose. On 2026-10-01 Amazon was
# challenging chrome146, chrome131 and firefox133 on IPs where every
# one of these got real pages first try. The block followed the
# fingerprint, not the address, which is why five fresh IPs on two
# unrelated networks were all captcha'd within the same minute.
# Each was validated to parse identically to the DOM parser.
# Amazon flags a fingerprint after ~20-30 minutes of heavy use, on every
# IP at once, and releases it 30 minutes to 2+ hours later. More
# profiles means each carries less load and there are always some off
# the bench. Left out because they were challenged on first use:
# edge99, firefox133, firefox135, chrome131, chrome99_android.
FP_PROFILES = ["chrome146", "chrome124", "chrome120", "chrome116",
               "edge101", "safari15_5", "safari17_0", "safari17_2_ios",
               "safari18_0", "safari_ios"]
FP_WINDOW = 20             # recent reads judged per profile
FP_BAD_RATIO = 0.5         # challenged on half of them -> bench it
FP_BENCH_BASE = 60 * 60          # first bench
FP_BENCH_MAX = 4 * 60 * 60       # cap after repeated offences
FP_FORGIVE_SECONDS = 4 * 60 * 60 # clean this long and strikes reset

ROTATION_FAIL_THRESHOLD = 0.35
ROTATION_COOLDOWN_SECONDS = 60
ROTATION_MIN_SAMPLES = 30
ROTATION_MAX_PROFILE_SECONDS = 1800
ROTATION_WINDOW_SECONDS = 120
ROTATION_CHECK_INTERVAL = 15

# Wishlist HTTP fan-out. A single GET of /hz/wishlist/ls/{id} returns
# price/stock/title for every item in the list. Wishlist URLs have much
# lighter WAF protection than /dp/ because they're designed to be shared
# publicly. Fan out across the proxy pool with cache-busting query
# params so different CloudFront edges return fresh stock state.
WISHLIST_HTTP_STAGGER_SECONDS = 0.075

# How long a wishlist item's last-seen data stays valid in the merged
# view. Amazon renders wishlist items in chunks, so any single fetch
# may return only a SUBSET of the list. Rather than replacing the
# whole snapshot per fetch (which would momentarily drop the missing
# items and force them back onto the heavily-WAF'd /dp/ path), we MERGE
# each fetch into a rolling view and keep an item as long as it was
# seen within this window. A genuinely-removed wishlist item ages out
# after the TTL and then falls back to /dp/, which is correct.
WISHLIST_MERGE_TTL_SECONDS = 90

# Wishlist PAGINATION. Amazon server-renders only the first ~10 items of
# a wishlist; the rest load via a "show more" endpoint
# (/hz/wishlist/slv/items?...&paginationToken=<lek>). The scanner walks
# that chain each cycle so ALL items are covered, not just the first
# page. WISHLIST_MAX_PAGES caps the walk (the token wraps and re-serves
# once exhausted, so we also stop as soon as a page adds no new ASINs).
# Each page gets a few proxy retries before we give up on it for the
# cycle — the merge+TTL keeps its last-known data alive meanwhile.
WISHLIST_MAX_PAGES = 8
WISHLIST_PAGE_RETRIES = 4
# Target time for one full-list crawl cycle; real cycles run longer due
# to per-page fetch latency (~1-3s for a 24-item / 3-page list), which
# is plenty fast for restock detection and far lighter on the proxies
# than the old 13-fetch/sec single-page firehose.
# The wishlist crawl is now a SAFETY NET, not the primary detector, so
# it no longer runs flat out. At 0.5s cycles it was spending most of
# the proxy pool's capacity refreshing all items in lockstep; that
# capacity is worth far more spent on per-product fetches, which is
# what actually decides how fast one item is noticed. It still fills
# the digest and covers products whose own fetch is failing.
# The crawl now serves COLD items only, and they are checked every
# COLD_SCAN_INTERVAL (90s). Running it twice a second meant parsing
# 5 pages ~180x more often than anything needed, and it was the
# second-largest consumer of the single core the hot items depend
# on. 15s keeps cold coverage comfortably inside 90s and keeps the
# crawl available as the fallback if /dp/ ever hard-blocks.
WISHLIST_CYCLE_SECONDS = 15.0
# Floor between crawl cycles. A cycle is ~1.5s of real fetching, so this
# floor is almost never the limiter; keep it small so the crawl runs
# genuinely back-to-back rather than idling between sweeps.
WISHLIST_CYCLE_MIN_SLEEP = 0.05

# BURST-CONFIRM: the instant a targeted, armed item first reads in stock
# at/below its target, the crawler drops into a short high-rate window so
# the confirming read lands in a fraction of a second instead of waiting
# out drop-time block storms. Only active while IN_STOCK_CONFIRM_SCANS > 1;
# at 1 the first read already fires and there is nothing to confirm.
WISHLIST_BURST_SECONDS = 3.0    # how long one candidate keeps the crawl hot
WISHLIST_BURST_SLEEP = 0.1      # inter-cycle gap while bursting

# The pagination tokens are chained (page N's URL comes from page N-1's
# response), so the FIRST crawl must walk sequentially. But the page
# URLs stay valid as long as the list's contents/order don't change, so
# subsequent cycles fetch every known page CONCURRENTLY (one proxy each)
# — cutting a full sweep from ~3s to ~1s. We re-walk sequentially every
# WISHLIST_REDISCOVER_SECONDS to refresh the chain, and immediately if a
# parallel cycle's coverage collapses (a sign the tokens went stale).
# How current a crawl reading must be for a product to trust it.
# Beyond this the product stops waiting on the crawl and fetches for
# itself, so no item can sit stale through repeated cycles. Sized a
# few crawl cycles wide so the private fetch is the exception.
# Must exceed WISHLIST_CYCLE_SECONDS or every cold item would find the
# crawl stale and fetch its own page, which is the cost this tier
# exists to avoid.
WISHLIST_FRESH_SECONDS = 45.0

# How often to re-walk the pagination chain sequentially.
#
# Measured in production: a parallel cycle is ~1.7s, a sequential re-walk
# is ~18s. At 60s this spent 18 of every 60 seconds crawling at a tenth
# of normal speed, a recurring blind spot roughly 30% of the time.
#
# Re-walking is only needed when the pagination tokens go stale, and
# that is already detected directly: if a parallel cycle's coverage
# collapses below half the known items, _wl_page_urls is cleared and the
# next cycle re-discovers immediately. So the timer is a backstop, not
# the mechanism, and it can be much lazier.
WISHLIST_REDISCOVER_SECONDS = 300

# CRAWL-BLIND BACKOFF.
#
# Some items render on the wishlist with a title but no price, seller or
# availability (the unreleased ones especially). The crawl can only ever
# report "Unknown" for them, the freshness gate correctly refuses to
# trust that, and so every one of them falls through to its own /dp/
# fetch on EVERY cycle.
#
# Measured on the live box: 16 of 44 tracked items were crawl-blind,
# driving ~10 req/s at /dp/ across 15 proxies, or one hit per IP every
# 1.3s forever. /dp/ is the most WAF-protected endpoint we touch, and at
# that rate Amazon blocks it: 2 of 3 sample fetches came back captcha.
# A blocked fetch then falls back to wishlist data up to
# WISHLIST_MERGE_TTL_SECONDS old, which is how a "sub-second" scan loop
# ends up minutes behind reality.
#
# So a crawl-blind item polls /dp/ on this slower interval instead. It
# loses nothing important: the wishlist scanner already calls the ping
# gate for every row it reads, and the instant Amazon renders a price on
# that row the item stops being crawl-blind and returns to full rate.
# Burst mode is checked first, so a flip to in-stock still drops to
# 100ms polling immediately.
DP_BACKOFF_SECONDS = 2.0

# A product whose last trustworthy reading is older than this is flagged
# in the heartbeat. Sized well above the crawl-blind backoff so a normal
# backed-off item does not trip it, but low enough that a genuinely
# neglected product shows up long before a drop is missed.
STALE_PRODUCT_SECONDS = 20.0

# HOT / COLD TIERS.
#
# The /dp/ budget is fixed (DP_MAX_PER_SECOND) and it was being split 45
# ways, so every product got a page read about once every 11 seconds no
# matter how likely it was to drop. That is backwards. Measured over a
# week: 16 of the 45 have been in stock CONTINUOUSLY, thousands of reads
# each, sitting above target, and cannot fire a ping at all. They were
# consuming a third of the budget to tell us nothing changed.
#
# So the watchlist is split. Hot items get hammered; cold items tick over
# just fast enough to catch a price drop. The total request rate does not
# go up (the rate limiter still caps it), it just stops being wasted:
# with 13 hot items the same budget checks each of them roughly every 4
# seconds instead of every 11.
#
# hot.txt holds the hot list, one ASIN per line. It is deliberately a
# file and not a rule about product names, so the tier is explicit and
# can be changed without touching code or restarting anything but the
# service.
HOT_LIST_FILE = "hot.txt"
HOT_SCAN_INTERVAL = 0.0

# Overlapping probes per HOT item.
#
# Amazon answers in 1.6s, so one request in flight per product caps
# that product at a ~1.9s refresh however everything else is tuned.
# Real restock windows are far shorter, so the only way to see them
# is to keep several staggered requests in flight for the SAME item.
#
# Per-item refresh is about 1.9s / HOT_PROBES:
#     1 probe  -> 1.9s      3 probes -> 0.63s
#     2 probes -> 0.95s     4 probes -> 0.48s
#
# Safe because _maybe_announce is synchronous and nothing awaits
# between the fired-latch check and the latch being set, so two
# probes landing together cannot both fire. Verified, not assumed.
#
# Costs scale linearly in requests and CPU, so raise it while
# watching '% blocked' and the process CPU, not on faith.
# Per-probe backoff after a failed read (block, captcha, timeout).
# Doubles per consecutive failure, resets on the first good read.
HOT_ERROR_BACKOFF_BASE = 0.5
HOT_ERROR_BACKOFF_MAX = 4.0
HOT_PROBES = int(os.environ.get("AMP_HOT_PROBES", "1"))        # hot: ask as fast as the limiter allows
COLD_SCAN_INTERVAL = 90.0      # cold: a standing listing, just watch price

# WHAT A PING IS ALLOWED TO FIRE ON.
#
# One rule: the price is at or under target AND we have seen a real
# Add-to-Cart / Buy-Now / Pre-order control on the product page at that
# price. Who is selling it does not enter into it.
#
# This replaces the Amazon-seller gate, which asked a question Amazon
# does not reliably answer. Probed directly, a 30th Celebration product
# page came back with the real title, a buy box and an add-to-cart
# button, and zero occurrences of "Sold by" anywhere in the HTML. Four
# of five held items never resolved a seller once in 30 hours, so the
# gate held them forever: 23 real drops, 146 minutes of buyable time,
# no pings.
#
# A cart button is better evidence, so a read carrying one fires on the
# first look (see _observe) instead of waiting out a second read.
#
# It is NOT a requirement, and measurement is why. Amazon withholds the
# buy box from these IPs on exactly the products that matter: fetched
# during a live B0H78BB9TY drop, the page came back HTTP 200 at 1.24MB,
# not a shell, with no add-to-cart control anywhere and a $289.95
# reseller price, while the same item was in stock at $89.99 in a
# browser. No "Sold by" either, which is the same withheld region.
#
# So requiring a button means requiring something Amazon often will not
# render to us, on the contested drops above all. As a requirement it
# costs up to BUY_CONFIRM_GRACE_SECONDS on those; as an accelerator it
# costs nothing and still speeds up every read that does carry one.
REQUIRE_BUY_CONTROL = False

# But confirmation must never become the new silence. The crawl sees an
# item at target from a wishlist row, which has no cart button to read,
# so the product page has to be fetched to confirm. If that fetch keeps
# failing (it is blocked 7-16% of the time and worst during a drop) the
# bot would sit on a real drop saying nothing, which is the exact bug
# just fixed wearing a different hat.
#
# So: prefer button-confirmed evidence, and if it cannot be had within
# this many seconds of the item first appearing at target, fire on the
# crawl evidence and say in the log which evidence was used. Missing a
# drop is the only unrecoverable error here.
BUY_CONFIRM_GRACE_SECONDS = 25.0

# ROTATING-GATEWAY POOL (second, optional proxy pool).
#
# A rotating provider is ONE endpoint that hands out a different exit IP
# on every request. That breaks two assumptions the pool code makes:
#
#   1. Rotation. We do not rotate; the gateway does. One entry IS the
#      whole pool, and reusing it is correct rather than a mistake.
#   2. Cooldown. evaluate_proxy_cooldown benches a proxy by host:port
#      after a run of blocks. Every rotated exit shares ONE host:port, so
#      a few blocked exits would bench the ENTIRE pool. Rotating entries
#      are therefore exempt: a block on one exit says nothing about the
#      next, which is the whole point of rotation.
#
# File format matches proxies.txt (host:port:user:pass). Absent or empty
# means nothing changes and the bot behaves exactly as it does today.
ROTATING_PROXY_FILE = "proxies_rotating.txt"

# Per-job pools (2026-10-05). A product page read costs ~290KB on the wire,
# an offer-list read ~25KB, and only some proxy plans are metered. Each job
# can have its own list in the same format; a missing or empty file means
# that job uses ROTATING_PROXY_FILE as before.
PAGE_PROXY_FILE = "proxies_pages.txt"     # product pages and ping confirms
OFFER_PROXY_FILE = "proxies_offers.txt"   # the offer list (aodparse.py)

# Staged rollout. Confirms first: lowest volume, highest value, and the
# cleanest place to read a block rate. Flip the monitor flag only once
# the confirm numbers look good.
ROTATING_FOR_CONFIRM = True
ROTATING_FOR_MONITOR = True

# CONCURRENCY CAP ON THE ROTATING GATEWAY.
#
# The plan is billed by THREADS, not requests: 100 concurrent
# connections. Every rotating request opens its own connection (that is
# what makes it rotate), and the bot runs 43 independent product loops
# plus a 5-page crawl, all firing at once. Unthrottled, that sails past
# 100, the gateway refuses the excess, and the bot records the refusals
# as blocks.
#
# Measured live on 2026-09-19: flipping monitoring to the gateway with
# no cap took the block rate from ~20% to ~90% and starved products out
# to 246s behind, while the gateway itself stayed perfectly healthy
# (8/8 on a sequential probe immediately after). The volume was never
# the problem; the burst shape was.
#
# Steady state actually needs ~6 req/s at ~2s each, so roughly 12-15
# connections. 60 leaves room for bursts and still sits well under the
# cap. Requests above it wait a moment instead of being refused.
ROTATING_MAX_CONCURRENT = 120

# Timeout for rotating-gateway requests.
#
# HTTP_TIMEOUT_SECONDS is 3, which suits a WARM connection on the static
# pool. Every rotating request opens a NEW connection, so it pays a TLS
# handshake and lands around 2.8s median, 5.5s p95. Against a 3s limit
# that timed out 18% of perfectly good fetches. This is not slowness to
# fix, it is the cost of a fresh exit IP, so the timeout has to allow
# for it.
ROTATING_TIMEOUT_SECONDS = 12

# HARD CEILING ON /dp/ REQUESTS PER SECOND.
#
# Degraded responses come back fast, so they make the scan loops spin
# faster, which produces more requests, which earns more degradation.
# Measured on 2026-09-21: /dp/ went from 3.0/s to 11.1/s purely from
# this feedback, with 95% of responses unusable, while peak concurrency
# stayed at 6-10 out of a 60 cap. The volume was self-inflicted.
#
# Concurrency limits do not stop this: a spiral of FAST failures never
# needs many simultaneous connections. Only a rate limit does.
#
# Healthy steady state was ~3/s, so 4/s leaves headroom without letting
# a bad patch accelerate into a worse one.
# THE SPIRAL BRAKE. Do not raise this because it looks idle.
#
# It was set to 100 on 2026-09-29 as "not binding", and the same day
# /dp/ ran away to 52 req/s at 89% blocked. A blocked request returns
# in ~85ms, so failures loop far faster than successes, and only a
# token bucket caps that: a semaphore limits requests IN FLIGHT, and
# a failed one is in flight for almost no time. Normal demand is
# ~17/s with 3 probes on 18 hot items; 25 leaves headroom and still
# stops a storm.
# 2026-09-29: 3 probes ran ~17 req/s and the gateway range was
# flagged 24 minutes later, then stayed 25-97% blocked all day.
# Every night at 3.6-6.4 req/s it held 0%. This gateway's
# sustainable rate against /dp/ is in that band, so the cap sits
# just above it. Faster needs more IP capacity, not a bigger number.
# 5 ISP IPs at the time of writing: 4/s is ~0.8 req/s per IP and ~0.16
# per IP+fingerprint pair. Raise this as IPs are added, not before.
# 2026-10-02: 16 ISP IPs (4 Canada, 12 USA; US pages parse identically,
# same stock, price, buy button and seller). 8/s is 0.5 per IP, a first
# step; 0.8 per IP (12.8) is the ceiling once a full hour stays clean.
# 2026-10-03: 3/s. The offer list (aodparse.py) now does most of the
# checking at 15KB a read; a product page read is ~115KB, and the proxy
# plan has ~1.1TB a month. 3/s of product pages is ~30GB/day unblocked.
# 5/s since half the pool is the proxyon gateway, which has no data cap:
# IPRoyal carries half of 5 x 115KB + 5 x 15KB, ~28GB/day unblocked.
# 2/s since 2026-10-26: proxyon answers 407 (plan/login), so product pages
# moved to the metered IPRoyal New York lines (proxies_pages.txt); a page
# read is ~290KB on the wire, so 2/s is ~50GB/day. Back up when proxyon is.
DP_MAX_PER_SECOND = 2.0

# THE OFFER LIST (aodparse.py). While this file exists in the working
# directory, hot items read Amazon's offer list instead of the product
# page. It is checked on every read: create it to switch, delete it to
# switch back, no restart either way. Without it the list runs in
# shadow at AOD_SHADOW_PER_SECOND: read and logged, never announced.
AOD_PRIMARY_FLAG = Path("aod_primary.on")
AOD_SHADOW_PER_SECOND = 8.0          # starting rate after a restart
# SELF-TUNING (2026-10-05). Every ping now comes from the offer list, so
# its rate is the ping speed. Each clean minute (< STEPUP % failed) adds
# 1/s up to MAX; a bad minute (> BACKOFF % failed) halves it, never below
# MIN, so a flag costs a minute instead of an hour. See _tune_aod_rate.
AOD_MAX_PER_SECOND = 10.0
# ALL-HOT TRIAL (owner, 2026-10-31): every watchlist item is hot, 51 items
# on the offer list instead of 21. Since the 3 Canadian lines went 407
# (2026-10-28 22:22, plan ended) Amazon answers ~65% of reads on IPRoyal
# with a 314-byte 503 that follows the request, not the line, so the
# old 3/s floor gave ~1 good read/s: one read per item every ~50s at 51
# items. The floor holds 8/s (0.67/s per line, under OFFER_PER_PROXY_MAX).
AOD_MIN_PER_SECOND = 8.0
AOD_STEPUP_FAIL_PCT = 10
AOD_BACKOFF_FAIL_PCT = 30
# Per-line health for the offer list (2026-10-26). See _note_offer_proxy.
OFFER_WINDOW = 10
OFFER_BENCH_FAILS = 6
OFFER_BENCH_SECONDS = 10 * 60
OFFER_PER_PROXY_MAX = 0.8        # offer-list reads/s per live line, at most
# While this file exists, the offer-list reader ANNOUNCES (through the
# same latch as the product page) instead of only logging. Checked per
# read: delete it to go back to logging only, no restart.
AOD_LIVE_FLAG = Path("aod_live.on")

# OFFER-LIST COOKIES (2026-10-31). Amazon answers most cookieless offer-list
# reads with its 314-byte 503 (~72% of reads that evening). Each line now
# keeps the cookies Amazon gave it (session-id, ubid-acbca, i18n-prefs,
# ak_bmsc...) and one fingerprint, like one visitor per IP. Interleaved
# probes on the same 12 lines (scratchpad probe_aodkeep.py and
# probe_jarrate.py), share of reads that were a real list:
#   fresh session, no cookies (before)     16-21%
#   kept connection, no cookies            13-20%
#   cookies, jar reused every 40s          35%
#   cookies, jar reused every 10s          71%
#   cookies, jar reused every 2.5s         95%  (a jar's first read fails)
# Fetch-style Sec-Fetch/XHR headers made it worse (22%). One jar per line
# at 8/s is a reuse every 1.5s; live, the list went from ~75% failed to 0%
# within a minute. A jar is dropped after OFFER_JAR_RESET_FAILS failed
# reads in a row or OFFER_JAR_MAX_AGE seconds. touch aod_cookies.off to go
# back to cookieless reads, no restart.
AOD_COOKIES_OFF_FLAG = Path("aod_cookies.off")
OFFER_JAR_RESET_FAILS = 8
OFFER_JAR_MAX_AGE = 30 * 60

# A page that is a real product page skeleton with the product data
# stripped out: correct <title>, but no title element, no availability,
# no price anywhere. Amazon serves these to IP ranges it distrusts. It
# is a soft block, not an ambiguous page, and must be treated as a
# failure so the item falls back to crawl data instead of hammering.
SHELL_PAGE_MAX_BYTES = 600 * 1024

# Stop the transfer once we have everything the parser reads. The
# deepest field measured is corePrice at 369KB and the title at
# 355KB; the remaining ~1MB is reviews and recommendations.
#
# This buys no latency (a 457KB read took the same 1.6s as 1.6MB,
# so the wait is Amazon's response time, not the download) but it
# cuts bytes 2.6x, which is both bandwidth and the decompress and
# scan cost on a 2-core box where the event loop is the ceiling.
#
# Deliberately ABOVE SHELL_PAGE_MAX_BYTES so is_shell_page's size
# guard still short-circuits real pages: a truncated page can never
# be mistaken for a shell. Shells are ~320KB and arrive whole.
FETCH_MAX_BYTES = 460 * 1024

# WHERE PRODUCT PAGES ARE READ FROM (2026-10-31). /dp/ answered 98% captcha
# on the IPRoyal lines for every fingerprint. /gp/aw/d/ serves the same
# desktop page to a desktop fingerprint: 20 of 20 clean across all ten
# profiles where /dp/ was 0 of 8, then 41 of 51 clean over every watchlist
# item at 2/s, with the same parser reading stock, price and seller inside
# FETCH_MAX_BYTES. Ping links stay /dp/ (product_url). The iOS profiles get
# the mobile layout there, where the seller does not parse, and a ping
# needs the seller, so they keep reading /dp/.
PAGE_READ_PATH = "/gp/aw/d/"
# Raw pages the parser could not classify. See _capture_unknown.
CAPTURE_DIR = Path("captures")

# Last product image seen per ASIN, so a ping whose own read came back
# without one still shows the product. See _fire_target_pings.
IMAGE_CACHE_FILE = Path("images.json")
CAPTURE_MIN_GAP_SECONDS = 20.0   # per ASIN
CAPTURE_KEEP = 300               # newest files kept on disk
_capture_last: Dict[str, float] = {}


def _unknown_reason(html: str) -> str:
    """Why a page is neither in stock nor out of stock, in one line."""
    btn_ids = sorted(set(re.findall(
        r'(?:id|name)="([^"]*(?:cart|buy|preorder|pre-order|checkout|atc)[^"]*)"',
        html, re.I)))[:8]
    prices = re.findall(r'\$[\d,]+\.\d{2}', html[:FETCH_MAX_BYTES])[:4]
    i = html.find('id="availability"')
    avail = ""
    if i >= 0:
        avail = " ".join(re.sub(r"<[^>]+>", " ", html[i:i + 700]).split())[:90]
    return (f"buttons={btn_ids} prices={prices} "
            f"outOfStock={'id=\"outOfStock\"' in html} avail={avail!r}")


def _capture_unknown(asin: str, html: str) -> Optional[str]:
    """Save the raw page, at most once per ASIN per CAPTURE_MIN_GAP_SECONDS.

    Returns the path written, or None when rate-limited or on error.
    Never raises: a diagnostics failure must not cost a read."""
    try:
        now = time.time()
        if now - _capture_last.get(asin, 0.0) < CAPTURE_MIN_GAP_SECONDS:
            return None
        _capture_last[asin] = now
        CAPTURE_DIR.mkdir(exist_ok=True)
        stamp = datetime.now().strftime("%Y%m%d-%H%M%S")
        path = CAPTURE_DIR / f"{asin}-{stamp}-unknown.html"
        path.write_text(html, encoding="utf-8", errors="replace")
        files = sorted(CAPTURE_DIR.glob("*.html"), key=lambda p: p.stat().st_mtime)
        for old in files[:-CAPTURE_KEEP]:
            try:
                old.unlink()
            except OSError:
                pass
        return str(path)
    except Exception:
        return None


# SELLER CACHE WARMING.
#
# The ping gate needs a confirmed Amazon seller, and resolving that at
# drop time is the worst moment to try: /dp/ is most degraded exactly
# when a drop is happening. Warming the cache in the quiet periods means
# the answer is already there when it matters.
#
# Sized to be invisible: one verification every few seconds, a handful
# per pass. That is background work and must never compete with a live
# drop for the /dp/ budget.
SELLER_WARM_INTERVAL = 20.0          # seconds between passes
SELLER_WARM_BATCH = 4                # verifications per pass
SELLER_WARM_SPACING = 3.0            # seconds between them
SELLER_WARM_REFRESH_SECONDS = 6 * 60 * 60   # re-check a known seller
# How often to emit the coverage log line (the crawl runs many cycles
# per second; we don't want a log line every cycle).
WISHLIST_CRAWL_LOG_SECONDS = 30

# Extracts the "show more" pagination URL from a wishlist page/fragment.
_SHOW_MORE_RE = re.compile(r'"showMoreUrl"\s*:\s*"([^"]+)"')


# Page furniture that must never be mistaken for a product name.
#
# On 2026-09-18 Amazon moved the wishlist product name into a title
# attribute and left "Quick View" as the anchor's visible text. The
# parser took the text, so 16,971 readings came back named "Quick View"
# and a ping went out to the server with that as the product. This set
# is the backstop: whatever the markup does next, a known UI string can
# never become a title.
_UI_CHROME_TITLES = {
    "quick view", "add to cart", "add to list", "see all buying options",
    "buy it again", "delete", "move", "share", "compare", "edit",
    "view listing", "shop now", "learn more", "sign in", "more options",
    "see options", "select options", "view", "buy now", "details",
}


def is_real_title(value: str) -> bool:
    """True when this looks like an actual product name."""
    v = (value or "").strip()
    if len(v) < 5:
        return False
    return v.lower().strip(" .") not in _UI_CHROME_TITLES


def extract_show_more_url(html: str) -> str:
    """Return the relative 'load more items' URL embedded in a wishlist
    page, or '' if this is the last page. Handles JSON-escaped and
    HTML-attribute-escaped forms."""
    m = _SHOW_MORE_RE.search(html)
    if not m:
        m = re.search(r'id="showMoreUrl"[^>]*value="([^"]+)"', html)
    if not m:
        return ""
    return (
        m.group(1)
        .replace("&amp;", "&")
        .replace("\\u0026", "&")
        .replace("\\/", "/")
    )

# ASYMMETRIC hysteresis. Flipping the confirmed stock state requires
# this many CONSECUTIVE consistent observations. The two directions
# use different thresholds ON PURPOSE:
#
#   IN_STOCK_CONFIRM_SCANS — small, so genuine restocks are caught
#     fast (an item with a price reads in-stock on nearly every probe).
#     1 since 2026-09-27: the first in-stock read fires. The second read
#     used to come from the instant /dp/ confirm (~0.7s), and a drop can
#     sell out inside that. A missed drop costs more than an occasional
#     ping on a row the product page would not have backed up.
#
#   OOS_CONFIRM_SCANS — large, because a FALSE out-of-stock is the
#     expensive mistake: it starts the restock clock and eventually
#     fires a bogus "back in stock" ping. Requiring many consecutive
#     OOS reads means a real OOS (every probe shows no price) confirms
#     quickly, while occasional parse noise (one bad probe among good
#     ones) never accumulates enough in a row to flip the state.
#
# An "unknown" observation neither advances nor resets the counters.
IN_STOCK_CONFIRM_SCANS = 1
OOS_CONFIRM_SCANS = 6

# ===================== NOTIFICATION MODEL =====================
# Two kinds of Discord messages:
#
#   1. DAILY DIGEST — one message every DIGEST_INTERVAL_SECONDS titled
#      "Amazon Stock Watchlist": every tracked item currently in stock
#      (sold by Amazon), with price/picture/link. NO @everyone.
#
#   2. TARGET ALERT — @everyone, fired ONLY when an item is confirmed
#      in stock, sold by Amazon, at/below its target_price. Governed
#      by a per-item armed/fired latch (see below) so items that just
#      SIT at target price (the greninja-box problem) ping exactly
#      once and then stay silent.
#
# THE LATCH. Each targeted item is "armed" or "fired":
#   - armed → ping when confirmed at/below target → becomes fired.
#   - fired → silent. Re-arms ONLY when the item durably leaves deal
#     territory:
#       * confirmed OOS for ≥ MIN_RESTOCK_OOS_SECONDS, then back, OR
#       * Amazon price rises above target * (1 + TARGET_REARM_MARGIN)
#         — the margin stops prices wobbling right at the target line
#         from re-arming and re-firing over and over.
#   - Additionally MIN_TARGET_REPING_SECONDS must have passed since
#     the item's last ping (hard per-item rate cap, belt & braces).
# The latch persists to the DB (products.alert_state) so restarts
# never replay pings for items already announced.
# OOS run needed before a comeback counts as a genuine restock.
#
# This was 1 HOUR, and it silently ate real drops. A item that pinged,
# sold out in ten minutes and came back forty minutes later produced NO
# ping: the OOS run was under the hour, so the latch never re-armed.
# Pokemon restocks arrive in waves minutes to hours apart, at the same
# MSRP, which is exactly the shape this rule rejected.
#
# Flapping is already handled upstream and does not need an hour on top:
# OOS_CONFIRM_SCANS requires 6 consecutive out-of-stock reads before the
# effective state flips at all. At crawl cadence that is several seconds
# of solid, agreed-upon OOS. Two minutes on top of that is a real
# sellout, not parse noise.
# ONE MINUTE. Was an hour, then five minutes, and both ate real drops.
#
# The rule is: in stock at target, ping. Definitively out of stock,
# re-arm. Back in stock, ping again. This is not a cooldown on that; it
# is part of what "definitively out of stock" means.
#
# Zero does not work, and it is measurable. OOS_CONFIRM_SCANS agreeing
# reads take about 4 seconds, and Amazon flickers a listing to
# "currently unavailable" for a few seconds during inventory updates, so
# at zero a flicker is indistinguishable from a sellout: replayed, 5
# second flickers produced 30 pings. A sellout that lasts a full minute
# is simply better proof than one that lasts four seconds.
#
# It costs nothing real. Every one of the 14 restocks missed on
# 2026-09-26 was 27 minutes or more behind the one before it, and the
# item was genuinely gone for most of that. Replayed at this value, all
# 14 still fire.
MIN_RESTOCK_OOS_SECONDS = 60

# SHORT-GAP RESTOCKS AT MOST HOURLY (owner, 2026-11-13). Amazon cycled its
# own Delta Reign stock all day: in ~5 min, out ~4 min. Every return passed
# the minute above, so the ETB pinged 64 times in a day and the Booster
# Bundle 34. A return after SHORT_RESTOCK_SECONDS or more sold out is a real
# restock and always pings (the 14 restocks missed on 2026-09-26 were all
# 27+ min apart). A return after a shorter gap pings only if the item has
# not pinged in SHORT_RESTOCK_REPING_SECONDS. Replayed on 2026-11-13: 128
# restock pings became 46, and 14:00-16:00 sent 4 Delta Reign pings where
# PokeWatch sent 4 (we had sent 17).
SHORT_RESTOCK_SECONDS = 20 * 60
SHORT_RESTOCK_REPING_SECONDS = 60 * 60

# Hard cap on how often ONE item may ping, whatever the reason. Restocks
# and price drops are allowed to skip the softer anti-nag timers because
# they are genuine news, but nothing skips this. It exists so that a
# single misclassification can never again spam 9000 people: on
# 2026-09-17 a buy-box handover between Amazon and a reseller was read as
# a restock and fired 14 pings in a day, five of them 14 minutes apart at
# an identical price.
# TWO MINUTES, down from twenty, then five, and the only timer left.
# Five held a real restock: B0H783FY5Z pinged 7:27:04 on 2026-10-02,
# sold out, came back 7:30:28 after a confirmed run, and the floor
# kept it until 7:32:30 while a competitor pinged at ~7:31.
#
# It is not here to shape pings. A real cycle cannot hit it: selling out
# needs 6 agreeing OOS reads and coming back needs a confirmed in-stock
# read, and the fastest genuine cycle observed is minutes. Every one of
# the 14 restocks missed on 2026-09-26 had a gap of 27 minutes or more.
#
# It is here so that a bug I have not thought of cannot post to 9000
# people without limit, which has happened once already. It caps an
# unknown failure at 30 pings an hour instead of unbounded. That is a
# cheap insurance premium on a channel that size.
ABSOLUTE_MIN_REPING_SECONDS = 2 * 60
TARGET_REARM_MARGIN = 0.05                 # price must exceed target by 5%
# ...and stay there this long, with no at-target read in between. See
# RE-ARM #2 in _should_alert.
TARGET_REARM_HOLD_SECONDS = 10 * 60

# ZERO. A per-item clock cannot tell news from noise, and this one was
# blocking real events: an item re-armed by a genuine price move was
# held for three hours purely because the clock said so. What decides
# whether something may ping again is the evidence (did it definitively
# sell out, is it at target now), never the hour.
MIN_TARGET_REPING_SECONDS = 0

# SAME-PRICE SUPPRESSION — the anti-nag rule.
#
# An item that permanently sits at/below target (common: a $39.95 item
# with a $40 target) used to re-ping every few hours forever. Amazon's
# listing flickers out of stock for an hour or more — sometimes real,
# sometimes just Amazon showing a temporary "unavailable" — the restock
# rule re-arms it, and it re-fires at the exact same price. The channel
# reads it as spam, because nothing actually changed.
#
# The only genuinely new things worth an @role are: the price DROPPED
# below what we last announced, or the item was truly gone long enough
# that its return is real news. So a re-ping at the SAME (or higher)
# price than the last announced one needs a quiet period; any real price
# drop bypasses it instantly.
#
# ONE HOUR, measured, not guessed. At 24h this rule was the single
# biggest cause of missed pings in the bot: on 2026-09-26 it announced
# all three 30th Celebration items within minutes of a competing bot,
# then held its tongue for the rest of the day while that bot posted 14
# more restocks of the same three at the same prices. Every one was
# suppressed here, and the log said so 6 times.
#
# Replaying that day's 14 alerts against this window:
#     24h -> 0 of 14      2h -> 9 of 14
#      3h -> 6 of 14      1h -> 13 of 14
# The 14th is 27 minutes after the one before it, which is inside the
# 20-minute absolute floor's territory and not worth chasing.
#
# ZERO, in the end. One hour was still an hour of silence over a real
# sellout and a real return, and the price being the same as last time
# is not a reason to hide a restock: the whole point is that it is buyable
# again NOW.
#
# The anti-nag job this rule was built for is done by the latch, which is
# evidence and not a clock. An item that never sells out stays "fired"
# and never reaches here, however long it sits at target. To speak again
# it has to definitively sell out first.
SAME_PRICE_REPING_SECONDS = 0
PRICE_DROP_EPSILON = 0.01                  # cents of noise = not a drop

DIGEST_INTERVAL_SECONDS = 24 * 60 * 60     # one digest per day
# Don't send an overdue digest until the scanners have had time to
# establish real stock state after boot — otherwise the first digest
# after a restart would claim nothing is in stock.
DIGEST_STARTUP_WARMUP_SECONDS = 180

# Amazon Associates affiliate tag appended to every product link the
# bot posts to Discord (stock-list buttons + target-alert buttons).
# Set to "" to disable. Amazon's `tag=` param credits this associate
# for any resulting purchase. Not a secret — it appears in every public
# link — so it lives in code rather than an env var.
AFFILIATE_TAG = "shaunms-20"


def with_affiliate_tag(url: str) -> str:
    """Append the Associates tag to a product URL (no-op if the tag is
    empty, the URL is blank, or it already carries a tag)."""
    if not AFFILIATE_TAG or not url or "tag=" in url:
        return url
    sep = "&" if "?" in url else "?"
    return f"{url}{sep}tag={AFFILIATE_TAG}"


# ===================== AMAZON-SELLER GATE =====================
# Pings only fire for stock that is SOLD BY AMAZON (Amazon.ca /
# Amazon.com retail). Third-party sellers holding the buy box —
# usually at scalper prices — count as "Amazon has no stock" for
# ping purposes: no ping, and when Amazon later takes the buy box
# back after a 1h+ absence, that's a restock ping.
#
# Seller resolution TTLs (seconds) — how long a cached seller
# classification stays fresh before we re-verify with a /dp/ fetch.
# Only matters when the wishlist HTML doesn't carry seller info;
# when it does, the cache refreshes on every scan for free.
#   amazon:      long TTL, Amazon rarely loses the buy box silently
#   third_party: shorter, so we notice Amazon retaking the box fast
#   unknown:     short retry window for undetermined pages
SELLER_CLASS_TTL = {
    "amazon": 600,
    "third_party": 120,
    # A cached "unknown" carries no information: it cannot open the ping
    # gate and it cannot close it. Holding one for 45s only meant we
    # REFUSED TO RETRY for 45s. /dp/ seller reads fail ~49% of the time,
    # so an in-stock item at target routinely waited 45s, 90s or 135s
    # before it could ping. That was the 2-3 minute lateness.
    #
    # Retrying costs little: _resolve_seller is only reached for items
    # that already look in stock WITH a parsed price, which is a handful
    # at a time, never the whole watchlist.
    "unknown": 3,
}

# Longest a decisive seller reading may be reused while a fresh one
# cannot be obtained. Sellers change rarely, and a stale "amazon" is a
# far better answer than "unknown", which stalls the ping entirely.
SELLER_STALE_FALLBACK_SECONDS = 6 * 60 * 60

# Amazon retail seller names. Matched case-insensitively after
# whitespace-normalization and trailing-dot strip. The regex covers
# amazon / amazon.ca / amazon.com / amazon.com.ca etc.; the set covers
# legal-entity spellings Amazon uses in merchant-info. Deliberately
# EXACT matching — a third-party store named "Amazonia Cards" must
# NOT classify as Amazon.
_AMAZON_SELLER_RE = re.compile(r"^amazon(\.[a-z]{2,3}){0,3}$")
_AMAZON_SELLER_KNOWN = {
    "amazon.com.ca ulc",
    "amazon.com services llc",
    "amazon.com services, inc",
    "amazon warehouse",
    "amazon resale",
    # Amazon.com selling on amazon.ca, as the offer list names it.
    "amazon us",
}


def seller_class(seller: str) -> str:
    """Classify a seller string: "amazon" | "third_party" | "unknown".
    Empty/whitespace → unknown (we never guess)."""
    s = re.sub(r"\s+", " ", (seller or "")).strip().lower().rstrip(".")
    if not s:
        return "unknown"
    if _AMAZON_SELLER_RE.match(s) or s in _AMAZON_SELLER_KNOWN:
        return "amazon"
    return "third_party"

# Keepalive interval — how often the background pinger hits amazon's
# robots.txt to keep an HTTP/2 (or HTTP/3) connection pre-established
# on the scan_session. curl_cffi pools connections per-session; an
# idle pool eventually times out at the TCP/QUIC layer, forcing a
# fresh TLS handshake on the next request. That handshake costs
# ~50-150ms on the critical path. A 30s keepalive ping keeps the
# connection warm enough that real scans always reuse it.
KEEPALIVE_INTERVAL_SECONDS = 30

# Periodic cookie reset cadence. Clears the scanning session's
# accumulated cookies so Amazon's WAF doesn't fingerprint us as a
# long-running session bouncing between IPs.
COOKIE_RESET_SECONDS = 600

# Periodic stats log cadence.
STATS_LOG_SECONDS = 30
# One heartbeat line per minute reporting real scan throughput, which
# replaced the per-proxy and per-ASIN stat dumps.
SCAN_RATE_LOG_SECONDS = 60

IMPERSONATE_PROFILES = [
    "safari260",
    "firefox147",
    "chrome145",
    "safari184",
    "chrome142",
    "firefox144",
    "chrome136",
    "safari180",
    "chrome133a",
    "safari170",
    "chrome131",
    "chrome124",
    "chrome120",
    "chrome146",
]

PRICE_SELECTOR_UNION = ", ".join([
    "#apex-pricetopay-accessibility-label",
    "#corePrice_feature_div .a-offscreen",
    "#corePriceDisplay_desktop_feature_div .a-offscreen",
    "#apex_desktop .a-offscreen",
    "#price_inside_buybox",
    ".reinventPricePriceToPayMargin .a-offscreen",
    "#tp_price_block_total_price_ww .a-offscreen",
    "#sns-base-price",
    "#newAccordionRow .a-offscreen",
    "#buyNewSection .a-offscreen",
    ".offer-price",
])


def clean(text):
    return re.sub(r"\s+", " ", text or "").strip()


def extract_price_number(price_text):
    if not price_text:
        return None
    match = re.search(r"[\d,.]+", price_text.replace(",", ""))
    if not match:
        return None
    try:
        return float(match.group())
    except ValueError:
        return None


# The buy box's offer listing id, straight out of the Buy Now / Add to
# Cart form. Amazon needs it (with the ASIN) to accept a Buy Now request,
# so the extension can skip reading the product page entirely when the
# ping already carries it. Regex, not BeautifulSoup: this runs on the
# hot path and the value only ever sits in a hidden input or a JSON blob.
#
# Extension only. It never goes near a Discord message.
OFFER_ID_PATTERNS = [
    re.compile(
        r"""name=["'](?:items\[0\.base\]\[offerListingId\]|offerListingID)["']"""
        r"""[^>]*value=["']([^"']+)""",
        re.I,
    ),
    re.compile(
        r"""value=["']([^"']+)["'][^>]*"""
        r"""name=["'](?:items\[0\.base\]\[offerListingId\]|offerListingID)["']""",
        re.I,
    ),
    re.compile(r"""["']offerListingI[dD]["']\s*:\s*["']([^"']+)["']""", re.I),
]


def _buy_box_form(html: str) -> str:
    """The <form> around the buy box (id="addToCart", else the one holding
    the Buy Now button). Sponsored carousels carry OTHER ASINs' offer ids
    in their own forms and ad URLs, so the id is only ever read from in
    here. "" when the page has no buy box at all."""
    at = -1
    for marker in ('id="addToCart"', "id='addToCart'",
                   'id="buy-now-button"', "id='buy-now-button'"):
        at = html.find(marker)
        if at >= 0:
            break
    if at < 0:
        return ""
    start = html.rfind("<form", 0, at)
    end = html.find("</form>", at)
    if start < 0 or end < 0:
        return ""
    return html[start:end]


def extract_offer_id(html: str) -> str:
    """The buy box offer listing id, or "" when the page has none.

    An out-of-stock page still renders an offerListingID input, empty, so
    every pattern demands a non-empty value.
    """
    if not html:
        return ""
    form = _buy_box_form(html)
    if not form:
        return ""
    for pattern in OFFER_ID_PATTERNS:
        match = pattern.search(form)
        if match:
            return match.group(1).strip()
    return ""


class RateLimiter:
    """Token bucket capping calls per second across all callers.

    Distinct from a semaphore: a semaphore bounds how many requests run
    AT ONCE, which does nothing about a flood of fast failures. This
    bounds how many start per second, which is the thing that actually
    stops a failure spiral.
    """

    def __init__(self, per_second: float):
        self.rate = max(0.1, float(per_second))
        # Starts EMPTY, not full. A full bucket would let 43 scan loops
        # all fire at once on startup, and would let a spiral burst
        # above the cap before pacing kicks in. The cost is one
        # 1/rate wait on the very first request.
        self._tokens = 0.0
        self._last = time.monotonic()
        self._lock = asyncio.Lock()
        self.waited = 0

    async def acquire(self) -> None:
        # The lock is held across the sleep on purpose: that is what
        # paces callers instead of letting them all wake together.
        async with self._lock:
            while True:
                now = time.monotonic()
                self._tokens = min(
                    self.rate, self._tokens + (now - self._last) * self.rate
                )
                self._last = now
                if self._tokens >= 1.0:
                    self._tokens -= 1.0
                    return
                self.waited += 1
                await asyncio.sleep((1.0 - self._tokens) / self.rate)


def is_shell_page(html: str) -> bool:
    """True for a product page with the product stripped out.

    Amazon serves these to IP ranges it distrusts: the right <title>,
    the page furniture, and none of the data. Measured through the
    rotating gateway, a shell is ~320KB against ~1.3MB for the real
    thing, and carries no productTitle, no availability block and no
    price string at all.

    Treated as a soft block rather than an ambiguous page, so the item
    falls back to crawl data instead of re-fetching forever.
    """
    if not html or len(html) > SHELL_PAGE_MAX_BYTES:
        return False
    if 'id="productTitle"' in html or 'id="availability"' in html:
        return False
    if 'id="outOfStock"' in html:
        return False        # a real, decisive out-of-stock page
    # A genuine page always prices itself somewhere.
    if _RE_ANY_PRICE.search(html):
        return False
    # Only call it a shell if it really is a product page shell.
    return "dp-container" in html or "buybox" in html


_RE_ANY_PRICE = re.compile(r"\$[0-9,]+\.[0-9]{2}")


def load_hot_asins() -> set:
    """Load the HOT tier: the ASINs worth spending the /dp/ budget on.

    One ASIN per line in hot.txt, blank lines and # comments ignored.
    Anything after the ASIN on a line (a name, a note) is ignored too, so
    the file can be readable.

    Missing file means every product is hot, which is the old behaviour.
    """
    path = PROXIES_FILE.parent / HOT_LIST_FILE
    out: set = set()
    if not path.exists():
        return out
    for line in path.read_text(encoding="utf-8", errors="ignore").splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        token = line.split()[0].upper()
        if len(token) == 10 and token.isalnum():
            out.add(token)
    return out


def load_rotating_proxies(name: str = ROTATING_PROXY_FILE) -> List[str]:
    """Load the optional rotating-gateway pool.

    Same line formats as load_proxies(). Returns [] when the file is
    missing or empty, which is the signal to behave exactly as before.
    Socks5 is accepted as-is, since rotating providers often offer both.
    """
    path = PROXIES_FILE.parent / name
    out: List[str] = []
    if not path.exists():
        return out
    for line in path.read_text(encoding="utf-8", errors="ignore").splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        if (line.startswith("http://") or line.startswith("https://")
                or line.startswith("socks")):
            out.append(line)
            continue
        parts = line.split(":")
        if len(parts) == 4:
            host, port, user, pw = parts
            out.append(f"http://{user}:{pw}@{host}:{port}")
        elif len(parts) == 2:
            out.append(f"http://{line}")
    return out


def load_proxies() -> List[Optional[str]]:
    """Load proxies from PROXIES_FILE, handling multiple line formats:

    1. Already URL-formatted: `http://user:pass@host:port` → used as-is
    2. IPRoyal / provider format: `host:port:user:pass` → converted to URL
    3. Plain `host:port` (no auth) → prefixed with http://
    4. `DIRECT` → None (uses local IP, NOT recommended)
    """
    proxies: List[Optional[str]] = []

    if PROXIES_FILE.exists():
        for line in PROXIES_FILE.read_text(encoding="utf-8", errors="ignore").splitlines():
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            if line.upper() == "DIRECT":
                proxies.append(None)
                continue
            if line.startswith("http://") or line.startswith("https://") or line.startswith("socks"):
                proxies.append(line)
                continue
            parts = line.split(":")
            if len(parts) == 4:
                host, port, user, password = parts
                proxies.append(f"http://{user}:{password}@{host}:{port}")
                continue
            if len(parts) == 2:
                proxies.append(f"http://{line}")
                continue
            proxies.append(line)

    if not proxies:
        proxies.append(None)

    return proxies


def proxy_label_from_url(proxy: Optional[str]) -> str:
    """Short display label for a proxy URL. For provider-style URLs
    where many proxies share the same host:port but differ by a
    session/residential ID embedded in the username (e.g. Webshare's
    "user-session-1234" or "userresidential-19912"), extract that
    trailing ID so each distinct proxy shows up separately in stats.

    Without this, a rotating-residential list where every entry shares
    one gateway host:port (but has thousands of unique IDs) would
    collapse into a SINGLE label — meaning a cooldown triggered by a
    handful of bad IPs would incorrectly blacklist the entire pool.
    The ID is matched positionally (last hyphen-segment of the
    username, right before the password) rather than requiring the
    literal word "session", so it works across naming conventions.
    """
    if not proxy:
        return "direct"
    label = proxy.split("@")[-1]
    m = re.search(r"-([A-Za-z0-9]+)(?=:[^@]*@)", proxy)
    if m:
        label = f"{label}/{m.group(1)}"
    return label


class HTTPAmazonChecker:
    def __init__(self, amazon_domain: str, semaphore: asyncio.Semaphore):
        self.amazon_domain = amazon_domain.rstrip("/")
        self.semaphore = semaphore
        # Caps /dp/ STARTS per second across every caller. The semaphore
        # above bounds how many run at once, which does nothing to stop a
        # flood of fast failures; only a rate limit does. See
        # DP_MAX_PER_SECOND.
        self.rate_limiter = RateLimiter(DP_MAX_PER_SECOND)

    def product_url(self, asin: str) -> str:
        return f"{self.amazon_domain}/dp/{asin}"

    def read_url(self, asin: str, profile: str = "") -> str:
        """Where a product page read is fetched from. See PAGE_READ_PATH."""
        if profile.endswith("_ios"):
            return self.product_url(asin)
        return f"{self.amazon_domain}{PAGE_READ_PATH}{asin}"

    def parse_html(self, asin: str, html: str, proxy_label: str) -> Dict[str, Any]:
        """Parse only the head of the page, which is where every field
        we read actually lives.

        Amazon ignores our Range header and returns ~1.5MB, but measured
        across 21 real product pages the deepest field we touch
        (corePrice) appears by 369KB and the title by 355KB. Building a
        BeautifulSoup DOM over the remaining ~1MB of reviews and
        recommendations was 63% of total request time on this 1 vCPU
        box, for nothing.

        PARSE_HTML_MAX_BYTES is set well past the observed worst case,
        and a missing title (present on every real product page) means
        the window was wrong, so we re-parse in full. That makes the
        truncation impossible to lose data to: worst case it costs one
        extra parse on a page shaped unlike anything we measured.
        """
        if len(html) > PARSE_HTML_MAX_BYTES:
            result = self._parse_dom(
                asin, html[:PARSE_HTML_MAX_BYTES], proxy_label)
            if result.get("title"):
                return result
            # Window missed the buy box (or this is not a product page).
            return self._parse_dom(asin, html, proxy_label)
        return self._parse_dom(asin, html, proxy_label)

    def _parse_dom(self, asin: str, html: str, proxy_label: str) -> Dict[str, Any]:
        """Parse an Amazon /dp/{asin} page into a result dict.

        DETECTION PHILOSOPHY (after the false-OOS bug): we only ever
        declare "Out of stock" on DEFINITIVE proof. Anything we're not
        sure about returns "Unknown", which the hysteresis layer treats
        as a non-observation. A false OOS is the costly mistake — it
        starts the restock clock and eventually fires a bogus ping — so
        we refuse to infer OOS from weak/ambiguous signals.

        IN STOCK (both required):
          - a REAL Add-to-Cart / Buy-Now / Pre-order button element
            (not a JS string — an actual form input/button), AND
          - a parseable price.

        OUT OF STOCK (definitive proof only — any one):
          - #outOfStock element present, OR
          - the #availability text explicitly says "currently
            unavailable" / "temporarily out of stock" / "out of stock",
            OR
          - the page says "we don't know when or if this item will be
            back in stock".
        NOTE: "See All Buying Options" links and "Consider these
        alternative items" are NOT treated as OOS — Amazon shows both
        on plenty of in-stock multi-seller pages. Treating them as OOS
        was the bug that made in-stock items flap.

        Everything else → "Unknown".

        Also extracts the buy-box SELLER (result["seller"]) from the
        structured merchant locations only — #merchant-info, the
        tabular buy box, the seller-profile link, and the new
        offer-display feature spans. Deliberately NO page-wide "sold
        by" regex: the "Other Sellers on Amazon" section would poison
        it with third-party names even when Amazon holds the buy box.
        """
        url = self.product_url(asin)
        soup = BeautifulSoup(html, SOUP_PARSER)

        title = ""
        title_el = soup.select_one("#productTitle")
        if title_el:
            title = clean(title_el.get_text(" "))

        # Product thumbnail for Discord embed.
        image_url = ""
        img_el = soup.select_one("#landingImage")
        if img_el:
            image_url = (
                img_el.get("data-old-hires")
                or img_el.get("src")
                or ""
            )
        if not image_url:
            m = re.search(
                r'"hiRes"\s*:\s*"(https://m\.media-amazon\.com/images/I/[^"]+)"',
                html,
            )
            if m:
                image_url = m.group(1)
        if not image_url:
            m = re.search(
                r'"large"\s*:\s*"(https://m\.media-amazon\.com/images/I/[^"]+)"',
                html,
            )
            if m:
                image_url = m.group(1)

        availability_text = ""
        avail_el = soup.select_one("#availability")
        if avail_el:
            availability_text = clean(avail_el.get_text(" ")).lower()

        price = ""
        for el in soup.select(PRICE_SELECTOR_UNION):
            candidate = clean(el.get_text(" "))
            if "$" in candidate:
                price = candidate
                break

        # ============ SELLER (buy-box merchant) ============
        # Structured locations only, in reliability order.
        seller = ""

        # 1. Tabular buy box — "Sold by" row (modern desktop layout).
        row = soup.select_one('[tabular-attribute-name="Sold by"]')
        if row:
            t = clean(row.get_text(" "))
            t = re.sub(r"^sold by:?\s*", "", t, flags=re.I)
            if t:
                seller = t

        # 2. New offer-display feature span.
        if not seller:
            el = soup.select_one(
                '[offer-display-feature-name="desktop-merchant-info"] '
                '.offer-display-feature-text-message'
            )
            if el:
                seller = clean(el.get_text(" "))

        # 3. Third-party seller profile link (only present for 3P).
        if not seller:
            el = soup.select_one("#sellerProfileTriggerId")
            if el:
                seller = clean(el.get_text(" "))

        # 4. Classic #merchant-info sentence. Handles:
        #    "Ships from and sold by Amazon.ca."        → Amazon.ca
        #    "Sold by Eternal Emporium and Fulfilled by Amazon." → 3P!
        if not seller:
            el = soup.select_one("#merchant-info")
            if el:
                t = clean(el.get_text(" "))
                # Boundary: " and fulfilled/ships...", or a sentence-
                # ending dot (dot followed by space or end). A bare
                # `\.` boundary would truncate "Amazon.ca" to "Amazon"
                # because the lazy capture stops at the internal dot.
                m = re.search(
                    r"sold by\s+(.+?)(?:\s+and\s+fulfilled|\s+and\s+ships|\.\s|\.$|$)",
                    t,
                    flags=re.I,
                )
                if m:
                    seller = m.group(1).strip()

        html_lower = html.lower()

        # ============ DEFINITIVE OOS PROOF ============
        definitive_oos = bool(
            soup.select_one("#outOfStock")
            or "currently unavailable" in availability_text
            or "temporarily out of stock" in availability_text
            or "out of stock" in availability_text
            or (
                "we don't know when or if this item will be back"
                in html_lower
            )
        )

        # ============ IN-STOCK BUTTON (real element, not JS) ============
        has_add_to_cart = bool(soup.select_one(
            '#add-to-cart-button, '
            'input[name="submit.add-to-cart"], '
            'input[name="submit.addToCart"]'
        ))
        has_buy_now = bool(soup.select_one(
            '#buy-now-button, '
            'input[name="submit.buy-now"], '
            'input[name="submit.buyNow"]'
        ))
        has_preorder = bool(
            soup.select_one(
                '#preorder-button, '
                '#placePreOrderButton, '
                'input[name="submit.preorder"], '
                'input[name="submit.preorder-update"], '
                'input[name="submit.pre-order"]'
            )
            or re.search(r"pre-?order now", html_lower)
        )
        has_buyable_button = has_add_to_cart or has_buy_now or has_preorder

        # ============ DECISION ============
        # Definitive OOS wins outright. Otherwise we need a real buy
        # button AND a price to call it in stock. Everything else is
        # Unknown — we do NOT guess OOS from the absence of a button.
        if definitive_oos:
            stock = "Out of stock"
            price = ""
        elif has_buyable_button and price:
            if has_preorder and not (has_add_to_cart or has_buy_now):
                stock = "Pre-order"
            else:
                stock = "In stock"
        else:
            stock = "Unknown"

        return {
            "asin": asin,
            "title": title,
            "price": price,
            "price_number": extract_price_number(price),
            "stock": stock,
            "url": url,
            "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "source": proxy_label,
            "image_url": image_url,
            "seller": seller,
            # For the extension's instant Buy Now. Product page only:
            # the wishlist crawl has nothing like it to read.
            "offer_id": extract_offer_id(html),
            # A REAL buy control was on the page, at a real price. This
            # is the strongest evidence the bot can get that the item is
            # actually purchasable right now, and it is what a ping is
            # allowed to fire on. Only the product page can set it: a
            # wishlist row has no cart button to look at.
            "buyable": bool(has_buyable_button and price),
        }

    async def fetch_product(
        self,
        session,
        asin: str,
        proxy: Optional[str],
        minimal_headers: bool = False,
    ) -> Dict[str, Any]:
        url = self.product_url(asin)
        proxy_label = proxy_label_from_url(proxy)

        if minimal_headers:
            # LESS IS MORE ON IPv6.
            #
            # curl_cffi already impersonates Chrome 146 and emits that
            # browser's own header set. Layering the hand-written block
            # below on top produces a combination no real Chrome sends.
            # On the static IPv4 pool Amazon tolerates it; through the
            # rotating IPv6 gateway, which starts from lower trust, it is
            # an instant block.
            #
            # Measured interleaved at load, so both arms saw identical
            # conditions:
            #     full header set     97% blocked
            #     full minus Range    95% blocked
            #     accept-language only 0% blocked
            # Every header added ALONE was also 0%, so it is the
            # combination that gives the game away, not any one header.
            headers = {"Accept-Language": "en-CA,en;q=0.9,en-US;q=0.8"}
        else:
            # Range header — we only need the first ~150KB of HTML: the
            # buy box (price, buttons, AND the Sold-by merchant info) all
            # live in that window. Amazon ignores it in practice (see
            # parse_html) but it costs nothing to ask.
            # Referer pretends user clicked through from search results,
            # which Amazon's WAF scrutinizes less than direct URL hits.
            headers = {
                "Accept-Language": "en-CA,en;q=0.9,en-US;q=0.8",
                "Cache-Control": "no-cache",
                "Referer": f"{self.amazon_domain}/s?k={asin}",
                "Sec-Fetch-Site": "same-origin",
                "Sec-Fetch-Mode": "navigate",
                "Sec-Fetch-User": "?1",
                "Sec-Fetch-Dest": "document",
                "Upgrade-Insecure-Requests": "1",
                "Range": "bytes=0-150000",
            }

        # Pace every /dp/ start, whatever the caller. This is the brake
        # on the failure spiral: degraded responses return fast, which
        # would otherwise let the scan loops accelerate into more of them.
        await self.rate_limiter.acquire()

        async with self.semaphore:
            try:
                r = await session.get(
                    self.read_url(asin, getattr(session, "fp_profile", "") or ""),
                    headers=headers,
                    proxy=proxy,
                    timeout=(ROTATING_TIMEOUT_SECONDS if minimal_headers
                             else HTTP_TIMEOUT_SECONDS),
                    allow_redirects=True,
                    stream=True,
                )

                if r.status_code >= 400:
                    try:
                        await r.aclose()
                    except Exception:
                        pass
                    return self.empty_result(asin, f"HTTP {r.status_code}", proxy_label)

                # Read only as far as the parser needs, then hang up.
                # See FETCH_MAX_BYTES.
                buf = bytearray()
                try:
                    async for chunk in r.aiter_content():
                        buf.extend(chunk)
                        if len(buf) >= FETCH_MAX_BYTES:
                            break
                finally:
                    try:
                        await r.aclose()
                    except Exception:
                        pass
                html = buf.decode("utf-8", "replace")

                head_lower = html[:CAPTCHA_SCAN_BYTES].lower()
                if "captcha" in head_lower or "robot check" in head_lower:
                    return self.empty_result(asin, "Blocked/Captcha", proxy_label)

                # A stripped page shell is a soft block, not an ambiguous
                # page. Reporting it as "Unknown" meant the item never
                # resolved and re-fetched forever, which is what drove
                # /dp/ from 3/s to 11/s. Naming it a block makes it an
                # error result, so the item falls back to crawl data and
                # stops hammering.
                if is_shell_page(html):
                    return self.empty_result(asin, "Blocked/Shell", proxy_label)

                # Decide cheaply whether this page could ping at all. A
                # page with no buy box, or a definitive out-of-stock,
                # cannot, so it does not deserve a 1-second DOM build.
                # Only a page that COULD ping gets the full parse, which
                # is also the only time we need seller, image and the
                # exact price.
                # REGEX FIRST. The DOM build was 445ms of CPU per page against
                # 6ms for the same six fields by regex, measured on this box,
                # and it agrees with the DOM on stock, price, buyable and
                # seller across every real page tested. That one call was the
                # entire throughput ceiling: one event loop, one core, ~4
                # in-stock reads a second.
                #
                # fast_parse returns None when the page is shaped unlike
                # anything measured, and only then does the DOM run.
                fast = fastparse.fast_parse(asin, html, proxy_label, url)
                if fast is not None:
                    if fast.get("stock") == "Unknown":
                        # Neither in stock nor out: keep the page so the next
                        # one of these can be read instead of guessed at.
                        _capture_unknown(asin, html)
                    return fast

                head = html[:PARSE_HTML_MAX_BYTES]
                stock, price, title = cheap_verdict(head)
                if stock in ("In stock", "Pre-order"):
                    # OFF THE EVENT LOOP. Measured at 1034ms on the live
                    # box, and asyncio runs everything on one thread, so
                    # calling it directly froze every other product for a
                    # full second. That showed up in the heartbeat as
                    # sudden stalls ("checked every 7.3s", 5 products
                    # over 20s behind) and it hit hardest during a drop,
                    # when several pages become pingable at once.
                    #
                    # lxml releases the GIL while it parses, and the
                    # interpreter switches threads during the rest, so
                    # the loop keeps serving other scans throughout.
                    return await asyncio.to_thread(
                        self.parse_html, asin, html, proxy_label
                    )

                return {
                    "asin": asin,
                    "title": title,
                    "price": price,
                    "price_number": extract_price_number(price),
                    "stock": stock,
                    "url": url,
                    "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                    "source": proxy_label,
                    "image_url": "",
                    "seller": "",
                    "offer_id": "",
                    # Only reached when cheap_verdict said this page is
                    # NOT in stock (in-stock pages go to the full parse
                    # above), so there is no buy control to claim. Stated
                    # explicitly because every result must carry the key:
                    # a missing one reads as None, and a shape that
                    # varies by path is how the next bug gets in.
                    "buyable": False,
                }

            except Exception as e:
                err = str(e).lower()
                if "timed out" in err or "timeout" in err:
                    tag = "Timeout"
                elif (
                    "could not resolve" in err
                    or "couldn't connect" in err
                    or "connection" in err
                ):
                    tag = "Connection error"
                else:
                    tag = "Network error"
                return self.empty_result(asin, tag, proxy_label)

    def empty_result(self, asin: str, stock: str, proxy_label: str) -> Dict[str, Any]:
        return {
            "asin": asin,
            "title": "",
            "price": "",
            "price_number": None,
            "stock": stock,
            "url": self.product_url(asin),
            "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "source": proxy_label,
            "image_url": "",
            "seller": "",
            "offer_id": "",
            "buyable": False,
        }

    async def check_product_single(
        self,
        session,
        asin: str,
        proxies: List[Optional[str]],
        is_proxy_available,
        proxy_index: int,
    ) -> Tuple[Dict[str, Any], List[Dict[str, Any]], int]:
        """Pick ONE live proxy via round-robin and fetch. On HTTP error
        or captcha, retry ONCE with the next live proxy. Returns the
        result, the raw results (for stats), and the new index to persist."""

        live = [
            (i, p) for i, p in enumerate(proxies)
            if is_proxy_available(proxy_label_from_url(p))
        ]
        if not live:
            return self.empty_result(asin, "All sources cooling down", "none"), [], proxy_index

        start = proxy_index % len(live)
        order = live[start:] + live[:start]

        raw: List[Dict[str, Any]] = []
        for orig_idx, proxy in order[:2]:
            r = await self.fetch_product(session, asin, proxy)
            raw.append(r)
            stock = (r.get("stock") or "").lower()
            bad = (
                "blocked" in stock
                or "captcha" in stock
                or "http 5" in stock
                or "http 4" in stock
                or "error" in stock
                or "timeout" in stock
            )
            if not bad:
                return r, raw, (orig_idx + 1) % len(proxies)

        return raw[-1], raw, (order[1][0] + 1) % len(proxies) if len(order) > 1 else proxy_index

    async def check_product_parallel(
        self,
        session,
        asin: str,
        proxies: List[Optional[str]],
        is_proxy_available,
        proxy_index: int,
        n_parallel: int = 3,
    ) -> Tuple[Dict[str, Any], List[Dict[str, Any]], int]:
        """For cursed ASINs: race N proxies in parallel. First useful
        response wins, the rest get cancelled."""

        live = [
            (i, p) for i, p in enumerate(proxies)
            if is_proxy_available(proxy_label_from_url(p))
        ]
        if not live:
            return self.empty_result(asin, "All sources cooling down", "none"), [], proxy_index

        start = proxy_index % len(live)
        rotated = live[start:] + live[:start]
        selected = rotated[: max(1, n_parallel)]

        raw: List[Dict[str, Any]] = []
        tasks = [
            asyncio.create_task(self.fetch_product(session, asin, proxy))
            for _, proxy in selected
        ]

        winner = None
        pending = set(tasks)
        try:
            while pending:
                done, pending = await asyncio.wait(
                    pending, return_when=asyncio.FIRST_COMPLETED
                )
                for task in done:
                    try:
                        r = task.result()
                    except Exception:
                        continue
                    raw.append(r)
                    stock = (r.get("stock") or "").lower()
                    bad = (
                        "blocked" in stock
                        or "captcha" in stock
                        or "http 5" in stock
                        or "http 4" in stock
                        or "error" in stock
                        or "timeout" in stock
                    )
                    if not bad and winner is None:
                        winner = r
                        for t in pending:
                            t.cancel()
                        pending = set()
                        break

            next_idx = (selected[-1][0] + 1) % len(proxies) if proxies else 0
            return winner or (raw[-1] if raw else self.empty_result(asin, "All failed", "none")), raw, next_idx
        finally:
            for t in tasks:
                if not t.done():
                    t.cancel()


class WishlistScanner:
    """Scrapes a public Amazon wishlist page to extract stock/price/title
    for every item in one HTTP request.

    Why this works where /dp/ and /gp/aod/ don't: public wishlist URLs
    are designed to be shared with non-customers, so Amazon's WAF is
    far more lenient on them. They serve the same product data for the
    items they contain, but without the per-ASIN content protection
    that blocks direct /dp/ scrapes.
    """

    def __init__(self, amazon_domain: str, wishlist_id: str):
        self.amazon_domain = amazon_domain.rstrip("/")
        self.wishlist_id = (wishlist_id or "").strip()

    def wishlist_url(self) -> str:
        # viewType=list is NOT cosmetic. In grid view Amazon renders each
        # item as an image tile whose only link text is "Quick View", with
        # the product name pushed into a title attribute. That is exactly
        # what put "Quick View" into a live ping. List view renders the
        # real product name as the link text, which is both what we want
        # to read and what the parser was originally written against.
        return (f"{self.amazon_domain}/hz/wishlist/ls/{self.wishlist_id}"
                f"?viewType=list")

    def parse_wishlist(self, html: str) -> Dict[str, Dict[str, Any]]:
        results: Dict[str, Dict[str, Any]] = {}
        if not html or len(html) < 1000:
            return results

        soup = BeautifulSoup(html, SOUP_PARSER)

        item_elements = (
            soup.select('li[data-itemtype="wl-list-item"]')
            or soup.select(".g-item-sortable")
            or soup.select("li[data-asin]")
            or soup.select(".a-list-item[data-itemId]")
        )

        if not item_elements:
            item_elements = soup.find_all(
                lambda t: (
                    t.name in ("li", "div")
                    and (t.get("data-asin") or t.get("data-itemId"))
                )
            )

        for el in item_elements:
            asin = (
                el.get("data-asin")
                or el.get("data-product-asin")
                or ""
            )
            if not asin:
                link = el.select_one('a[href*="/dp/"]')
                if link:
                    href = link.get("href", "")
                    m = re.search(r"/dp/([A-Z0-9]{10})", href)
                    if m:
                        asin = m.group(1)
            if not asin or len(asin) != 10:
                continue

            # Product thumbnail — wishlist HTML embeds a small image
            # per item. The CDN URL works directly in Discord embeds.
            image_url = ""
            img_el = el.select_one('img[src*="media-amazon.com/images/I/"]')
            if img_el:
                image_url = img_el.get("src", "") or img_el.get("data-src", "")

            # TITLE.
            #
            # Amazon changed this markup: the item anchor lost its
            # id="itemName_...", its visible text became "Quick View",
            # and the real product name moved into the title ATTRIBUTE.
            # The old code read get_text() first, so every item started
            # reporting "Quick View" as its name and pings went out
            # saying that. So: prefer the attribute, and never accept a
            # value that is known page furniture.
            title = ""
            for sel in (
                'a[id*="itemName"]',
                "h2 a",
                "a[title]",
                'a[href*="/dp/"]',
                ".a-link-normal[title]",
            ):
                for cand in el.select(sel):
                    for value in (clean(cand.get("title", "")),
                                  clean(cand.get_text(" "))):
                        if is_real_title(value):
                            title = value
                            break
                    if title:
                        break
                if title:
                    break

            price = ""
            for sel in (
                ".a-price .a-offscreen",
                "span[id*='itemPrice']",
                ".a-color-price",
                ".a-price-whole",
            ):
                price_el = el.select_one(sel)
                if price_el:
                    candidate = clean(price_el.get_text(" "))
                    if "$" in candidate:
                        price = candidate
                        break

            # DETECTION (definitive-proof-only, mirrors parse_html):
            #
            # On a public wishlist, a PRICE is the single most reliable,
            # most consistently-parseable signal that an item is
            # purchasable. If a price is present, the item is in stock
            # (or pre-order). We do NOT downgrade a priced item to OOS
            # just because a "See All Buying Options" link is also
            # present — Amazon shows that link on in-stock multi-seller
            # items all the time, and treating it as OOS was exactly
            # the bug that made in-stock items flap in/out.
            #
            # OUT OF STOCK requires DEFINITIVE proof: explicit
            # unavailable text, OR a complete absence of price combined
            # with a see-all-buying-options link (the buy box is gone).
            el_raw = str(el)
            el_html_lower = el_raw.lower()

            has_preorder = bool(
                el.select_one('input[name="submit.preorder"]')
                or el.select_one('input[name="submit.preorder-update"]')
                or el.select_one('input[name="submit.pre-order"]')
                or el.select_one('#preorder-button')
                or re.search(r"pre-?order now", el_html_lower)
                or 'data-action="preorder' in el_html_lower
            )
            has_see_all = bool(
                el.select_one(f'a[href*="/gp/offer-listing/{asin}"]')
                or el.select_one('a[title="See All Buying Options"]')
            )
            explicit_unavailable = (
                "currently unavailable" in el_html_lower
                or "temporarily out of stock" in el_html_lower
                or "out of stock" in el_html_lower
                or "no longer available" in el_html_lower
            )

            # SELLER — wishlist items carry a "Shipper / Seller" line
            # (e.g. "Shipper / Seller  Amazon.ca" for first-party vs
            # "Shipper / Seller  Eternal Emporium" for scalpers). The
            # regex is scoped to THIS item's HTML only, skips any tags
            # between the label and the value, and captures the first
            # text run. Falls back to a "Sold by X" pattern. Empty if
            # neither matches — the seller gate treats that as unknown
            # and verifies via a /dp/ fetch instead of guessing.
            seller = ""
            m = re.search(
                r"shipper\s*/?\s*seller\s*:?\s*(?:<[^>]+>\s*)*([^<]{1,80})",
                el_raw,
                flags=re.I,
            )
            if m:
                seller = clean(m.group(1))
            if not seller:
                m = re.search(
                    r"sold by\s*:?\s*(?:<[^>]+>\s*)*([^<]{1,80})",
                    el_raw,
                    flags=re.I,
                )
                if m:
                    seller = clean(m.group(1))

            if explicit_unavailable or (not price and has_see_all):
                # Definitive OOS: stated unavailable, or no price at all
                # and the buy box has been replaced by a see-all link.
                stock = "Out of stock"
                price = ""
            elif price:
                # Price present → purchasable → in stock (pre-order if a
                # pre-order affordance is present).
                stock = "Pre-order" if has_preorder else "In stock"
            else:
                # No price and no definitive OOS marker → can't tell.
                # Hysteresis treats Unknown as a non-observation.
                stock = "Unknown"

            results[asin] = {
                "asin": asin,
                "title": title,
                "price": price,
                "price_number": extract_price_number(price),
                "stock": stock,
                "url": f"{self.amazon_domain}/dp/{asin}",
                "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                "source": "wishlist",
                "image_url": image_url,
                "seller": seller,
                # No buy box on a wishlist row, so no offer id either.
                "offer_id": "",
                # A wishlist row has no Add-to-Cart control to inspect —
                # it says "In stock" on the strength of a price alone,
                # and the price it shows is not always the buy box. So
                # the crawl finds candidates; the product page confirms
                # them. Never claim buyability we did not see.
                "buyable": False,
            }

        return results


class MonitorWorker(QThread):
    log = Signal(str)
    product_updated = Signal(dict)
    status = Signal(str)
    # Fires ONCE per @everyone target-price ping (deduped via the
    # armed/fired latch in _maybe_announce). The dashboard counter
    # listens to THIS instead of counting from the per-scan
    # product_updated stream, which would count every flicker as a hit.
    hit_counted = Signal(str, float)

    def __init__(self, db):
        super().__init__()
        self.db = db
        self.running = False

        self.proxy_stats: Dict[str, Dict[str, int]] = {}
        self.proxy_cooldowns: Dict[str, datetime] = {}

        self.asin_stats: Dict[str, Dict[str, int]] = {}
        # ASINs flagged as cursed (high HTTP fail rate). Get the
        # parallel-race scan path instead of single-proxy.
        self.cursed_asins: set = set()

        # Per-ASIN dedup of unchanged DB writes / UI emits.
        self.last_results: Dict[str, Tuple[str, str, str]] = {}

        # Fire-and-forget background tasks — kept strong-referenced so
        # asyncio doesn't GC them mid-flight.
        self.background_tasks: set = set()

        # Round-robin proxy index per ASIN.
        self.proxy_indexes: Dict[str, int] = {}

        # Live curl_cffi scanning session, rotated by the profile
        # rotation loop. Scan tasks read this attribute on every
        # iteration so they auto pick up the new session after rotation.
        self.scan_session = None
        self._profile_index = 0

        # Wishlist scanner state.
        self.wishlist_scanner: Optional["WishlistScanner"] = None
        self.wishlist_results: Dict[str, Dict[str, Any]] = {}
        self.previous_wishlist_results: Dict[str, Dict[str, Any]] = {}
        # Rolling merged wishlist view: asin -> (result, monotonic_ts).
        # Each partial fetch updates the entries it saw; wishlist_results
        # is rebuilt from everything seen within WISHLIST_MERGE_TTL_SECONDS
        # so a chunked/partial fetch can't drop items back to /dp/.
        self._wishlist_seen: Dict[str, Tuple[Dict[str, Any], float]] = {}
        # Diagnostics for the paginated crawler (last completed cycle).
        self._last_crawl_pages: int = 0
        self._last_crawl_items: int = 0
        # Cached page-URL chain for parallel fetching, discovered by the
        # periodic sequential walk. Empty forces a fresh discovery.
        self._wl_page_urls: List[str] = []
        # Throughput counters, reset each heartbeat.
        self._scan_count: int = 0
        self._scan_from_crawl: int = 0
        self._scan_errors: int = 0
        # /dp/ fetch health for the heartbeat, reset each log window.
        self._dp_attempts: int = 0
        self._dp_blocked: int = 0
        # Monotonic stamp of the last TRUSTWORTHY reading per ASIN.
        # A fleet average hides starvation: 16 items can be minutes
        # behind while the mean still reads "1.2s" because the other 28
        # are fine. This is what the heartbeat reports on instead.
        self._last_good_scan: Dict[str, float] = {}
        # Smoothed gap between consecutive good readings, per ASIN. The
        # AGE of the last reading is not the refresh interval: sampled at
        # a random moment it averages half of it, which would report a
        # 1s loop as "0.5s" and a freshly restarted one as "0.0s". This
        # measures the interval itself.
        self._good_gap: Dict[str, float] = {}
        # Smoothed wishlist crawl cycle time in ms. This is the ceiling
        # on how late a ping can be for any item the crawl covers.
        self._crawl_cycle_ms: Optional[float] = None
        # ASINs with an instant /dp/ confirm in flight (dedupe).
        self._confirming: set = set()
        # Optional rotating-gateway pool, plus the labels that belong to
        # it so the cooldown can leave them alone.
        self.rotating_proxies: List[str] = []
        self._rotating_labels: set = set()
        # HOT tier (hot.txt). Empty set means "no tiering, everything is
        # hot", which is the behaviour from before hot.txt existed.
        self.hot_asins: set = set()
        # Fingerprint health and round-robin positions. See FP_PROFILES.
        self._fp_bench: Dict[str, float] = {}
        self._fp_hist: Dict[str, List[int]] = {}
        self._fp_rr = 0
        self._fp_strikes: Dict[str, int] = {}
        self._fp_last_bench: Dict[str, float] = {}
        self._rot_rr = 0
        # Concurrency cap on the gateway, created lazily because a
        # Semaphore must be bound to the running event loop.
        self._rotating_sem: Optional[asyncio.Semaphore] = None
        self._rot_inflight: int = 0
        self._rot_peak: int = 0
        self._rot_waited: int = 0
        # Burst-confirm deadline (monotonic). While now < this, the
        # wishlist crawler runs at WISHLIST_BURST_SLEEP cadence to race
        # the confirming read of a targeted item that just went in stock.
        self._wishlist_burst_until: float = 0.0

        # Shared refs set in run_async.
        # Optional Discord bot. It is an ADDITIONAL delivery target that
        # posts only to AMP_ALERT_CHANNEL_ID; the webhooks below keep
        # firing to their own destinations untouched either way. Stays
        # None without AMP_BOT_TOKEN.
        self.bot = None
        self.notifier: Optional["DiscordNotifier"] = None
        self.secondary_notifier: Optional["DiscordNotifier"] = (
            DiscordNotifier(DISCORD_SECONDARY_WEBHOOK)
            if DISCORD_SECONDARY_WEBHOOK
            else None
        )
        self.discord_session = None
        # WebSocket feed for the Chrome extension (ws_feed.py). None when
        # disabled or when the port could not be bound.
        self.alert_feed = None
        self.checker: Optional["HTTPAmazonChecker"] = None

        # Target-alert latch per ASIN: "armed" | "fired". Missing key
        # = armed (new items ping on their first confirmed target hit).
        # Persisted to products.alert_state — survives restarts, which
        # is what stops always-at-target items from re-pinging on boot.
        self.alert_state: Dict[str, str] = {}
        # Epoch of the last @everyone target ping per ASIN. Enforces
        # MIN_TARGET_REPING_SECONDS even across re-arms. Rehydrated
        # from products.last_pinged_at at startup.
        self.last_target_ping_at: Dict[str, float] = {}
        # Price we last ANNOUNCED per ASIN (ping or stock-list latch).
        # Drives SAME_PRICE_REPING_SECONDS: re-announcing the same price
        # is nagging, a lower price is real news. Rehydrated from
        # products.last_pinged_price at startup.
        self.last_pinged_price: Dict[str, float] = {}
        # ASINs whose target hit is being held by the re-ping cooldown
        # (used to log the suppression exactly once, not per scan).
        self._cooldown_logged: set = set()
        # ASINs whose repeat ping is held by same-price suppression
        # (logged once per hold, not per scan).
        self._same_price_logged: set = set()

        # STARTUP SWEEP GUARD. False until the boot stock-list message
        # has been sent. While False, NO target ping can fire — the
        # first sweep only records what's in stock. Items on that boot
        # list that sit at/below target get latched "fired" when the
        # list is sent, so they can't ping afterwards either. Only
        # genuinely NEW events after the sweep can ping.
        self._startup_sweep_done: bool = False
        # ASINs whose target hit was held during the sweep (log once).
        self._sweep_held_logged: set = set()

        # Latest seller-confirmed in-stock scan result per ASIN. The
        # stock-list builder reads this so it always has a live price/
        # title/image even for /dp/-scanned items whose DB row hasn't
        # been written yet.
        self.latest_result: Dict[str, dict] = {}

        # Hysteresis state machine. Each ASIN has:
        #   consec_in_stock[asin]  — consecutive "in_stock" observations
        #   consec_oos[asin]       — consecutive "oos" observations
        #   effective_state[asin]  — confirmed state: "in_stock" | "oos"
        #                            (None until enough scans agree)
        # An "Unknown" observation (parse failure, ambiguous page)
        # leaves counters unchanged — it's a non-event. In-stock flips
        # after IN_STOCK_CONFIRM_SCANS, OOS after OOS_CONFIRM_SCANS.
        self.consec_in_stock: Dict[str, int] = {}
        self.consec_oos: Dict[str, int] = {}
        # Why the latest reading was "oos": "out_of_stock" (a real
        # sellout) or "third_party" (the item is in stock, just not sold
        # by Amazon). Only the former makes a comeback a restock.
        self._oos_cause: Dict[str, str] = {}
        self._oos_was_real: Dict[str, bool] = {}
        # When an item that already pinged was first read above its target
        # zone with no at-target read since. See TARGET_REARM_HOLD_SECONDS.
        self._above_zone_since: Dict[str, float] = {}
        self._floor_logged: set = set()
        # (asin, seller_class) pairs already reported as gate-held, so a
        # held item says so once per state rather than every scan.
        self._gate_logged: set = set()
        # (asin, seller_class) pairs already reported as having skipped
        # the seller check on price, so it is said once, not every scan.
        self._price_override_logged: set = set()
        # When each ASIN was first seen at target without a confirmed
        # cart button, so the confirm grace period can expire.
        self._at_target_since: Dict[str, float] = {}
        self._unconfirmed_logged: set = set()
        self._warm_log_at: float = 0.0
        self.effective_state: Dict[str, Optional[str]] = {}

        # Per-ASIN epoch timestamp marking when the current confirmed-OOS
        # run began. Set when effective_state flips to "oos", cleared
        # when it flips back to "in_stock". The restock rule compares
        # (now - oos_since) against MIN_RESTOCK_OOS_SECONDS. Persisted
        # to products.oos_since so the 1-hour clock keeps ticking across
        # bot restarts.
        self.oos_since: Dict[str, float] = {}

        # ASINs whose sold-out state and clock were restored at startup.
        # A comeback for one of these is a real restock, so it may ping
        # during the startup sweep. See _restore_oos_clock.
        self._restored_oos: set = set()

        # Offer-list shadow: last at-target verdict per ASIN, and read
        # counts for the once-a-minute report. See aod_shadow_loop.
        self._aod_shadow: Dict[str, bool] = {}
        self._aod_stats: Dict[str, int] = {"ok": 0, "failed": 0}
        # Per-job pools and their round-robin positions. See PAGE_PROXY_FILE.
        self._page_pool: List[str] = []
        self._offer_pool: List[str] = []
        self._page_rr = 0
        self._offer_rr = 0
        # Offer-list line health. See _note_offer_proxy.
        self._offer_hist: Dict[str, List[int]] = {}
        self._offer_bench: Dict[str, float] = {}
        self._offer_jars: Dict[str, Dict[str, Any]] = {}
        self._jar_resets = 0

        # Last product image per ASIN, persisted. See IMAGE_CACHE_FILE.
        self._image_cache: Dict[str, str] = {}
        try:
            self._image_cache = dict(json.loads(
                IMAGE_CACHE_FILE.read_text(encoding="utf-8")))
        except Exception:
            self._image_cache = {}

        # Seller resolution cache: asin -> {"seller", "class", "ts"}.
        # class is "amazon" | "third_party" | "unknown". Refreshed for
        # free whenever a scan result carries seller info; otherwise a
        # throttled /dp/ verification fetch fills it in. In-memory only
        # — rebuilds within seconds of startup.
        self.seller_cache: Dict[str, Dict[str, Any]] = {}
        # ASINs with an in-flight seller verification fetch (dedup).
        self._verifying: set = set()
        # Proxy list snapshot for verification fetches (set in run_async).
        self.scan_proxies: List[Optional[str]] = []

        # Perf caches — avoid hammering SQLite from the hot paths.
        # (The wishlist processor used to call db.get_products() ~13x/sec
        # and every product loop hit db.get_setting twice per second.)
        self._enabled_products_cache: Dict[str, dict] = {}
        self._enabled_products_ts: float = 0.0
        self._interval_cache: Optional[float] = None
        self._interval_cache_ts: float = 0.0
        # Per-ASIN scan-log throttle: (last_logged_key, last_logged_at).
        self._scan_log_state: Dict[str, Tuple[tuple, float]] = {}

        # Rolling per-scan health events for adaptive profile rotation.
        self.health_events: list = []

    def stop(self):
        self.running = False

    def run(self):
        asyncio.run(self.run_async())

    # ------------------------------------------------------------------
    # Proxy / ASIN health
    # ------------------------------------------------------------------

    def update_proxy_stats(self, proxy_label: str, stock: str):
        if not proxy_label:
            proxy_label = "direct"

        if proxy_label not in self.proxy_stats:
            self.proxy_stats[proxy_label] = {
                "hits": 0, "blocks": 0, "errors": 0, "total": 0,
            }

        self.proxy_stats[proxy_label]["total"] += 1
        stock_lower = (stock or "").lower()

        if "blocked" in stock_lower or "captcha" in stock_lower:
            self.proxy_stats[proxy_label]["blocks"] += 1
        elif "http" in stock_lower or "error" in stock_lower:
            self.proxy_stats[proxy_label]["errors"] += 1
        else:
            self.proxy_stats[proxy_label]["hits"] += 1

    def _record_health(self, success: bool) -> None:
        now = time.monotonic()
        self.health_events.append((now, success))
        cutoff = now - ROTATION_WINDOW_SECONDS
        while self.health_events and self.health_events[0][0] < cutoff:
            self.health_events.pop(0)

    def _health_stats(self) -> Tuple[int, float]:
        if not self.health_events:
            return 0, 0.0
        total = len(self.health_events)
        fails = sum(1 for _, s in self.health_events if not s)
        return total, fails / total

    def _is_healthy_response(self, result: Dict[str, Any]) -> bool:
        if not (result.get("title") or result.get("price")):
            return False
        stock = (result.get("stock") or "").lower()
        bad_markers = (
            "timeout", "blocked", "captcha", "network error",
            "connection error",
        )
        if any(m in stock for m in bad_markers):
            return False
        if stock.startswith("http"):
            return False
        return True

    def _is_crawl_blind(self, asin: str) -> bool:
        """True when the crawl holds a row for this ASIN that says nothing
        about stock.

        Such an item can never satisfy the freshness gate, so it fetches
        its own /dp/ page every cycle and burns proxy budget on the one
        endpoint Amazon actually defends. See DP_BACKOFF_SECONDS.

        An ASIN the crawl has lost entirely is NOT crawl-blind: the crawl
        is not covering it at all, so it must keep fetching at full rate.
        """
        seen = self._wishlist_seen.get(asin)
        if seen is None:
            return False
        return (seen[0].get("stock") or "").strip() in ("", "Unknown")

    def _is_error_result(self, result: Dict[str, Any]) -> bool:
        """True when a scan produced no usable observation (block,
        captcha, timeout, transport error, cooling down). Used to decide
        whether to fall back to the last wishlist read. Deliberately
        does NOT treat a legitimate "Unknown" as an error: that is a
        real observation the hysteresis layer knows how to ignore."""
        stock = (result.get("stock") or "").lower()
        if not stock:
            return True
        bad_markers = (
            "timeout", "blocked", "captcha", "network error",
            "connection error", "all sources cooling down",
        )
        if any(m in stock for m in bad_markers):
            return True
        return stock.startswith("http")

    def is_proxy_available(self, proxy_label: str) -> bool:
        cooldown_until = self.proxy_cooldowns.get(proxy_label)
        if not cooldown_until:
            return True
        if cooldown_until <= datetime.now():
            self.proxy_cooldowns.pop(proxy_label, None)
            self.log.emit(f"{proxy_label} cooldown finished.")
            return True
        return False

    def evaluate_proxy_cooldown(self, proxy_label: str):
        if not proxy_label:
            proxy_label = "direct"
        if proxy_label == "direct":
            return
        # A rotating gateway is one host:port serving a different exit IP
        # per request. Benching it on a run of blocks would take the whole
        # pool offline for 15 minutes because of a handful of bad exits,
        # which is the opposite of what rotation is for.
        if proxy_label in self._rotating_labels:
            return

        stats = self.proxy_stats.get(proxy_label)
        if not stats:
            return

        total = stats.get("total", 0)
        blocks = stats.get("blocks", 0)
        errors = stats.get("errors", 0)
        hits = stats.get("hits", 0)

        if total < PROXY_MIN_CHECKS_BEFORE_COOLDOWN:
            return

        block_rate = blocks / total if total else 0
        error_rate = errors / total if total else 0
        now = datetime.now()

        if block_rate >= PROXY_BLOCK_RATE_COOLDOWN_THRESHOLD:
            self.proxy_cooldowns[proxy_label] = (
                now + timedelta(minutes=PROXY_BLOCK_COOLDOWN_MINUTES)
            )
            self.log.emit(
                f"{proxy_label} cooled down for {PROXY_BLOCK_COOLDOWN_MINUTES} minutes "
                f"(block rate {round(block_rate * 100, 1)}%, sample {total})."
            )
            self.proxy_stats[proxy_label] = {
                "hits": 0, "blocks": 0, "errors": 0, "total": 0,
            }
            return

        if error_rate >= 0.75 and hits < errors:
            self.proxy_cooldowns[proxy_label] = (
                now + timedelta(minutes=PROXY_ERROR_COOLDOWN_MINUTES)
            )
            self.log.emit(
                f"{proxy_label} cooled down for {PROXY_ERROR_COOLDOWN_MINUTES} minutes "
                f"(error rate {round(error_rate * 100, 1)}%, sample {total})."
            )
            self.proxy_stats[proxy_label] = {
                "hits": 0, "blocks": 0, "errors": 0, "total": 0,
            }

    def log_proxy_stats(self):
        if not self.proxy_stats:
            return
        now = datetime.now()
        self.log.emit("===== PROXY STATS =====")
        for proxy, stats in sorted(self.proxy_stats.items()):
            total = stats["total"]
            block_rate = round((stats["blocks"] / total) * 100, 1) if total else 0
            error_rate = round((stats["errors"] / total) * 100, 1) if total else 0
            cooldown_text = ""
            cooldown_until = self.proxy_cooldowns.get(proxy)
            if cooldown_until and cooldown_until > now:
                remaining = int((cooldown_until - now).total_seconds())
                cooldown_text = f" | COOLDOWN: {remaining}s left"
            self.log.emit(
                f"{proxy} | Hits: {stats['hits']} | Blocks: {stats['blocks']} | "
                f"Errors: {stats['errors']} | Block Rate: {block_rate}% | "
                f"Error Rate: {error_rate}%{cooldown_text}"
            )

    def update_asin_stats(self, asin: str, raw_results: List[Dict[str, Any]]):
        if asin not in self.asin_stats:
            self.asin_stats[asin] = {"total": 0, "errors": 0, "good": 0}
        for r in raw_results:
            stock = r.get("stock", "").lower()
            self.asin_stats[asin]["total"] += 1
            if "http 5" in stock:
                self.asin_stats[asin]["errors"] += 1
            elif r.get("title") or r.get("price"):
                self.asin_stats[asin]["good"] += 1

    def evaluate_asin_cursed(self, asin: str):
        """Flag ASINs with high HTTP fail rate as cursed → parallel scan path."""
        # HOT items are never cursed. Racing 3 proxies costs 3 tokens from
        # the shared /dp/ limiter per read; on 2026-10-02 seven cursed hot
        # items held useful reads to 4/s under an 8/s cap, and the flag
        # (fail rate since start) would not clear for an hour. Hot probes
        # have their own error backoff.
        if asin in self.hot_asins:
            if asin in self.cursed_asins:
                self.cursed_asins.discard(asin)
                self.log.emit(f"ASIN {asin} un-cursed: hot items read one proxy at a time.")
            return
        stats = self.asin_stats.get(asin)
        if not stats:
            return
        total = stats["total"]
        good = stats["good"]
        if total < ASIN_FALLBACK_MIN_CHECKS:
            return
        fail_rate = 1 - (good / total) if total else 0
        if fail_rate >= ASIN_FALLBACK_FAIL_RATE and asin not in self.cursed_asins:
            self.cursed_asins.add(asin)
            self.log.emit(
                f"ASIN {asin} flagged as CURSED "
                f"(fail rate {round(fail_rate * 100, 1)}%, {total} checks) "
                f"→ parallel x{CURSED_PARALLEL_PROXIES} per scan."
            )
        elif fail_rate < ASIN_FALLBACK_RECOVER_RATE and asin in self.cursed_asins:
            self.cursed_asins.discard(asin)
            self.log.emit(
                f"ASIN {asin} recovered "
                f"(fail rate improved to {round(fail_rate * 100, 1)}%)."
            )

    def log_asin_stats(self):
        if not self.asin_stats:
            return
        self.log.emit("===== ASIN STATS =====")
        for asin, stats in sorted(self.asin_stats.items()):
            total = stats["total"]
            good = stats["good"]
            errors = stats["errors"]
            error_rate = round((errors / total) * 100, 1) if total else 0
            fail_rate = round((1 - good / total) * 100, 1) if total else 0
            flag = f" [CURSED — parallel x{CURSED_PARALLEL_PROXIES}]" if asin in self.cursed_asins else ""
            self.log.emit(
                f"{asin} | Total: {total} | Good: {good} | Errors: {errors} | "
                f"Error Rate: {error_rate}% | Fail Rate: {fail_rate}%{flag}"
            )

    # ------------------------------------------------------------------
    # Settings / pings
    # ------------------------------------------------------------------

    def _read_interval(self) -> float:
        """Check interval from settings, cached for 10s — this is
        called by every product loop on every iteration, and hitting
        SQLite dozens of times per second for a value that changes
        maybe once a session is wasted I/O."""
        now = time.monotonic()
        if (
            self._interval_cache is not None
            and now - self._interval_cache_ts < 10
        ):
            return self._interval_cache
        try:
            raw = self.db.get_setting("check_interval") or str(CHECK_INTERVAL_FALLBACK_SECONDS)
            val = max(0.1, float(raw))
        except (ValueError, TypeError):
            val = CHECK_INTERVAL_FALLBACK_SECONDS
        self._interval_cache = val
        self._interval_cache_ts = now
        return val

    def _enabled_products(self) -> Dict[str, dict]:
        """Enabled-products snapshot keyed by ASIN, cached for 5s.
        The wishlist processor consults this on every probe (~13x/sec);
        a fresh SQLite query each time was the app's biggest hidden
        I/O cost. UI toggles take effect within 5s — fine."""
        now = time.monotonic()
        if now - self._enabled_products_ts > 5:
            self._enabled_products_cache = {
                p["asin"]: p
                for p in self.db.get_products()
                if int(p.get("enabled", 1)) == 1
            }
            self._enabled_products_ts = now
        return self._enabled_products_cache

    def _spawn_send(self, coro_factory, label: str) -> None:
        """Schedule a Discord send as a background task. coro_factory
        is a zero-arg callable returning the awaitable (so we can build
        one per webhook). Strong-ref the task in self.background_tasks
        so asyncio cannot GC it mid-flight."""

        async def _send():
            try:
                ok, msg = await coro_factory()
                self.log.emit(msg)
            except Exception as e:
                self.log.emit(f"Discord {label} error: {e}")

        task = asyncio.create_task(_send())
        self.background_tasks.add(task)
        task.add_done_callback(self.background_tasks.discard)

    def _fire_target_pings(
        self,
        *,
        product: dict,
        result: dict,
        reason: str,
    ) -> None:
        """Send the @everyone target alert to primary + optional
        secondary webhooks. The target price itself is never included
        in the message."""
        asin = product["asin"]

        image_url = result.get("image_url") or self._image_cache.get(asin, "")
        if image_url and not result.get("image_url"):
            self.log.emit(f"🖼️ {asin}: ping read had no image, using the saved one.")

        # Extension feed first: it is a local socket write, so it lands
        # ahead of the Discord round trips. Plain listing URL, no
        # affiliate tag; tags belong to the Discord pings only.
        if self.alert_feed is not None:
            feed_kwargs = {
                "asin": asin,
                "title": result.get("title", ""),
                "price": result.get("price", ""),
                "reason": reason,
                "url": result.get("url", ""),
                "image_url": image_url,
                # Lets the extension send Buy Now without reading the
                # product page first. Extension feed only: the Discord
                # kwargs below deliberately do not carry it.
                "offer_id": result.get("offer_id", "") or "",
            }

            async def _feed_send():
                n = await self.alert_feed.send_ping(**feed_kwargs)
                return True, f"🔌 Extension feed ping sent to {n} client(s)."

            self._spawn_send(_feed_send, "extension feed")

        if self.discord_session is None:
            return
        # Seller for the embed — from this scan if it carried one,
        # else the cache (pings only fire seller-confirmed, so one of
        # these is always the Amazon entity name).
        seller = clean(result.get("seller") or "") or (
            (self.seller_cache.get(asin) or {}).get("seller", "")
        )
        kwargs = {
            "title": result.get("title", ""),
            "asin": asin,
            "price": result.get("price", ""),
            "reason": reason,
            "url": with_affiliate_tag(result.get("url", "")),
            "image_url": image_url,
            "seller": seller,
        }
        for n in (self.notifier, self.secondary_notifier, self.bot):
            if n is None:
                continue
            self._spawn_send(
                lambda n=n: n.send_target_alert(self.discord_session, **kwargs),
                "target alert",
            )

    def _set_alert_state(self, asin: str, state: str) -> None:
        """Flip the armed/fired latch and persist it. Logs transitions."""
        prev = self.alert_state.get(asin, "armed")
        if prev == state:
            return
        self.alert_state[asin] = state
        try:
            self.db.save_alert_state(asin, state)
        except Exception as e:
            self.log.emit(f"DB save_alert_state error: {e}")
        self.log.emit(f"🔫 {asin} alert latch: {prev} → {state}")

    def _categorize(self, asin: str, result: dict,
                    target: float = 0.0) -> str:
        """Categorize a scan result into the state-machine observation:

            "in_stock" — definitively in stock, and either sold by
                         Amazon or priced at/below `target`
            "oos"      — definitively out of stock, OR in stock but
                         held by a third-party seller. From the ping
                         perspective these are the same thing: Amazon
                         has no stock. When Amazon later takes the buy
                         box back after 1h+, that's a restock ping.
            "unknown"  — ambiguous stock, network error, OR seller
                         undetermined. The hysteresis layer ignores
                         these — we never guess in either direction.

        Seller resolution order: the scan result's own seller field
        (wishlist "Shipper / Seller" line or /dp/ merchant info) →
        fresh cache entry → throttled /dp/ verification fetch (result
        lands in the cache for the next scan to use).
        """
        stock_text = (result.get("stock") or "").lower()
        if not stock_text:
            return "unknown"
        # Errors / proxy issues — neither signal.
        for bad in (
            "blocked", "captcha", "timeout", "network error",
            "connection error", "all sources cooling down",
        ):
            if bad in stock_text:
                return "unknown"
        if stock_text.startswith("http"):
            return "unknown"
        # Definitive OOS.
        if "out of stock" in stock_text:
            self._oos_cause[asin] = "out_of_stock"
            return "oos"
        # In-stock variants require a real parsed price; without one
        # we can't trust the signal and shouldn't risk a wrong ping.
        if result.get("price_number") is None:
            return "unknown"
        if not (
            "in stock" in stock_text
            or "likely" in stock_text
            or "pre-order" in stock_text
        ):
            return "unknown"

        # In stock. AT TARGET + A REAL BUY CONTROL + AMAZON = PING.
        #
        # AMAZON ONLY (owner, 2026-12-01): Amazon.ca or Amazon US, never a
        # third-party seller, at any price. A reseller at target reads as
        # "Amazon has none", the same as a reseller above target below, so a
        # handover back to Amazon is not taken for a sellout and restock.
        # No seller known yet stays "unknown" while _resolve_seller fetches
        # it. See REQUIRE_BUY_CONTROL for the cart button.
        if target and result["price_number"] <= target:
            sclass = self._resolve_seller(asin, result)
            if sclass == "third_party":
                self._at_target_since.pop(asin, None)
                self._oos_cause[asin] = "third_party"
                return "oos"
            if sclass != "amazon":
                return "unknown"
            if not REQUIRE_BUY_CONTROL or result.get("buyable"):
                self._at_target_since.pop(asin, None)
                return "in_stock"

            # At target, but this read cannot see a cart button — it came
            # from a wishlist row. Go and look at the product page.
            first = self._at_target_since.setdefault(asin, time.monotonic())
            waited = time.monotonic() - first
            if waited < BUY_CONFIRM_GRACE_SECONDS:
                self._request_instant_confirm(asin)
                return "unknown"

            # Grace expired and no product page would confirm it. Fire on
            # the crawl evidence rather than sit on a real drop, and be
            # explicit that this one is unconfirmed.
            if asin not in self._unconfirmed_logged:
                self._unconfirmed_logged.add(asin)
                self.log.emit(
                    f"⚠️ {asin} at {result.get('price')} has been at target "
                    f"for {waited:.0f}s and the product page will not "
                    f"confirm a cart button. Announcing on the crawl read "
                    f"instead of holding it."
                )
            return "in_stock"

        self._at_target_since.pop(asin, None)

        # Above target, or no target at all. Nothing here can ping (the
        # price check in _should_alert refuses it), so this only feeds
        # stock state and the digest. Seller still informs THAT: an item
        # only a reseller has is, for restock purposes, one Amazon does
        # not have.
        sclass = self._resolve_seller(asin, result)
        if sclass == "amazon":
            return "in_stock"
        if sclass == "third_party":
            # The item IS in stock, just not sold by Amazon. For ping
            # purposes that is "Amazon has none", but it is NOT the same
            # event as a real sellout, and conflating them caused real
            # spam: B0H2JVZYZZ bounced between Amazon.ca and Rarewaves-CA
            # every ~10 minutes, and each handover back to Amazon looked
            # like a restock and fired a ping. 14 pings in one day.
            self._oos_cause[asin] = "third_party"
            return "oos"
        return "unknown"

    def _resolve_seller(self, asin: str, result: dict) -> str:
        """Resolve the seller class for this scan: "amazon" |
        "third_party" | "unknown".

        Priority: seller string in the scan result itself (free, most
        current) → fresh cache entry → spawn a throttled /dp/
        verification fetch and return "unknown" for now (the cache
        fills in for subsequent scans, which arrive every ~75ms on
        wishlist items)."""
        seller = clean(result.get("seller") or "")
        if seller:
            cls = seller_class(seller)
            prev = (self.seller_cache.get(asin) or {}).get("class")
            self.seller_cache[asin] = {
                "seller": seller, "class": cls, "ts": time.time(),
            }
            if cls != prev:
                self.log.emit(f"🏷️ {asin} seller: {seller} [{cls}]")
            return cls

        entry = self.seller_cache.get(asin)
        if entry:
            age = time.time() - entry["ts"]
            if age <= SELLER_CLASS_TTL.get(entry["class"], 45):
                return entry["class"]

            # STALE BUT DECISIVE. Re-verify in the background and answer
            # with what we already know rather than stalling.
            #
            # Returning "unknown" here closes the ping gate completely:
            # _categorize maps it to "unknown", the hysteresis counters
            # do not advance, and the item sits in stock and unpingable
            # until a /dp/ read succeeds. Those reads fail ~49% of the
            # time and fail WORST during a drop, which is precisely when
            # the ping matters. A seller almost never changes between
            # one scan and the next, so last-known is the better guess.
            if (
                entry["class"] in ("amazon", "third_party")
                and age <= SELLER_STALE_FALLBACK_SECONDS
            ):
                self._request_seller_verification(asin)
                return entry["class"]

        # No usable info — verify in the background, stay unknown now.
        self._request_seller_verification(asin)
        return "unknown"

    def _request_seller_verification(self, asin: str) -> None:
        """Spawn a background /dp/ fetch to determine the buy-box
        seller. Deduped via self._verifying; throttled by the cache
        TTLs in _resolve_seller (this is only reached when the cache
        is empty or stale)."""
        if self.checker is None or self.scan_session is None:
            return
        if asin in self._verifying:
            return
        self._verifying.add(asin)
        try:
            task = asyncio.create_task(self._verify_seller(asin))
        except RuntimeError:
            # No running event loop (unit tests) — skip.
            self._verifying.discard(asin)
            return
        self.background_tasks.add(task)
        task.add_done_callback(self.background_tasks.discard)

    def _request_instant_confirm(self, asin: str) -> None:
        """Fire the confirming read NOW instead of waiting for the next
        crawl cycle. Deduped: one in flight per ASIN."""
        if self.checker is None or self.scan_session is None:
            return
        if asin in self._confirming:
            return
        self._confirming.add(asin)
        try:
            task = asyncio.create_task(self._instant_confirm(asin))
        except RuntimeError:          # no running loop (unit tests)
            self._confirming.discard(asin)
            return
        self.background_tasks.add(task)
        task.add_done_callback(self.background_tasks.discard)

    def _pick_profile(self) -> str:
        """Next healthy fingerprint, round-robin. If every profile is
        benched, use them all rather than stop reading."""
        now = time.monotonic()
        healthy = [p for p in FP_PROFILES if self._fp_bench.get(p, 0.0) <= now]
        pool = healthy or FP_PROFILES
        self._fp_rr += 1
        return pool[self._fp_rr % len(pool)]

    def _next_rotating(self) -> Optional[str]:
        """Round-robin across every proxy line, not just the first."""
        pool = [p for p in (self.rotating_proxies or []) if p]
        if not pool:
            return None
        self._rot_rr += 1
        return pool[self._rot_rr % len(pool)]

    def _next_page_proxy(self) -> Optional[str]:
        """Next proxy for a product page read. See PAGE_PROXY_FILE."""
        pool = [p for p in (self._page_pool or []) if p]
        if not pool:
            return self._next_rotating()
        self._page_rr += 1
        return pool[self._page_rr % len(pool)]

    def _next_offer_proxy(self) -> Optional[str]:
        """Next proxy for an offer-list read. See OFFER_PROXY_FILE. Lines
        on the bench are skipped; if every line is benched, use them all."""
        pool = [p for p in (self._offer_pool or []) if p]
        if not pool:
            return self._next_rotating()
        now = time.monotonic()
        live = [p for p in pool if self._offer_bench.get(p, 0.0) <= now] or pool
        self._offer_rr += 1
        return live[self._offer_rr % len(live)]

    def _offer_live_count(self) -> int:
        now = time.monotonic()
        # No offer pool means offer reads use the main pool (see
        # _next_offer_proxy); no pool at all means nothing to cap by.
        pool = [p for p in (self._offer_pool or self.rotating_proxies or []) if p]
        if not pool:
            return 10 ** 6
        return sum(1 for p in pool if self._offer_bench.get(p, 0.0) <= now) or len(pool)

    def _note_offer_proxy(self, proxy: Optional[str], res: Dict[str, Any]) -> None:
        """Score an offer-list read against the line that served it.

        OFFER_BENCH_FAILS failures in its last OFFER_WINDOW reads sits the
        line out OFFER_BENCH_SECONDS. Measured 2026-10-26: three US lines
        failed nearly every read (HTTP 503) while the Canadian lines failed
        none, and the whole list sat at ~45% failed for two days."""
        if not proxy or proxy not in (self._offer_pool or []):
            return
        hist = self._offer_hist.setdefault(proxy, [])
        hist.append(1 if self._is_error_result(res) else 0)
        del hist[:-OFFER_WINDOW]
        if len(hist) >= OFFER_WINDOW and sum(hist) >= OFFER_BENCH_FAILS:
            self._offer_bench[proxy] = time.monotonic() + OFFER_BENCH_SECONDS
            hist.clear()
            self.log.emit(
                f"🛒 offer-list line {proxy_label_from_url(proxy)} benched "
                f"{OFFER_BENCH_SECONDS // 60} min; {self._offer_live_count()}/"
                f"{len(self._offer_pool)} lines live"
            )

    def _note_profile(self, prof: Optional[str], result: Dict[str, Any]) -> None:
        """Bench a fingerprint Amazon has started challenging."""
        if not prof or not isinstance(result, dict):
            return
        st = result.get("stock") or ""
        challenged = "Captcha" in st or "Shell" in st
        if not challenged and self._is_error_result(result):
            return          # timeouts say nothing about the fingerprint
        hist = self._fp_hist.setdefault(prof, [])
        hist.append(1 if challenged else 0)
        del hist[:-FP_WINDOW]
        if len(hist) >= FP_WINDOW // 2 and sum(hist) / len(hist) >= FP_BAD_RATIO:
            now = time.monotonic()
            # Repeat offenders sit out longer: Amazon's release time
            # varies from ~30 min to 2+ hours, and a short bench just
            # returns a still-flagged profile to fail again.
            if now - self._fp_last_bench.get(prof, -1e12) > FP_FORGIVE_SECONDS:
                self._fp_strikes[prof] = 0
            strikes = self._fp_strikes.get(prof, 0) + 1
            self._fp_strikes[prof] = strikes
            self._fp_last_bench[prof] = now
            secs = min(FP_BENCH_MAX, FP_BENCH_BASE * 2 ** (strikes - 1))
            self._fp_bench[prof] = now + secs
            rate = 100 * sum(hist) // len(hist)
            hist.clear()
            live = sum(1 for p in FP_PROFILES if self._fp_bench.get(p, 0.0) <= now)
            self.log.emit(f"🧬 fingerprint {prof} challenged on {rate}% of recent "
                          f"reads, benched {secs // 60} min (strike {strikes}); "
                          f"{live}/{len(FP_PROFILES)} profiles live")

    def _is_rotating(self, proxy: Optional[str]) -> bool:
        """True when this proxy is a rotating gateway rather than a
        fixed IP."""
        if not proxy:
            return False
        return proxy_label_from_url(proxy) in self._rotating_labels

    @asynccontextmanager
    async def _session_for(self, proxy: Optional[str],
                           profile: Optional[str] = None):
        """Yield the HTTP session this proxy needs.

        THE WHOLE POINT: a rotating gateway hands out a new exit IP per
        TCP CONNECTION, not per HTTP request. Reusing the shared session
        therefore pins every request to a single exit, which Amazon
        throttles after about two requests, returning degraded ~310KB
        pages that are NOT captchas and so read as "product not found".

        Measured against the live gateway:
            shared session : 1 exit IP over 6 requests, then throttled
            fresh session  : 5 distinct /64s in 5 requests, 10/10 pages

        A fixed proxy is the opposite: reusing the warm connection saves
        a TLS handshake (~1.5s vs ~2.1s), so it keeps the shared session.
        """
        if self._is_rotating(proxy):
            if self._rotating_sem is None:
                self._rotating_sem = asyncio.Semaphore(ROTATING_MAX_CONCURRENT)
            if self._rotating_sem.locked():
                self._rot_waited += 1
            async with self._rotating_sem:
                self._rot_inflight += 1
                self._rot_peak = max(self._rot_peak, self._rot_inflight)
                prof = profile or self._pick_profile()
                session = AsyncSession(
                    impersonate=prof,
                    max_clients=1,
                )
                await session.__aenter__()
                session.fp_profile = prof
                try:
                    yield session
                finally:
                    self._rot_inflight -= 1
                    try:
                        await session.__aexit__(None, None, None)
                    except Exception:
                        pass
        else:
            yield self.scan_session

    async def _scan_once(
        self,
        checker,
        asin: str,
        proxies: List[Optional[str]],
        idx: int,
    ) -> Tuple[Dict[str, Any], List[Dict[str, Any]], int]:
        """One product read, with the session semantics the pool needs.

        Mirrors check_product_single's contract so the scan loop does not
        care which pool is in use. On a rotating gateway the "retry with
        the next proxy" idea becomes "retry on a fresh connection", which
        is strictly better: the retry lands on a different exit IP.
        """
        rotating = [p for p in (self.rotating_proxies or []) if p]
        if not (ROTATING_FOR_MONITOR and rotating):
            return await checker.check_product_single(
                self.scan_session, asin, proxies,
                self.is_proxy_available, idx,
            )

        raw: List[Dict[str, Any]] = []
        for _attempt in range(2):
            # Next proxy each attempt, so a retry lands somewhere new.
            proxy = self._next_page_proxy() or rotating[0]
            async with self._session_for(proxy) as session:
                r = await checker.fetch_product(
                    session, asin, proxy, minimal_headers=True
                )
                self._note_profile(getattr(session, "fp_profile", None), r)
            raw.append(r)
            if not self._is_error_result(r):
                return r, raw, idx
        return raw[-1], raw, idx

    async def _confirm_via_rotating(self, asin: str) -> Optional[dict]:
        """One /dp/ read through the rotating gateway, on its OWN session.

        The gateway rotates per TCP CONNECTION, not per HTTP request,
        despite advertising the latter. Measured against it directly:

          reusing one session : 1 exit IP across 6 requests, and Amazon
                                throttled it after ~2, returning degraded
                                310KB pages that are NOT captchas and so
                                would look like "product not found"
          fresh session each  : 5 distinct /64 prefixes in 5 requests,
                                and 10/10 real product pages where the
                                datacenter pool scored 0/10

        So this deliberately does NOT reuse self.scan_session. It opens a
        short-lived session, makes one request, and closes it. That costs
        a TLS handshake (~2.1s vs ~1.5s warm) which is irrelevant here:
        confirms are a few dozen a day, and this is the read that decides
        whether thousands of people get pinged.

        Returns None on any failure, which the caller treats as "say
        nothing" — the crawl's next cycle is still coming, so this can
        only ever ADD a chance to fire early.
        """
        proxy = self._next_page_proxy() or self.rotating_proxies[0]
        try:
            async with self._session_for(proxy) as session:
                return await self.checker.fetch_product(
                    session, asin, proxy, minimal_headers=True
                )
        except Exception as e:
            self.log.emit(f"Rotating confirm failed {asin}: {e}")
            return None

    async def _instant_confirm(self, asin: str) -> None:
        """Race this product's /dp/ page across several proxies and feed
        the first real answer straight into the ping gate.

        This is the read that actually fires the alert, so it is the one
        that must be trustworthy: the buy box, the real seller, the real
        price, not a wishlist row that may be showing some other offer.
        """
        try:
            if ROTATING_FOR_CONFIRM and self.rotating_proxies:
                result = await self._confirm_via_rotating(asin)
                if result is None:
                    return
            else:
                proxies = self.scan_proxies or [None]
                key = f"__confirm_{asin}"
                idx = self.proxy_indexes.get(key, 0)
                result, _raw, next_idx = (
                    await self.checker.check_product_parallel(
                        self.scan_session,
                        asin,
                        proxies,
                        self.is_proxy_available,
                        idx,
                        n_parallel=CURSED_PARALLEL_PROXIES,
                    )
                )
                self.proxy_indexes[key] = next_idx

            if self._is_error_result(result):
                # Blocked or timed out. Say nothing: the crawl's own next
                # cycle is still coming, so this only ever ADDS a chance
                # to fire early, it never removes one.
                return

            product = (self._enabled_products() or {}).get(asin)
            if not product:
                return
            self._maybe_announce(
                product, dict(result), source="dp/instant-confirm"
            )
        except Exception as e:
            self.log.emit(f"Instant confirm error {asin}: {e}")
        finally:
            self._confirming.discard(asin)

    async def seller_warmer_forever(self) -> None:
        """Keep the seller cache warm, at the lowest possible priority.

        The seller no longer gates a ping — price plus a real cart button
        decides that now. What it still feeds is stock state and the
        digest: an item only a reseller has is, for restock purposes, one
        Amazon does not have.

        That makes this strictly background work, and it now yields to
        drop-time traffic. A cart-button confirmation is on the critical
        path of an actual ping and shares the same /dp/ rate budget, so
        the warmer stands down entirely while any confirm is in flight.
        Measured headroom is only about 1.1-1.5 requests/second over the
        steady-state /dp/ rate, and a simultaneous multi-item drop can
        eat all of it.
        """
        while self.running:
            try:
                await asyncio.sleep(SELLER_WARM_INTERVAL)
                if self.checker is None or self.scan_session is None:
                    continue
                # A live confirmation outranks warming, every time.
                if self._confirming:
                    continue

                products = self._enabled_products() or {}
                now = time.time()
                stale = []
                for asin in products:
                    entry = self.seller_cache.get(asin)
                    if not entry:
                        stale.append((0.0, asin))      # never resolved: first
                        continue
                    if entry.get("class") in ("amazon", "third_party"):
                        age = now - entry.get("ts", 0.0)
                        if age >= SELLER_WARM_REFRESH_SECONDS:
                            stale.append((now - age, asin))
                    else:
                        stale.append((entry.get("ts", 0.0), asin))

                if not stale:
                    continue
                # Oldest (and never-resolved) first.
                stale.sort()
                for _ts, asin in stale[:SELLER_WARM_BATCH]:
                    if not self.running:
                        break
                    if asin in self._verifying:
                        continue
                    self._request_seller_verification(asin)
                    await asyncio.sleep(SELLER_WARM_SPACING)

                unresolved = sum(
                    1 for a in products
                    if (self.seller_cache.get(a) or {}).get("class")
                    not in ("amazon", "third_party")
                )
                if unresolved and (
                    time.monotonic() - self._warm_log_at >= 300
                ):
                    self._warm_log_at = time.monotonic()
                    self.log.emit(
                        f"🌡️ seller cache: {len(products) - unresolved}"
                        f"/{len(products)} resolved, warming {unresolved}"
                    )
            except asyncio.CancelledError:
                raise
            except Exception as e:
                self.log.emit(f"Seller warmer error: {e}")

    def _note_seller_verify_failed(self, asin: str, prev_entry: dict) -> None:
        """Record that a seller read failed WITHOUT destroying what we
        already knew.

        A decisive previous reading keeps its class and its original
        timestamp, so it continues to age normally and stays eligible
        for the stale fallback. Only an ASIN we have never resolved is
        parked as "unknown", and that entry expires in seconds so the
        next scan retries instead of waiting out a long TTL.
        """
        prev_class = prev_entry.get("class")
        if prev_class in ("amazon", "third_party"):
            entry = dict(prev_entry)
            entry["failed_at"] = time.time()
            self.seller_cache[asin] = entry
            return
        self.seller_cache[asin] = {
            "seller": "", "class": "unknown", "ts": time.time(),
            "failed_at": time.time(),
        }

    async def _verify_seller(self, asin: str) -> None:
        """Background /dp/ fetch to extract the buy-box seller, cached
        for SELLER_CLASS_TTL. This is the fallback for wishlist renders
        that don't carry the Shipper/Seller line — the /dp/ buy box
        always states the merchant when the item is buyable.

        Races several proxies in parallel (same trick as cursed-ASIN
        scanning): /dp/ pages on hot products are WAF-blocked at high
        rates, and a stalled seller resolution would delay the ping on
        a real drop. First non-blocked response wins."""
        try:
            proxies = self.scan_proxies or [None]
            key = f"__verify_{asin}"
            idx = self.proxy_indexes.get(key, 0)

            if self._is_rotating(proxies[0] if proxies else None):
                # Racing several requests down ONE gateway is pointless:
                # they would share a connection and therefore an exit IP.
                # A single fresh connection is both simpler and the only
                # thing that actually rotates.
                proxy = proxies[0]
                async with self._session_for(proxy) as session:
                    result = await self.checker.fetch_product(
                        session, asin, proxy, minimal_headers=True
                    )
                next_idx = idx
            else:
                result, _raw, next_idx = (
                    await self.checker.check_product_parallel(
                        self.scan_session,
                        asin,
                        proxies,
                        self.is_proxy_available,
                        idx,
                        n_parallel=CURSED_PARALLEL_PROXIES,
                    )
                )
            self.proxy_indexes[key] = next_idx
            seller = clean(result.get("seller") or "")
            prev_entry = self.seller_cache.get(asin) or {}
            prev = prev_entry.get("class")

            if not seller:
                # We could not READ the merchant (WAF block, timeout, no
                # buy box). That is a failed read, not a finding, and it
                # must NOT clobber a seller we already established:
                # overwriting "Amazon.ca" with "unknown" on one blocked
                # fetch is what turned a transient block into a ping
                # lockout on a live drop. Leave the known value and its
                # original age in place so the stale-fallback in
                # _resolve_seller can still answer.
                self._note_seller_verify_failed(asin, prev_entry)
                return

            cls = seller_class(seller)
            self.seller_cache[asin] = {
                "seller": seller, "class": cls, "ts": time.time(),
            }
            if cls != prev:
                self.log.emit(
                    f"🏷️ {asin} seller verified via /dp/: {seller} [{cls}]"
                )
        except Exception as e:
            self.log.emit(f"Seller verify error {asin}: {e}")
            self._note_seller_verify_failed(
                asin, self.seller_cache.get(asin) or {}
            )
        finally:
            self._verifying.discard(asin)

    def _observe(
        self, asin: str, observation: str, authoritative: bool = False
    ) -> Tuple[Optional[str], Optional[str], Optional[float]]:
        """Apply one observation to the hysteresis counters and return
        (previous_effective_state, new_effective_state, ended_oos_secs).

        observation: "in_stock" | "oos" | "unknown"

        State flips only after the direction's confirmation threshold
        (IN_STOCK_CONFIRM_SCANS / OOS_CONFIRM_SCANS) of consecutive
        same observations. "unknown" observations are no-ops — they
        don't advance OR reset the counters.

        ended_oos_secs is non-None ONLY on the scan where state flips
        oos → in_stock: it's the duration (seconds) of the OOS run that
        just ended. _should_alert uses it to decide restock pings. This
        method fully owns the oos_since lifecycle (set on flip-to-oos,
        clear on flip-to-in_stock), so there's no way for a stale
        timestamp to leak into a later OOS run.

        All transitions persist to DB so the rules survive restarts.
        """
        if observation == "in_stock":
            self.consec_in_stock[asin] = self.consec_in_stock.get(asin, 0) + 1
            self.consec_oos[asin] = 0
            # AN AUTHORITATIVE READ NEEDS NO SECOND OPINION.
            #
            # The two-read confirm exists because a wishlist row is weak
            # evidence: it shows one offer, not necessarily the buy box,
            # and it says "in stock" on the strength of a price alone. A
            # product-page read carrying a real Add-to-Cart control at a
            # price at target is not weak evidence — it is the thing the
            # confirm was trying to approximate. Making it wait for a
            # second read just spends seconds of a drop re-proving what
            # it already established.
            if authoritative:
                self.consec_in_stock[asin] = max(
                    self.consec_in_stock[asin], IN_STOCK_CONFIRM_SCANS
                )
        elif observation == "oos":
            self.consec_oos[asin] = self.consec_oos.get(asin, 0) + 1
            # A run can START as a seller swap and later become a genuine
            # sellout. Once we see one real out-of-stock read, the run
            # counts as real from then on.
            if self._oos_cause.get(asin) == "out_of_stock":
                self._oos_was_real[asin] = True
            # Do NOT wipe the in-stock streak on a single OOS read.
            #
            # During a live drop Amazon serves different buy-box winners
            # to different CloudFront edges, so reads genuinely alternate:
            # one proxy sees Amazon at $89.99 (in_stock), the next sees a
            # third-party offer at $299.99, which _categorize calls "oos".
            # Zeroing here meant each 3P read erased the progress of the
            # Amazon read before it, and the 2-read confirm could never
            # complete. Measured on B0H78BB9TY: in stock at target from
            # 20:04:49, ping not fired until 20:11:58. Seven minutes.
            #
            # The asymmetric thresholds already encode the intent that a
            # false OOS is the costly mistake, so clearing the in-stock
            # streak now needs the same CONFIRMED run that flips state.
            if self.consec_oos[asin] >= OOS_CONFIRM_SCANS:
                self.consec_in_stock[asin] = 0
        # "unknown": leave counters untouched

        prev = self.effective_state.get(asin)
        new = prev
        # Asymmetric thresholds: in-stock confirms fast, OOS needs many
        # more consecutive reads (false OOS is the costly mistake).
        if self.consec_in_stock.get(asin, 0) >= IN_STOCK_CONFIRM_SCANS:
            new = "in_stock"
        elif self.consec_oos.get(asin, 0) >= OOS_CONFIRM_SCANS:
            new = "oos"

        ended_oos_secs: Optional[float] = None

        if new != prev:
            self.effective_state[asin] = new
            try:
                self.db.save_effective_state(asin, new)
            except Exception as e:
                self.log.emit(f"DB save_effective_state error: {e}")

            if new == "oos":
                # Remember WHY this run went out of stock. A run caused
                # only by a reseller holding the buy box is not a sellout,
                # and its end is not a restock, so it must not open the
                # ping gate. See _oos_cause in _categorize.
                self._oos_was_real[asin] = (
                    self._oos_cause.get(asin) == "out_of_stock"
                )
                # Just confirmed OOS — start the clock (only if not
                # already running, so an existing run's start time is
                # preserved across the flip).
                if asin not in self.oos_since:
                    now_oos = time.time()
                    self.oos_since[asin] = now_oos
                    try:
                        self.db.save_oos_since(asin, now_oos)
                    except Exception as e:
                        self.log.emit(f"DB save_oos_since error: {e}")
            elif new == "in_stock":
                # Just confirmed back in stock — close out the OOS run.
                # Compute the duration for the restock decision, then
                # clear the clock (memory + DB) so a future OOS run
                # starts fresh.
                started = self.oos_since.pop(asin, None)
                if started is not None:
                    ended_oos_secs = time.time() - started
                    try:
                        self.db.save_oos_since(asin, None)
                    except Exception as e:
                        self.log.emit(f"DB save_oos_since(clear) error: {e}")

            self.log.emit(
                f"📊 {asin} state {prev or 'unknown'} → {new}"
            )
        return prev, new, ended_oos_secs

    def _should_alert(
        self,
        asin: str,
        result: dict,
        target: float,
    ) -> Tuple[bool, str]:
        """Decide whether the current scan fires an @everyone target
        alert. Returns (should_ping, reason).

        THE RULE:
          - @everyone ONLY when: confirmed in stock, sold by Amazon,
            price at/below target, latch is armed, and the per-item
            re-ping cooldown has passed.
          - target == 0 → digest-only item, never pings.
          - Once fired, the latch stays fired while the item just sits
            at target (the greninja-box fix). Re-arms only when the
            item durably leaves deal territory: a ≥1h confirmed OOS
            run, or price above target * (1 + TARGET_REARM_MARGIN).

        This method ALSO drives the stock state machine on every scan
        (stock state feeds the daily digest), so it must be called for
        digest-only items too.
        """
        observation = self._categorize(asin, result, target)

        # NOTHING GETS HELD IN SILENCE.
        #
        # An item at target that is not going to ping has to say why.
        # This ran unnoticed for days once already: B0H7FDBNSB sat in
        # stock at $16.99 for 191 logged sightings and B0H78BB9TY at
        # $89.99 across 23 windows, neither announced, no trace of the
        # reason. The only hold left is waiting on a cart button, and it
        # is bounded by BUY_CONFIRM_GRACE_SECONDS, but it still speaks.
        if observation != "in_stock":
            pn = result.get("price_number")
            looks_live = (
                pn is not None
                and "in stock" in (result.get("stock") or "").lower()
                and target and target > 0 and pn <= target
            )
            if looks_live:
                waited = time.monotonic() - self._at_target_since.get(
                    asin, time.monotonic())
                key = (asin, "await_buy_control")
                if key not in self._gate_logged:
                    self._gate_logged.add(key)
                    self.log.emit(
                        f"🚧 {asin} IS AT TARGET at {result.get('price')} "
                        f"(target ${target:.2f}) on a crawl read with no cart "
                        f"button to check. Confirming against the product "
                        f"page; firing anyway in "
                        f"{max(0.0, BUY_CONFIRM_GRACE_SECONDS - waited):.0f}s "
                        f"if it will not answer."
                    )
            else:
                self._gate_logged = {
                    k for k in self._gate_logged if k[0] != asin
                }
        else:
            self._gate_logged = {
                k for k in self._gate_logged if k[0] != asin
            }
            self._unconfirmed_logged.discard(asin)

        # A cart button seen on the product page at a price at target is
        # the whole rule, so it confirms itself (see _observe).
        pn_now = result.get("price_number")
        authoritative = bool(
            observation == "in_stock"
            and result.get("buyable")
            and target and pn_now is not None and pn_now <= target
        )
        prev_eff, new_eff, ended_oos_secs = self._observe(
            asin, observation, authoritative=authoritative
        )

        # Remember the freshest confirmed-Amazon in-stock read — the
        # stock-list builder uses it for live price/title/image.
        if observation == "in_stock":
            self.latest_result[asin] = dict(result)

        # RE-ARM #1: item came back from a real (≥1h) OOS run. This is
        # delivered exactly once, on the comeback scan — which is also
        # the scan that may immediately re-fire below if it came back
        # at/below target.
        restock_comeback = (
            ended_oos_secs is not None
            and ended_oos_secs >= MIN_RESTOCK_OOS_SECONDS
            # A run that was only ever "a reseller held the buy box" is
            # not a sellout, so coming back is not a restock. Without
            # this, an item whose buy box alternates between Amazon and a
            # marketplace seller fires a fresh "Restocked" ping on every
            # handover, which is exactly what spammed B0H2JVZYZZ 14 times
            # in a day.
            and self._oos_was_real.get(asin, False)
        )
        # Short gap: at most one restock ping an hour. See SHORT_RESTOCK_SECONDS.
        since_ping = time.time() - self.last_target_ping_at.get(asin, 0.0)
        if (
            restock_comeback
            and ended_oos_secs < SHORT_RESTOCK_SECONDS
            and since_ping < SHORT_RESTOCK_REPING_SECONDS
        ):
            restock_comeback = False
            if self.alert_state.get(asin) == "fired":
                self.log.emit(
                    f"🔁 {asin} back after {int(ended_oos_secs // 60)}m sold out "
                    f"(under {SHORT_RESTOCK_SECONDS // 60}m), last ping "
                    f"{int(since_ping // 60)}m ago: holding, short-gap restocks "
                    f"ping at most hourly."
                )
        if restock_comeback and self.alert_state.get(asin) == "fired":
            self._set_alert_state(asin, "armed")
            hours = int(ended_oos_secs // 3600)
            mins = int((ended_oos_secs % 3600) // 60)
            self.log.emit(
                f"🔄 {asin} re-armed — back in stock after "
                f"{hours}h {mins}m without Amazon stock."
            )

        # BURST-CONFIRM: this scan saw the item in stock, but effective
        # state hasn't flipped yet (the confirm streak is mid-way). If
        # it's a real, armed ping candidate at/below target, kick the
        # wishlist crawler into a short high-rate burst so the confirming
        # read lands fast — before a drop-time block storm can stall it.
        # This never lowers IN_STOCK_CONFIRM_SCANS; it only speeds the
        # arrival of confirm #2.
        if observation == "in_stock" and new_eff != "in_stock":
            pn = result.get("price_number")
            if (
                pn is not None
                and target and target > 0
                and pn <= target
                and self.alert_state.get(asin, "armed") == "armed"
            ):
                self._wishlist_burst_until = (
                    time.monotonic() + WISHLIST_BURST_SECONDS
                )
                # INSTANT CONFIRM. Do not wait out another crawl cycle
                # for confirming read #2: go straight to this product's
                # own /dp/ page, raced across several proxies, and let
                # the first real answer decide.
                #
                # Two wins in one. It is ~0.7s instead of a ~1.5s cycle,
                # and it is AUTHORITATIVE: the wishlist renders one offer
                # per row which is not always the buy box, which is how
                # B0H78BB9TY showed $299.99 and $89.99 on alternating
                # reads. The product page shows the real buy box, so no
                # ping ever goes out on a row the page does not back up.
                self._request_instant_confirm(asin)

        # HARD GATE: a ping can only fire off a scan that is itself a
        # seller-confirmed Amazon in-stock read, with the confirmed
        # effective state agreeing. (3P / unknown-seller / error scans
        # can never fire.)
        if observation != "in_stock" or new_eff != "in_stock":
            return False, ""

        price_number = result.get("price_number")
        if price_number is None:
            return False, ""

        # Digest-only items (no target) never ping.
        if not target or target <= 0:
            return False, ""

        # RE-ARM #2: price rose clearly above the target zone. The 5%
        # margin means wobble right at the target line can't re-arm —
        # only a real move out of deal territory does.
        #
        # HELD, NOT ONE READ (2026-11-06). The price has to stay above the
        # zone for TARGET_REARM_HOLD_SECONDS with no at-target read in
        # between. B0HK1CDWR5 pinged 7 times in 12 minutes: the offer list
        # read Amazon.ca at $7.49 (target $8) every few seconds while the
        # product page read $10.07, and every $10.07 read re-armed the latch
        # for the next offer-list read to fire, held back only by the 2 min
        # floor. A real price move still re-arms, ten minutes later.
        if price_number <= target * (1 + TARGET_REARM_MARGIN):
            self._above_zone_since.pop(asin, None)
        elif self.alert_state.get(asin) == "fired":
            self._above_zone_since.setdefault(asin, time.monotonic())
        if (
            self.alert_state.get(asin) == "fired"
            and price_number > target * (1 + TARGET_REARM_MARGIN)
            and time.monotonic() - self._above_zone_since.get(asin, time.monotonic())
            >= TARGET_REARM_HOLD_SECONDS
        ):
            self._above_zone_since.pop(asin, None)
            self._set_alert_state(asin, "armed")
            self.log.emit(
                f"🔄 {asin} re-armed — price ${price_number:.2f} left the "
                f"target zone (${target:.2f} +{int(TARGET_REARM_MARGIN*100)}%)."
            )

        # Not at target → nothing to fire.
        if price_number > target:
            return False, ""

        prev_announced_early = self.last_pinged_price.get(asin)
        # A PRICE BELOW WHAT WE ANNOUNCED OUTRANKS THE LATCH.
        #
        # The latch exists to stop the same announcement repeating. A
        # lower price is not the same announcement: it is a better deal
        # than the one already sent, and the comment below has always
        # claimed it "skips everything". It did not. The latch was tested
        # first, so an item that pinged at $89.99 and then fell to $74.99
        # without ever selling out said nothing at all.
        #
        # This cannot loop. Each ping records the new price, so a given
        # price fires once and an oscillation between two prices fires
        # only on the first move down. The absolute floor still applies.
        if (
            prev_announced_early is not None
            and price_number < prev_announced_early - PRICE_DROP_EPSILON
            and time.time() - self.last_target_ping_at.get(asin, 0.0)
            >= ABSOLUTE_MIN_REPING_SECONDS
        ):
            return True, "Price Drop — Target Price Reached"

        # At/below target: the latch decides.
        if self.alert_state.get(asin, "armed") != "armed":
            return False, ""

        # A GENUINE RESTOCK IS NEWS, NOT NAGGING.
        #
        # The cooldown and same-price rules below exist for one case: a
        # listing that never left stock and would otherwise re-announce
        # itself every few hours (the Series 2 problem). They must not
        # apply to an item that actually sold out and came back, which is
        # a new buying opportunity and the entire point of the bot.
        #
        # restock_comeback is only true after a CONFIRMED out-of-stock run
        # (6 agreeing reads) lasting at least MIN_RESTOCK_OOS_SECONDS, so
        # this cannot be tripped by flapping.
        prev_announced = self.last_pinged_price.get(asin)
        real_price_drop = (
            prev_announced is not None
            and price_number < prev_announced - PRICE_DROP_EPSILON
        )

        # ABSOLUTE FLOOR. Nothing bypasses this: not a restock, not a
        # price drop, not any future "this is definitely news" rule.
        #
        # Yesterday's change let restocks skip every rate limit, and one
        # bad classification then produced 14 pings in a day to a server
        # of 9000 people. The specific bug is fixed above, but a single
        # logic error should never again be able to spam that audience,
        # so there is now a hard cap no reason can argue its way past.
        secs_since_ping = time.time() - self.last_target_ping_at.get(asin, 0.0)
        if secs_since_ping < ABSOLUTE_MIN_REPING_SECONDS:
            if asin not in self._floor_logged:
                self._floor_logged.add(asin)
                self.log.emit(
                    f"🛑 {asin} suppressed by the absolute {int(ABSOLUTE_MIN_REPING_SECONDS/60)}m "
                    f"re-ping floor ({int(secs_since_ping/60)}m since last ping)."
                )
            return False, ""
        self._floor_logged.discard(asin)

        # A price BELOW what we last announced is unambiguously news:
        # a better deal than the one already sent. It skips everything.
        #
        # The cooldown used to eat these, because it was checked before
        # the same-price logic could let a drop through. The suppression
        # message even promised "any drop below $X fires immediately",
        # which was not true. Now it is.
        if real_price_drop:
            return True, "Price Drop — Target Price Reached"

        # A RESTOCK AT THE SAME PRICE IS NOT NEWS ENOUGH TO REPEAT.
        #
        # Restocks skip the 3h nag cooldown, because a genuine sellout
        # and return is a real buying opportunity. They do NOT skip the
        # same-price rule.
        #
        # Measured on Series 2 (B0GW2DK37Q): it genuinely restocked four
        # times in six hours, selling out within 3-8 minutes each time,
        # after real 1-3 hour gaps. Every ping was individually correct
        # and the result was still spam, because it was the same item at
        # the same $39.95 over and over.
        #
        # So: same price as last announced -> stay quiet until the
        # same-price window expires. Any cheaper price fires instantly
        # via the branch above, and a restock still beats the cooldown.
        last_ping = self.last_target_ping_at.get(asin, 0.0)
        if (
            restock_comeback
            and prev_announced is not None
            and price_number >= prev_announced - PRICE_DROP_EPSILON
            and time.time() - last_ping < SAME_PRICE_REPING_SECONDS
        ):
            if asin not in self._same_price_logged:
                self._same_price_logged.add(asin)
                hrs = (SAME_PRICE_REPING_SECONDS
                       - (time.time() - last_ping)) / 3600
                self.log.emit(
                    f"🔁 {asin} restocked but at the same "
                    f"${prev_announced:.2f} already announced — holding "
                    f"(~{hrs:.1f}h left, any lower price fires at once)."
                )
            return False, ""

        if restock_comeback:
            return True, "Restocked — Target Price Reached"
        if time.time() - last_ping < MIN_TARGET_REPING_SECONDS:
            if asin not in self._cooldown_logged:
                self._cooldown_logged.add(asin)
                remaining = int(
                    (MIN_TARGET_REPING_SECONDS - (time.time() - last_ping)) / 60
                )
                self.log.emit(
                    f"⏸️ {asin} at target but re-ping cooldown active "
                    f"(~{remaining}m left) — holding armed, will fire "
                    f"when cooldown expires if still at target."
                )
            return False, ""

        # SAME-PRICE SUPPRESSION (anti-nag). We already announced this
        # item at this price (or cheaper). A flickery listing that keeps
        # bouncing OOS→in-stock would otherwise re-fire the identical
        # ping every few hours. Only a real price DROP, or a full
        # SAME_PRICE_REPING_SECONDS of quiet, gets to speak again.
        if (
            prev_announced is not None
            and time.time() - last_ping < SAME_PRICE_REPING_SECONDS
        ):
            if asin not in self._same_price_logged:
                self._same_price_logged.add(asin)
                hrs = (SAME_PRICE_REPING_SECONDS - (time.time() - last_ping)) / 3600
                self.log.emit(
                    f"🔁 {asin} at target but already announced at "
                    f"${prev_announced:.2f} — same price, no re-ping "
                    f"(~{hrs:.1f}h left, or any drop below "
                    f"${prev_announced:.2f} fires immediately)."
                )
            return False, ""

        # Reason strings deliberately never reveal the target price.
        if restock_comeback:
            reason = "Restocked — Target Price Reached"
        else:
            reason = "Target Price Reached"
        return True, reason

    def _aod_live(self) -> bool:
        """True while AOD_LIVE_FLAG exists. See its comment."""
        try:
            return AOD_LIVE_FLAG.exists()
        except OSError:
            return False

    def _aod_primary(self) -> bool:
        """True while AOD_PRIMARY_FLAG exists. See its comment."""
        try:
            return AOD_PRIMARY_FLAG.exists()
        except OSError:
            return False

    async def _read_aod(self, asin: str, target: float, limiter) -> Dict[str, Any]:
        """One offer-list read, scored against the line that served it."""
        proxy = self._next_offer_proxy() or (self.rotating_proxies or [None])[0]
        res = await self._read_aod_via(asin, target, limiter, proxy)
        self._note_offer_proxy(proxy, res)
        self._note_offer_jar(proxy, res)
        return res

    def _offer_jar(self, proxy: Optional[str]) -> Optional[Dict[str, Any]]:
        """The cookies and fingerprint an offer-list line reads with, or None
        when cookies are off or this is not an offer-list line. See
        AOD_COOKIES_OFF_FLAG."""
        if not proxy or proxy not in (self._offer_pool or []):
            return None
        try:
            if AOD_COOKIES_OFF_FLAG.exists():
                return None
        except OSError:
            pass
        now = time.monotonic()
        jar = self._offer_jars.get(proxy)
        if jar is None or now - jar["born"] > OFFER_JAR_MAX_AGE:
            jar = {"fp": self._pick_profile(), "cookies": {}, "born": now,
                   "fails": 0}
            self._offer_jars[proxy] = jar
        return jar

    def _note_offer_jar(self, proxy: Optional[str], res: Dict[str, Any]) -> None:
        """Start a line on fresh cookies after OFFER_JAR_RESET_FAILS failed
        reads in a row."""
        jar = self._offer_jars.get(proxy) if proxy else None
        if jar is None:
            return
        if not self._is_error_result(res):
            jar["fails"] = 0
            return
        jar["fails"] += 1
        if jar["fails"] >= OFFER_JAR_RESET_FAILS:
            self._offer_jars.pop(proxy, None)
            self._jar_resets += 1

    async def _read_aod_via(self, asin: str, target: float, limiter,
                            proxy: Optional[str]) -> Dict[str, Any]:
        """One offer-list read through `proxy`, as a result dict the rest of
        the bot understands. A failed read comes back as an error result
        ("Blocked/...", "Network error"), never as sold out."""
        label = proxy_label_from_url(proxy)
        checker = self.checker
        if limiter is not None:
            await limiter.acquire()
        prof = None
        jar = self._offer_jar(proxy)
        try:
            async with self._session_for(proxy, jar["fp"] if jar else None) as session:
                prof = getattr(session, "fp_profile", None)
                r = await session.get(
                    aodparse.URL.format(asin=asin),
                    headers={
                        "Accept-Language": "en-CA,en;q=0.9,en-US;q=0.8",
                        "Referer": f"https://www.amazon.ca/dp/{asin}",
                    },
                    cookies=(jar["cookies"] or None) if jar else None,
                    proxy=proxy,
                    timeout=ROTATING_TIMEOUT_SECONDS,
                )
                status = r.status_code
                html = r.text
                if jar is not None:
                    jar["cookies"].update(
                        {c.name: c.value for c in session.cookies.jar})
        except Exception:
            return checker.empty_result(asin, "Network error", label)
        if status >= 400:
            return checker.empty_result(asin, f"HTTP {status}", label)
        head = html[:8000].lower()
        if "captcha" in head or "robot check" in head:
            res = checker.empty_result(asin, "Blocked/Captcha", label)
            self._note_profile(prof, res)
            return res
        res = aodparse.verdict(asin, html, target, label,
                               seller_ok=lambda s: seller_class(s) == "amazon")
        if res is None:
            # A 200 that is not an offer list is a failed read, not a sellout.
            return checker.empty_result(asin, "Blocked/Unrecognized", label)
        res["via"] = "offers"
        res.setdefault("offer_id", "")
        self._note_profile(prof, res)
        return res

    async def _aod_shadow_one(self, asin: str, target: float,
                             prod: Optional[dict] = None) -> None:
        """Shadow read: log when the offer list starts or stops showing an
        offer at target, next to what the product page says. No ping."""
        try:
            r = await self._read_aod(asin, target, None)
        except Exception:
            self._aod_stats["failed"] += 1
            return
        if self._is_error_result(r):
            self._aod_stats["failed"] += 1
            return
        self._aod_stats["ok"] += 1
        live = prod is not None and self._aod_live()
        if live:
            # Same gate as a product page read: latch, floor, startup sweep.
            self._maybe_announce(prod, r, source=f"offers/{r.get('source', '')}")
        at = r.get("stock") == "In stock"
        prev = self._aod_shadow.get(asin)
        self._aod_shadow[asin] = at
        if prev is None or prev == at:
            return
        page = self.effective_state.get(asin) or "unknown"
        if at:
            self.log.emit(
                f"🛒 OFFER LIST {asin}: at target, {r.get('price')} from "
                f"{r.get('seller')}{' (pre-order)' if r.get('preorder') else ''} (product page says {page})."
                + ("" if live else " Shadow, no ping.")
            )
        else:
            self.log.emit(
                f"🛒 OFFER LIST {asin}: nothing at target now (lowest "
                f"{r.get('aod_lowest') or 'none'}; product page says {page})."
            )

    def _tune_aod_rate(self, limiter, n: int, fail_pct: int) -> None:
        """Steer the offer-list rate on last minute's failure rate. See
        AOD_MAX_PER_SECOND. A minute with under 30 reads says nothing."""
        # Never more than OFFER_PER_PROXY_MAX per live line, so benching
        # lines cannot pile the whole rate onto the few left.
        cap = max(AOD_MIN_PER_SECOND,
                  min(AOD_MAX_PER_SECOND, OFFER_PER_PROXY_MAX * self._offer_live_count()))
        if limiter.rate > cap:
            limiter.rate = cap
            self.log.emit(f"🛒 Offer list capped at {cap:.1f}/s for "
                          f"{self._offer_live_count()} live lines.")
        if n < 30:
            return
        if fail_pct > AOD_BACKOFF_FAIL_PCT and limiter.rate > AOD_MIN_PER_SECOND:
            limiter.rate = max(AOD_MIN_PER_SECOND, limiter.rate / 2)
            self.log.emit(f"🛒 Offer list slowing to {limiter.rate:.1f}/s: "
                          f"{fail_pct}% failed last minute.")
        elif fail_pct < AOD_STEPUP_FAIL_PCT and limiter.rate < cap:
            limiter.rate = min(cap, limiter.rate + 1)
            self.log.emit(f"🛒 Offer list speeding up to {limiter.rate:.1f}/s: "
                          f"{fail_pct}% failed last minute.")

    async def aod_shadow_loop(self) -> None:
        """Read every hot item's offer list alongside the product page and
        LOG what it shows. Never announces. The side-by-side proof promised
        before switching (AOD_PRIMARY_FLAG). Idles while primary is on."""
        limiter = RateLimiter(AOD_SHADOW_PER_SECOND)
        report_at = time.monotonic() + 60
        while self.running:
            if self._aod_primary() or not self.hot_asins or self.checker is None:
                await asyncio.sleep(5)
                continue
            enabled = self._enabled_products() or {}
            spawned = 0
            for asin in sorted(self.hot_asins):
                if not self.running or self._aod_primary():
                    break
                prod = enabled.get(asin)
                if not prod:
                    continue
                try:
                    target = float(prod.get("target_price") or 0)
                except (TypeError, ValueError):
                    target = 0.0
                await limiter.acquire()
                task = asyncio.create_task(self._aod_shadow_one(asin, target, prod))
                self.background_tasks.add(task)
                task.add_done_callback(self.background_tasks.discard)
                spawned += 1
                if time.monotonic() >= report_at:
                    st = self._aod_stats
                    n = st["ok"] + st["failed"]
                    fail_pct = 100 * st["failed"] // max(1, n)
                    self.log.emit(
                        f"🛒 Offer list ({'LIVE' if self._aod_live() else 'shadow'}): "
                        f"{n} reads in the last minute at {limiter.rate:.0f}/s, "
                        f"{fail_pct}% failed"
                        + (", cookies off." if AOD_COOKIES_OFF_FLAG.exists()
                           else f", cookies on ({self._jar_resets} jars renewed).")
                    )
                    self._aod_stats = {"ok": 0, "failed": 0}
                    self._jar_resets = 0
                    report_at = time.monotonic() + 60
                    self._tune_aod_rate(limiter, n, fail_pct)
            if not spawned:
                await asyncio.sleep(5)

    def _restore_oos_clock(self, prod: dict) -> bool:
        """Carry a sold-out state and its clock across a restart.

        Only for a row the last run had confirmed as out of stock. The
        cause of that run is not persisted, so it is taken as a real
        sellout: at worst one extra ping if a reseller held the buy box
        across the restart, against a missed drop if it did not.
        """
        asin = prod.get("asin")
        oos_at = prod.get("oos_since")
        if not asin or oos_at is None or prod.get("effective_state") != "oos":
            return False
        try:
            started = float(oos_at)
        except (TypeError, ValueError):
            return False
        self.oos_since[asin] = started
        self.effective_state[asin] = "oos"
        self._oos_was_real[asin] = True
        self._restored_oos.add(asin)
        return True

    def _maybe_announce(
        self,
        product: dict,
        result: dict,
        source: str,
    ) -> bool:
        """Centralized ping gate. Flipping the latch to 'fired' BEFORE
        any await is the atomic claim that stops concurrent /dp/ +
        wishlist scans from double-firing."""
        asin = product["asin"]
        # A paused item never pings, even from a scan task spawned before
        # it was paused (those used to keep pinging until a restart).
        enabled = self._enabled_products()
        if enabled and asin not in enabled:
            return False
        # Target from the fresh row, so a /settarget or watchlist.txt change
        # reaches scan tasks spawned before it (they held the startup row).
        try:
            target = float(((enabled or {}).get(asin) or product)
                           .get("target_price") or 0)
        except (TypeError, ValueError):
            target = 0.0

        img = result.get("image_url") or ""
        if img:
            new_img = asin not in self._image_cache
            self._image_cache[asin] = img
            if new_img:
                try:
                    IMAGE_CACHE_FILE.write_text(
                        json.dumps(self._image_cache), encoding="utf-8")
                except Exception as e:
                    self.log.emit(f"image cache save error: {e}")

        should, reason = self._should_alert(asin, result, target)
        if not should:
            return False

        # LAST LINE OF DEFENCE ON THE NAME.
        #
        # A ping is public and permanent. If the scrape handed us page
        # furniture instead of a product name (Amazon moved the wishlist
        # title into an attribute and left "Quick View" as the link text,
        # which went out to the server), fall back to the name stored in
        # the database rather than announcing nonsense.
        if not is_real_title(result.get("title") or ""):
            for fallback in (
                (self.latest_result.get(asin) or {}).get("title"),
                product.get("title"),
                (self.wishlist_results.get(asin) or {}).get("title"),
            ):
                if is_real_title(fallback or ""):
                    self.log.emit(
                        f"⚠️ {asin} scraped title was "
                        f"{(result.get('title') or '')[:30]!r}; using the "
                        f"stored name instead."
                    )
                    result = dict(result, title=fallback)
                    break

        # STARTUP SWEEP: no pings until the boot stock list has gone
        # out. The item stays armed; if it's still at target when the
        # list is built, the list latches it "fired" (it's visible on
        # today's list — that IS its announcement).
        # A KNOWN SELLOUT COMING BACK IS NOT A RESTART ARTIFACT. The sweep
        # exists so a restart cannot announce what was already in stock.
        # An item the last run had confirmed sold out, now back, is a real
        # restock; holding it for 3 minutes and then latching it silently
        # would miss the drop outright.
        comeback_after_restart = (
            asin in self._restored_oos and reason.startswith("Restocked")
        )
        if not self._startup_sweep_done and not comeback_after_restart:
            if asin not in self._sweep_held_logged:
                self._sweep_held_logged.add(asin)
                self.log.emit(
                    f"🧹 {asin} at target during startup sweep — held. "
                    f"It will appear in the stock list instead (no ping)."
                )
            return False

        # Atomic claim: fired latch + cooldown stamp, both sync.
        self._set_alert_state(asin, "fired")
        now_epoch = time.time()
        self.last_target_ping_at[asin] = now_epoch
        self._cooldown_logged.discard(asin)

        price_number = float(result.get("price_number") or 0)
        # Remember what we announced — a later ping at this same price
        # is nagging, one at a lower price is real news.
        self.last_pinged_price[asin] = price_number
        self._same_price_logged.discard(asin)
        ts_iso = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        try:
            self.db.save_ping(asin, price_number, ts_iso)
        except Exception as e:
            self.log.emit(f"DB save_ping error: {e}")

        self.log.emit(
            f"🎯 TARGET HIT | {asin} @ {result.get('price') or '-'} "
            f"(target ${target:.2f}) — {reason} (via {source})"
        )
        try:
            self.hit_counted.emit(asin, price_number)
        except Exception:
            pass

        self._fire_target_pings(
            product=product,
            result=result,
            reason=reason,
        )
        return True

    # ------------------------------------------------------------------
    # Per-product /dp/ scan loop
    # ------------------------------------------------------------------

    async def scan_product_forever(
        self,
        product,
        checker,
        proxies,
        stagger: float = 0.0,
    ):
        """One product, one loop, forever. Each product gets its own
        asyncio task — a slow ASIN's timeout doesn't block any other.

        Reads self.scan_session on every iteration so the profile
        rotation loop can swap the underlying session and have every
        running scan task pick up the new session immediately.
        """
        asin = product["asin"]
        # Burst mode: when a product flips OOS → in stock, drop the
        # scan interval to 100ms for 30s to keep stock state fresh
        # in case the user wants to act fast.
        last_stock_oos = False
        burst_until = 0.0

        # Spread this probe across the round trip so the probes for
        # one product do not all hit Amazon at the same instant.
        if stagger > 0:
            await asyncio.sleep(stagger)

        # Consecutive failed reads on THIS probe. Drives the backoff.
        err_streak = 0

        while self.running:
            # A paused item (/untrack, enabled=0) keeps its task but stops
            # reading until it is enabled again. An empty list means the DB
            # read failed, not that everything is paused.
            enabled = self._enabled_products()
            if enabled and asin not in enabled:
                await asyncio.sleep(5)
                continue
            # Reset each pass so a read that raises before assigning
            # cannot be judged by the previous pass's result.
            result = None
            try:
                # FRESHNESS-GATED SOURCE SELECTION.
                #
                # The old code used wishlist data whenever it existed,
                # so an item the crawl kept missing could sit stale for
                # cycles with nothing noticing. Fetching every product
                # itself instead is worse on this box: the wishlist gets
                # all 43 items in 5 page parses, while per-product /dp/
                # needs 43, and with 1 vCPU the parsing starves the
                # event loop (measured: 2.2-2.9 scans/s, 15-20s cadence,
                # 27-46% failing).
                #
                # So: trust the crawl while its data is genuinely fresh,
                # and spend a private fetch only on the items it is
                # actually failing to keep current. Cheap in the common
                # case, and no product can go stale unnoticed.
                seen = self._wishlist_seen.get(asin)
                fresh = (
                    # A HOT item NEVER substitutes the crawl for its own page.
                    # This gate is what made the crawl the only source that ever
                    # ran: while it held any opinion that was not "Unknown", the
                    # fetch below was skipped entirely, so a hot item polled its
                    # cache instead of Amazon and no interval tuning could change
                    # that.
                    #
                    # It cost two drops on 2026-09-28. A wishlist row renders ONE
                    # offer and it is not always the buy box: B0H783FY5Z read
                    # "In stock $199.97" from a reseller row every 30s for half
                    # an hour, above its $55 target so correctly silent, while the
                    # real buy box dropped twice underneath it. The product page
                    # was never asked.
                    #
                    # Cold items still take the cheap path: the crawl covers 10
                    # products per request and they are not worth a fetch each.
                    asin not in self.hot_asins
                    and seen is not None
                    and (time.monotonic() - seen[1]) <= WISHLIST_FRESH_SECONDS
                    # Fresh is not enough: the reading has to SAY something.
                    # Some items (unreleased ones especially) render on the
                    # wishlist with no price, no seller and no availability,
                    # so the crawl reports "Unknown" for them forever. That
                    # is a real observation, but it can never become
                    # "in stock", so trusting it meant those items could
                    # never ping. Their own /dp/ page reads them correctly,
                    # so anything the crawl cannot resolve goes and fetches
                    # for itself.
                    and (seen[0].get("stock") or "").strip()
                    not in ("", "Unknown")
                )

                used_wishlist = False
                raw_results: List[Dict[str, Any]] = []

                if fresh:
                    result = dict(seen[0])
                    proxy_source = result.get("source", "wishlist")
                    used_wishlist = True
                else:
                    idx = self.proxy_indexes.get(asin, 0)
                    if asin in self.cursed_asins:
                        result, raw_results, new_idx = (
                            await checker.check_product_parallel(
                                self.scan_session,
                                asin,
                                proxies,
                                self.is_proxy_available,
                                idx,
                                n_parallel=CURSED_PARALLEL_PROXIES,
                            )
                        )
                    elif asin in self.hot_asins and self._aod_primary():
                        # THE OFFER LIST (aodparse.py, AOD_PRIMARY_FLAG). Sees
                        # Amazon's offer even when a reseller or nobody holds the
                        # buy box. One retry on the next proxy, like _scan_once.
                        try:
                            tgt = float(((self._enabled_products() or {}).get(asin)
                                         or product).get("target_price") or 0)
                        except (TypeError, ValueError, AttributeError):
                            tgt = 0.0
                        raw_results = []
                        for _attempt in range(2):
                            result = await self._read_aod(asin, tgt, checker.rate_limiter)
                            raw_results.append(result)
                            if not self._is_error_result(result):
                                break
                        new_idx = idx
                    else:
                        result, raw_results, new_idx = await self._scan_once(
                            checker, asin, proxies, idx
                        )
                    self.proxy_indexes[asin] = new_idx
                    proxy_source = result.get("source", "direct")

                    # /dp/ health, reported separately in the heartbeat.
                    # A blocked fetch returns in ~85ms where a real one
                    # takes ~1500ms, so counting attempts alone makes a
                    # blocked pool look FASTER than a healthy one.
                    self._dp_attempts += 1
                    if "blocked" in (result.get("stock") or "").lower():
                        self._dp_blocked += 1

                    for r in raw_results:
                        src = r.get("source", "direct")
                        self.update_proxy_stats(src, r["stock"])
                        self.evaluate_proxy_cooldown(src)

                    # Own fetch failed and the crawl has something, even
                    # if stale: stale beats blind.
                    # A HOT item never falls back to crawl data. It would be
                    # announcing a reseller row instead of the buy box, which
                    # is the bug this whole change exists to kill. A failed
                    # fetch just means retry, in HOT_SCAN_INTERVAL.
                    if (self._is_error_result(result)
                            and asin not in self.hot_asins
                            and asin in self.wishlist_results):
                        result = dict(self.wishlist_results[asin])
                        proxy_source = f"{result.get('source', 'wishlist')}/stale"
                        raw_results = []
                        used_wishlist = True

                # Throughput counters for the per-minute heartbeat. A
                # fresh crawl read is the intended fast path, NOT a
                # failure; only falling back to stale data counts as one.
                self._scan_count += 1
                if fresh:
                    self._scan_from_crawl += 1
                    good_read = True
                elif used_wishlist:
                    self._scan_errors += 1
                    good_read = False
                else:
                    # Our own fetch. Only counts if it actually came back
                    # with something: a captcha is not an observation.
                    good_read = not self._is_error_result(result)
                if good_read:
                    now_good = time.monotonic()
                    prev_good = self._last_good_scan.get(asin)
                    if prev_good is not None:
                        gap = now_good - prev_good
                        prev_gap = self._good_gap.get(asin)
                        # EMA, so one slow cycle does not dominate the
                        # reported figure and one fast one cannot hide a
                        # product that is usually starving.
                        self._good_gap[asin] = (
                            gap if prev_gap is None
                            else prev_gap * 0.7 + gap * 0.3
                        )
                    self._last_good_scan[asin] = now_good

                self.update_asin_stats(asin, [result] if raw_results == [] else raw_results)
                self.evaluate_asin_cursed(asin)

                if not used_wishlist:
                    self._record_health(self._is_healthy_response(result))

                # Skip DB write + UI emit when nothing changed. Skip
                # DB writes on transient error states so the table
                # keeps showing last known good values.
                result_stock_lower = (result.get("stock") or "").lower()
                is_error_state = (
                    "timeout" in result_stock_lower
                    or "network error" in result_stock_lower
                    or "connection error" in result_stock_lower
                    or "blocked" in result_stock_lower
                    or "captcha" in result_stock_lower
                    or result_stock_lower.startswith("http")
                    or "all sources cooling down" in result_stock_lower
                )

                result_key = (
                    result.get("title", ""),
                    result.get("price", ""),
                    result.get("stock", ""),
                )
                if self.last_results.get(asin) != result_key:
                    if not is_error_state:
                        self.last_results[asin] = result_key
                        self.db.update_result(
                            asin,
                            result["title"],
                            result["price"],
                            result["price_number"],
                            result["stock"],
                            result["timestamp"],
                        )
                    self.product_updated.emit({**product, **result})

                # Per-scan log line, throttled: always log when the
                # result changed, otherwise at most once per 30s per
                # ASIN. Unthrottled, 20+ products at sub-second
                # intervals push 40+ identical lines/sec through the
                # Qt log widget for zero information.
                log_key = (result.get("price", ""), result.get("stock", ""))
                now_mono = time.monotonic()
                prev_log = self._scan_log_state.get(asin)
                if (
                    prev_log is None
                    or prev_log[0] != log_key
                    or now_mono - prev_log[1] >= 30
                ):
                    self._scan_log_state[asin] = (log_key, now_mono)
                    self.log.emit(
                        f"{asin} | {result['price'] or '-'} | "
                        f"{result['stock']} | {proxy_source} | "
                        f"{result['title'][:60]}"
                    )

                # Burst mode trigger — uses raw observation, not the
                # hysteresis-confirmed effective state, so a single
                # OOS → in_stock flip fires burst mode immediately.
                obs_category = self._categorize(
                    asin, result, float(product.get("target_price") or 0)
                )
                is_real_in_stock = obs_category == "in_stock"
                if last_stock_oos and is_real_in_stock:
                    burst_until = time.monotonic() + 30
                    self.log.emit(f"BURST MODE on {asin} for 30s (OOS → In Stock)")
                last_stock_oos = obs_category == "oos"

                # Stock-ping decision: when the result came from the
                # crawl, the wishlist scanner is the canonical source and
                # already called _maybe_announce for it. Announcing again
                # here would double the hysteresis counters without
                # adding signal, so only our OWN fetches announce here.
                if not used_wishlist:
                    self._maybe_announce(
                        product, result,
                        source=f"{result.get('via', 'dp')}/{proxy_source}"
                    )

            except Exception as e:
                self.log.emit(f"ERROR {asin}: {e}")

            try:
                failed = result is None or self._is_error_result(result)
            except Exception:
                failed = True
            err_streak = err_streak + 1 if failed else 0

            if time.monotonic() < burst_until and not failed:
                await asyncio.sleep(0.1)
            elif failed and self.hot_asins and asin in self.hot_asins:
                # A blocked read returns in ~85ms. Without this a hot
                # probe re-fires instantly and three of them per item
                # become a storm that gets the pool blocked harder.
                await asyncio.sleep(min(
                    HOT_ERROR_BACKOFF_MAX,
                    HOT_ERROR_BACKOFF_BASE * (2 ** min(err_streak - 1, 6)),
                ))
            elif self.hot_asins and asin not in self.hot_asins:
                # COLD, and this is checked BEFORE cursed and crawl-blind
                # on purpose. Both of those branches poll FASTER than
                # normal to dig an item out of a bad state, and a cold
                # item is not worth digging out.
                #
                # Measured the hard way: with this test placed after
                # them, three cold items that were cursed took 1052 of
                # ~1140 /dp/ reads in four minutes, 92% of the budget,
                # and starved the 13 hot items down to one read every
                # 32s. Tier decides first; only then does state.
                await asyncio.sleep(COLD_SCAN_INTERVAL)
            elif asin in self.cursed_asins:
                await asyncio.sleep(CURSED_SCAN_INTERVAL)
            elif self._is_crawl_blind(asin):
                # Checked AFTER burst so a flip to in-stock still polls
                # at 100ms. This only slows the idle case, where every
                # fetch was landing on an item the crawl already cannot
                # describe and Amazon is increasingly refusing to serve.
                await asyncio.sleep(DP_BACKOFF_SECONDS)
            elif self.hot_asins:
                await asyncio.sleep(HOT_SCAN_INTERVAL)
            else:
                await asyncio.sleep(self._read_interval())

    # ------------------------------------------------------------------
    # Wishlist HTTP scanner
    # ------------------------------------------------------------------

    def _process_wishlist_results(
        self,
        results: Dict[str, Dict[str, Any]],
        source: str,
    ) -> None:
        """Shared post-processing for the wishlist HTTP fan-out.
        Runs _maybe_announce for every enabled tracked ASIN — the gate
        + state machine handle dedup, so it's safe to call on every
        result from every probe.

        Safe to call concurrently from multiple tasks — only mutations
        are dict updates (atomic in CPython single-thread async) and
        task spawns.
        """
        if not results:
            return

        if self.notifier is not None and self.discord_session is not None:
            # Cached enabled-products snapshot (5s TTL) — this method
            # runs on every wishlist probe (~13x/sec); a fresh SQLite
            # query each time was pure waste.
            enabled_by_asin = self._enabled_products()
            for ai, dat in results.items():
                prod = enabled_by_asin.get(ai)
                if prod is None:
                    continue
                # HOT items are decided by their own product page and
                # nothing else. A wishlist row renders ONE offer, which
                # is not always the buy box: a reseller row at $199.97
                # masked two real drops on B0H783FY5Z. The crawl still
                # covers cold items, and still fills wishlist_results so
                # the stock list and digest stay complete.
                if ai in self.hot_asins:
                    continue
                self._maybe_announce(
                    prod, dict(dat), source=f"wishlist/{source}"
                )

        # MERGE this fetch into the rolling view instead of replacing.
        # Amazon may return only a subset of the list per fetch; a plain
        # assignment would momentarily drop the missing items and shove
        # them back onto the WAF-blocked /dp/ path. Keep every item seen
        # within WISHLIST_MERGE_TTL_SECONDS.
        now_mono = time.monotonic()
        for ai, dat in results.items():
            self._wishlist_seen[ai] = (dict(dat), now_mono)
        cutoff = now_mono - WISHLIST_MERGE_TTL_SECONDS
        self._wishlist_seen = {
            ai: (dat, ts)
            for ai, (dat, ts) in self._wishlist_seen.items()
            if ts >= cutoff
        }
        self.previous_wishlist_results = self.wishlist_results
        self.wishlist_results = {
            ai: dat for ai, (dat, ts) in self._wishlist_seen.items()
        }

    async def _fetch_wishlist_url(
        self,
        url: str,
        proxy: Optional[str],
    ) -> Tuple[Dict[str, Dict[str, Any]], str, str]:
        """Low-level wishlist GET to an arbitrary URL (so we can pass a
        cache-busted variant and the paginated 'show more' URLs).
        Returns (results_dict, status_message, next_page_url). The last
        value is the relative 'load more' URL for the next page, or ''
        if this is the final page.
        """
        if self.scan_session is None or self.wishlist_scanner is None:
            return {}, "no session", ""

        # The paginated /slv/items fragments are an XHR endpoint; the
        # main list page is a normal navigation. Send the headers each
        # one expects.
        is_more = "/slv/items" in url
        headers = {
            "Accept": (
                "text/html,*/*;q=0.9" if is_more else
                "text/html,application/xhtml+xml,application/xml;q=0.9,"
                "image/avif,image/webp,*/*;q=0.8"
            ),
            "Accept-Language": "en-CA,en;q=0.9,en-US;q=0.8",
            "Cache-Control": "no-cache",
            "Pragma": "no-cache",
            "Referer": self.wishlist_scanner.wishlist_url(),
            "Sec-Fetch-Site": "same-origin",
            "Sec-Fetch-Mode": "cors" if is_more else "navigate",
            "Sec-Fetch-Dest": "empty" if is_more else "document",
            "DNT": "1",
        }
        if is_more:
            headers["X-Requested-With"] = "XMLHttpRequest"
        else:
            headers["Sec-Fetch-User"] = "?1"
            headers["Upgrade-Insecure-Requests"] = "1"

        if self._is_rotating(proxy):
            # Same finding as fetch_product: through the rotating IPv6
            # gateway a hand-built header block is ~97% blocked while
            # letting curl_cffi's Chrome impersonation speak for itself
            # is 0%. Keep only what actually changes the response.
            headers = {"Accept-Language": "en-CA,en;q=0.9,en-US;q=0.8"}
            if is_more:
                headers["X-Requested-With"] = "XMLHttpRequest"
        try:
            # A rotating gateway needs its own connection per request or
            # every page of the crawl comes from the same exit IP, which
            # Amazon throttles within a couple of requests.
            async with self._session_for(proxy) as session:
                r = await session.get(
                    url,
                    headers=headers,
                    proxy=proxy,
                    timeout=(ROTATING_TIMEOUT_SECONDS
                             if self._is_rotating(proxy)
                             else HTTP_TIMEOUT_SECONDS + 4),
                    allow_redirects=True,
                )
            if r.status_code >= 400:
                return {}, f"HTTP {r.status_code}", ""
            html = r.text or ""
            html_lower = html.lower()
            if "captcha" in html_lower or "robot check" in html_lower:
                return {}, "Blocked/Captcha", ""
            return (
                self.wishlist_scanner.parse_wishlist(html),
                "",
                extract_show_more_url(html),
            )
        except Exception as e:
            err = str(e).lower()
            if "timed out" in err or "timeout" in err:
                return {}, "Timeout", ""
            if "could not resolve" in err or "connection" in err:
                return {}, "Connection error", ""
            return {}, "Network error", ""

    async def wishlist_http_scanner_forever(
        self,
        proxies: List[Optional[str]],
    ) -> None:
        """Paginated HTTP wishlist crawler — the primary stock detector.

        Amazon only server-renders the first ~10 items of a wishlist and
        lazy-loads the rest, so a single fetch misses everything past the
        first page. Each cycle this walks the full "show more" chain
        (page 1 → page 2 → ... via the paginationToken) through the
        rotating proxy pool, cache-busting every request, and merges each
        page into the rolling view (WISHLIST_MERGE_TTL_SECONDS) so a
        page that gets momentarily blocked keeps its last-known data.

        Stops each crawl as soon as a page adds no new ASINs (the token
        wraps and re-serves once the list is exhausted) or the page cap
        is hit. Every page gets a few proxy retries before we skip it
        for the cycle.

        Wishlist must be public for this to work (no auth headers).
        """
        if self.wishlist_scanner is None:
            return

        rotation: List[Optional[str]] = list(proxies) if proxies else [None]
        if not rotation:
            rotation = [None]

        self.log.emit(
            f"HTTP wishlist crawler launching: {len(rotation)} proxies, "
            f"paginated full-list walk (up to {WISHLIST_MAX_PAGES} "
            f"pages/cycle)."
        )

        domain = self.wishlist_scanner.amazon_domain
        proxy_idx = 0

        def next_proxy() -> Optional[str]:
            nonlocal proxy_idx
            for _ in range(len(rotation)):
                p = rotation[proxy_idx % len(rotation)]
                proxy_idx += 1
                if p is None or self.is_proxy_available(proxy_label_from_url(p)):
                    return p
            # everything cooling down — just return the next one
            p = rotation[proxy_idx % len(rotation)]
            proxy_idx += 1
            return p

        async def fetch_page(page_url: str):
            """Fetch one wishlist page, retrying across a few proxies.
            Returns (parsed_items | None, next_page_url)."""
            for _try in range(WISHLIST_PAGE_RETRIES):
                if not self.running:
                    return None, ""
                proxy = next_proxy()
                cb = int(time.time() * 1000)
                sep = "&" if "?" in page_url else "?"
                parsed, status, more = await self._fetch_wishlist_url(
                    f"{page_url}{sep}_={cb}", proxy
                )
                if not status:
                    return parsed, more
            return None, ""  # blocked after retries — merge+TTL covers it

        async def discover():
            """Sequential walk of the show-more chain. Returns the list
            of page URLs that contributed items + the set of ASINs seen."""
            url = self.wishlist_scanner.wishlist_url()
            page_urls: List[str] = []
            seen: set = set()
            for _page in range(WISHLIST_MAX_PAGES):
                parsed, more = await fetch_page(url)
                if parsed is None:
                    break
                self._process_wishlist_results(parsed, source="crawl")
                new = set(parsed.keys()) - seen
                if new:
                    page_urls.append(url)
                seen |= set(parsed.keys())
                if not more or not new:
                    break
                url = (domain + more) if more.startswith("/") else more
            return page_urls, seen

        async def fetch_parallel(page_urls: List[str]):
            """Fetch all known pages concurrently (one proxy each), merge."""
            async def one(u):
                parsed, _more = await fetch_page(u)
                if parsed:
                    self._process_wishlist_results(parsed, source="crawl-par")
                    return set(parsed.keys())
                return set()
            got = await asyncio.gather(*[one(u) for u in page_urls])
            seen: set = set()
            for s in got:
                seen |= s
            return seen

        last_discovery = 0.0


        while self.running:
            cycle_start = time.monotonic()
            try:
                need_discovery = (
                    not self._wl_page_urls
                    or cycle_start - last_discovery >= WISHLIST_REDISCOVER_SECONDS
                )
                if need_discovery:
                    page_urls, seen = await discover()
                    if page_urls:
                        self._wl_page_urls = page_urls
                        # Baseline coverage from the authoritative walk.
                        self._last_crawl_items = len(seen)
                    last_discovery = cycle_start
                    mode = "seq"
                else:
                    seen = await fetch_parallel(self._wl_page_urls)
                    mode = "par"
                    # Coverage collapsed → tokens likely went stale; force a
                    # fresh sequential discovery on the next cycle.
                    if (
                        self._last_crawl_items
                        and len(seen) < self._last_crawl_items * 0.5
                    ):
                        self._wl_page_urls = []

                self._last_crawl_pages = len(self._wl_page_urls)
                if seen:
                    now_mono = time.monotonic()
                    # Cycle time IS the ping latency: the crawl calls the
                    # ping gate for every item on every cycle, so an item
                    # can go unnoticed for at most one cycle. Track it as
                    # a smoothed figure and report it, because it is the
                    # single number that decides how late a ping can be.
                    cyc = now_mono - cycle_start
                    self._crawl_cycle_ms = (
                        cyc * 1000 if self._crawl_cycle_ms is None
                        else self._crawl_cycle_ms * 0.7 + cyc * 1000 * 0.3
                    )
                    if now_mono - getattr(self, "_last_crawl_log", 0) >= WISHLIST_CRAWL_LOG_SECONDS:
                        self._last_crawl_log = now_mono
                        self.log.emit(
                            f"🧭 Wishlist crawl [{mode}]: {len(seen)} items "
                            f"across {self._last_crawl_pages} page(s), "
                            f"cycle {self._crawl_cycle_ms:.0f}ms "
                            f"(= worst-case ping delay)."
                        )
            except Exception as e:
                self.log.emit(f"Wishlist crawl error: {e}")

            elapsed = time.monotonic() - cycle_start
            if time.monotonic() < self._wishlist_burst_until:
                # A targeted item is one confirming read away — crawl hard
                # so effective state flips (and the ping fires) fast.
                await asyncio.sleep(WISHLIST_BURST_SLEEP)
            else:
                await asyncio.sleep(
                    max(WISHLIST_CYCLE_MIN_SLEEP, WISHLIST_CYCLE_SECONDS - elapsed)
                )

    # ------------------------------------------------------------------
    # Background helpers
    # ------------------------------------------------------------------

    async def keepalive_loop(self, domain: str) -> None:
        """Background heartbeat to keep an HTTP/2 (or HTTP/3) connection
        to amazon's edge pre-established on self.scan_session.

        curl_cffi pools connections within a session. An idle pool
        eventually times out at the TCP/QUIC layer, forcing a fresh
        TLS handshake on the next request — ~50-150ms on the critical
        path of a hit ping. A periodic lightweight GET keeps the pool
        warm so real scans always reuse it.
        """
        await asyncio.sleep(10)
        while self.running:
            try:
                if self.scan_session is None:
                    await asyncio.sleep(KEEPALIVE_INTERVAL_SECONDS)
                    continue
                try:
                    await self.scan_session.get(
                        f"{domain.rstrip('/')}/robots.txt",
                        timeout=5,
                        headers={
                            "Accept": "text/plain,*/*;q=0.8",
                            "Alt-Used": urlparse(domain).hostname or "www.amazon.com",
                        },
                        allow_redirects=False,
                    )
                except Exception:
                    pass
            except Exception as e:
                self.log.emit(f"Keepalive error: {e}")
            await asyncio.sleep(KEEPALIVE_INTERVAL_SECONDS)

    async def stats_logger(self):
        """One compact heartbeat per minute instead of the old per-proxy
        and per-ASIN dumps.

        Those dumps were the bulk of the 859MB log and nobody reads them
        live. What actually matters is a single number: how often each
        tracked product is getting re-checked. That is the figure that
        decides whether a drop is caught or missed, so it is the figure
        we print. The underlying counters still run because proxy
        cooldown and cursed-ASIN detection depend on them.
        """
        while self.running:
            await asyncio.sleep(SCAN_RATE_LOG_SECONDS)
            try:
                scans = self._scan_count
                errs = self._scan_errors
                self._scan_count = 0
                crawl = self._scan_from_crawl
                self._scan_errors = 0
                self._scan_from_crawl = 0
                dp_att = self._dp_attempts
                dp_blk = self._dp_blocked
                self._dp_attempts = 0
                self._dp_blocked = 0

                tracked = len(self._enabled_products()) or 1
                in_stock = sum(
                    1 for v in self.effective_state.values() if v == "in_stock"
                )

                # Report the DISTRIBUTION of freshness, not a fleet mean.
                #
                # The old line divided total scans by product count. That
                # was actively misleading twice over. A captcha returns in
                # ~85ms where a real page takes ~1500ms, so a blocked pool
                # spins the loop faster and scored BETTER. And a mean hides
                # starvation: 16 items can sit minutes behind while the
                # average still reads "every 0.9s" because the other 28 are
                # healthy. That is precisely the state in which pings were
                # arriving 2-3 minutes late while this line looked great.
                #
                # So: report the median product, the worst product, and how
                # many are genuinely behind. The worst number is the one
                # that decides whether a drop is caught.
                # TIER-AWARE, because otherwise this line lies the other
                # way. Once 30 of 48 products became cold on purpose at a
                # 90s interval, "median 90.0s" and "30/48 over 20s
                # behind" were both true and both meaningless: the cold
                # items are SUPPOSED to be 90s stale. Reporting them as
                # starvation buried the one number that matters, which is
                # whether a HOT item has gone quiet.
                #
                # So freshness is measured over the hot tier only, and the
                # cold tier is reported separately as a count. With no
                # hot.txt every product is hot and this is the old
                # behaviour exactly.
                now_mono = time.monotonic()
                enabled_all = list(self._enabled_products())
                measured = ([a for a in enabled_all if a in self.hot_asins]
                            if self.hot_asins else enabled_all)
                ages = sorted(
                    (now_mono - self._last_good_scan[a], a)
                    for a in measured
                    if a in self._last_good_scan
                )
                crawl_pct = (crawl / scans * 100) if scans else 0.0
                err_pct = (errs / scans * 100) if scans else 0.0
                dp_blk_pct = (dp_blk / dp_att * 100) if dp_att else 0.0

                # NOTE: stats_writer.py scrapes "checked every Xs (Y/s)"
                # out of this line to feed the public portfolio monitor,
                # so that fragment has to survive verbatim. It now carries
                # honest numbers: the MEDIAN product's freshness rather
                # than a fleet mean, and good scans per second rather than
                # total attempts.
                good_rate = max(scans - errs, 0) / SCAN_RATE_LOG_SECONDS
                gaps = sorted(
                    self._good_gap[a]
                    for a in measured
                    if a in self._good_gap
                )
                cold_n = len(enabled_all) - len(measured)
                if ages:
                    # Typical refresh INTERVAL, not age-since-last-read.
                    med = gaps[len(gaps) // 2] if gaps else 0.0
                    worst_age, worst_asin = ages[-1]
                    behind = sum(
                        1 for age, _ in ages if age >= STALE_PRODUCT_SECONDS
                    )
                    label = "hot " if self.hot_asins else ""
                    freshness = (
                        f"checked every {med:.1f}s ({good_rate:.1f}/s) | "
                        f"{label}worst {worst_age:.0f}s ({worst_asin})"
                    )
                    if behind:
                        freshness += (
                            f" | ⚠ {behind}/{len(ages)} {label}over "
                            f"{STALE_PRODUCT_SECONDS:.0f}s behind"
                        )
                    if cold_n:
                        freshness += f" | +{cold_n} cold"
                else:
                    freshness = f"checked every 0.0s ({good_rate:.1f}/s)"

                # Rotating-gateway pressure. The plan sells THREADS, so
                # peak concurrency is the number that decides whether the
                # gateway starts refusing us. Only shown when in use.
                rot = ""
                if self.rotating_proxies and self._rot_peak:
                    rot = (f" | rot peak {self._rot_peak}/"
                           f"{ROTATING_MAX_CONCURRENT}")
                    if self._rot_waited:
                        rot += f", {self._rot_waited} queued"
                self._rot_peak = self._rot_inflight
                self._rot_waited = 0

                self.log.emit(
                    f"⚡ {tracked} tracked, {in_stock} in stock | "
                    f"{freshness} | {crawl_pct:.0f}% crawl, "
                    f"{100 - crawl_pct:.0f}% own | /dp/ "
                    f"{dp_att / SCAN_RATE_LOG_SECONDS:.1f}/s, "
                    f"{dp_blk_pct:.0f}% blocked | {err_pct:.1f}% stale{rot}"
                )
            except Exception as e:
                self.log.emit(f"Scan-rate log error: {e}")

    # ------------------------------------------------------------------
    # Daily digest
    # ------------------------------------------------------------------

    def _build_digest_items(self) -> list:
        """Collect every enabled watchlist item whose hysteresis-
        confirmed state is in-stock (sold by Amazon). Freshest data
        wins: live wishlist result first, DB row as fallback."""
        items = []
        for prod in self.db.get_products():
            if not int(prod.get("enabled", 1)):
                continue
            asin = prod["asin"]
            if self.effective_state.get(asin) != "in_stock":
                continue
            live = (
                self.wishlist_results.get(asin)
                or self.latest_result.get(asin)
                or {}
            )
            url = live.get("url") or (
                self.checker.product_url(asin)
                if self.checker
                else f"https://www.amazon.ca/dp/{asin}"
            )
            if live:
                price = live.get("price") or ""
                price_number = live.get("price_number")
            else:
                price = prod.get("last_price") or ""
                price_number = prod.get("last_price_number")
            items.append({
                "asin": asin,
                "title": live.get("title") or prod.get("title") or asin,
                "price": price,
                "price_number": (
                    float(price_number) if price_number is not None else None
                ),
                "url": with_affiliate_tag(url),
                "image_url": live.get("image_url") or self._image_cache.get(asin, ""),
                "target": float(prod.get("target_price") or 0),
            })
        items.sort(key=lambda it: (it["title"] or "").lower())
        return items

    def _latch_at_target(self, items: list) -> int:
        """Latch every at-target in-stock item as 'fired' so it can't
        ping — an item already in stock at/below target isn't a fresh
        drop worth an @role. Genuinely new events (a ≥1h OOS comeback,
        or the price re-entering the target zone from >5% above) re-arm
        it as usual. Returns how many were newly latched."""
        latched = 0
        for it in items:
            target = it.get("target") or 0
            pn = it.get("price_number")
            if (
                target > 0
                and pn is not None
                and pn <= target
                and self.alert_state.get(it["asin"]) != "fired"
            ):
                self._set_alert_state(it["asin"], "fired")
                # Appearing on the stock list IS this item's
                # announcement — record price + time so the same-price
                # rule treats it exactly like a ping. A later drop
                # below this price still fires immediately.
                asin = it["asin"]
                self.last_pinged_price[asin] = float(pn)
                if asin not in self.last_target_ping_at:
                    self.last_target_ping_at[asin] = time.time()
                # PERSIST it: in-memory only would mean the next restart
                # forgets what we announced and re-opens the nag window.
                try:
                    self.db.save_ping(
                        asin,
                        float(pn),
                        datetime.fromtimestamp(
                            self.last_target_ping_at[asin]
                        ).strftime("%Y-%m-%d %H:%M:%S"),
                    )
                except Exception as e:
                    self.log.emit(f"DB latch-announce save error: {e}")
                latched += 1
        return latched

    def _send_digest(self) -> None:
        """Build + send the stock-list message (the 24h list), latch
        every at-target item on it, persist price history for the
        (was $X) markers, and stamp last_digest_at."""
        items = self._build_digest_items()
        latched = self._latch_at_target(items)

        # Price history from the previous list → (was $X).
        try:
            prev_prices = {
                k: float(v)
                for k, v in json.loads(
                    self.db.get_setting("digest_prices") or "{}"
                ).items()
            }
        except Exception:
            prev_prices = {}

        if self.discord_session is not None:
            for n in (self.notifier, self.secondary_notifier, self.bot):
                if n is None:
                    continue
                self._spawn_send(
                    lambda n=n, i=[dict(x) for x in items], p=dict(prev_prices):
                        n.send_digest(self.discord_session, items=i, prev_prices=p),
                    "stock list",
                )

        try:
            self.db.set_setting("digest_prices", json.dumps({
                it["asin"]: it["price_number"]
                for it in items
                if it.get("price_number") is not None
            }))
        except Exception as e:
            self.log.emit(f"Digest price-history save error: {e}")
        self.db.set_setting("last_digest_at", str(time.time()))

        # Safety: keep the gate open (startup opens it; this is a no-op
        # once live, but guards a fresh-install first-send path).
        self._startup_sweep_done = True
        self.log.emit(
            f"📦 Stock list sent (24h) — {len(items)} purchasable "
            f"item(s), {latched} at-target item(s) latched (no ping)."
        )

    async def daily_digest_loop(self) -> None:
        """Startup housekeeping → 24h stock list.

        Phase 1 (every boot): wait DIGEST_STARTUP_WARMUP_SECONDS while
        the scanners do a full pass, then latch at-target in-stock items
        (so they can't false-ping) and open the ping gate — WITHOUT
        sending a Discord message. This is why restarting to deploy
        updates no longer spams the channel with a fresh stock list.

        Phase 2: send the stock list only when DIGEST_INTERVAL_SECONDS
        has elapsed since the last one (persisted as last_digest_at), so
        the list is a true once-per-24h post, independent of restarts.
        A fresh install (no last_digest_at) posts one shortly after boot
        to establish the baseline.
        """
        started = time.monotonic()
        while self.running and (
            time.monotonic() - started < DIGEST_STARTUP_WARMUP_SECONDS
        ):
            await asyncio.sleep(1)
        if not self.running:
            return

        # Startup housekeeping: latch + open the gate, but do NOT send.
        try:
            items = self._build_digest_items()
            latched = self._latch_at_target(items)
            self.log.emit(
                f"🧹 Startup sweep complete — {len(items)} item(s) in "
                f"stock, {latched} at-target latched (no ping). Boot "
                f"stock-list suppressed; it posts on the 24h schedule."
            )
        except Exception as e:
            self.log.emit(f"Startup latch error: {e}")
        finally:
            # Always open the gate so target hunting goes live even if
            # the latch pass hit an error.
            self._startup_sweep_done = True

        while self.running:
            await asyncio.sleep(60)
            try:
                try:
                    last = float(self.db.get_setting("last_digest_at") or 0)
                except (TypeError, ValueError):
                    last = 0.0
                if time.time() - last >= DIGEST_INTERVAL_SECONDS:
                    self._send_digest()
            except Exception as e:
                self.log.emit(f"Digest loop error: {e}")

    async def cookie_reset_loop(self):
        """Clear the scan session's accumulated cookies periodically.
        Prevents Amazon's WAF from fingerprinting us as a long-running
        session bouncing between IPs."""
        while self.running:
            await asyncio.sleep(COOKIE_RESET_SECONDS)
            if not self.running:
                return
            try:
                if self.scan_session is not None:
                    self.scan_session.cookies.clear()
                    self.log.emit("Cookies cleared — session looks fresh to WAF.")
            except Exception as e:
                self.log.emit(f"Cookie clear failed: {e}")

    async def profile_rotation_loop(self):
        """Adaptive TLS-profile rotation. Rotates when healthy-ASIN
        fail rate degrades past ROTATION_FAIL_THRESHOLD over a rolling
        window, or after ROTATION_MAX_PROFILE_SECONDS as a safety net."""
        last_rotation_ts = time.monotonic()
        while self.running:
            await asyncio.sleep(ROTATION_CHECK_INTERVAL)
            if not self.running:
                return

            time_on_profile = time.monotonic() - last_rotation_ts
            if time_on_profile < ROTATION_COOLDOWN_SECONDS:
                continue

            total, fail_rate = self._health_stats()
            should_rotate = False
            reason = ""
            if total >= ROTATION_MIN_SAMPLES and fail_rate >= ROTATION_FAIL_THRESHOLD:
                should_rotate = True
                reason = (
                    f"healthy-ASIN fail rate {int(fail_rate * 100)}% "
                    f"over {total} recent scans"
                )
            elif time_on_profile >= ROTATION_MAX_PROFILE_SECONDS:
                should_rotate = True
                reason = f"max profile duration ({int(time_on_profile)}s)"

            if not should_rotate:
                continue

            try:
                next_idx = (self._profile_index + 1) % len(IMPERSONATE_PROFILES)
                next_profile = IMPERSONATE_PROFILES[next_idx]
                current_profile = IMPERSONATE_PROFILES[self._profile_index]
                self.log.emit(
                    f"Rotating TLS profile: {current_profile} → {next_profile} ({reason})"
                )

                new_session = AsyncSession(
                    impersonate=next_profile,
                    max_clients=HTTP_CONCURRENCY,
                )
                await new_session.__aenter__()
                old_session = self.scan_session
                self.scan_session = new_session
                self._profile_index = next_idx

                # Drain window — let in-flight requests on the old
                # session finish before closing it.
                await asyncio.sleep(5)
                if old_session is not None:
                    try:
                        await old_session.__aexit__(None, None, None)
                    except Exception:
                        pass

                self.health_events.clear()
                last_rotation_ts = time.monotonic()
            except Exception as e:
                self.log.emit(f"Profile rotation error: {e}")

    # ------------------------------------------------------------------
    # Main entry point
    # ------------------------------------------------------------------

    async def run_async(self):
        self.running = True
        self.status.emit("Running")

        # Sync the products table to watchlist.txt if the file exists.
        # Lets users manage the product list via a plaintext editor
        # in addition to the GUI — edits take effect on next start.
        try:
            added, removed, updated = self.db.sync_from_watchlist()
            if added or removed or updated:
                self.log.emit(
                    f"watchlist.txt sync: +{added} added, "
                    f"-{removed} removed, ~{updated} target updated"
                )
        except Exception as e:
            self.log.emit(f"watchlist.txt sync error: {e}")

        # ==============================================================
        # STARTUP STATE REHYDRATION — the anti-restart-spam guarantee.
        #
        # Rule: after a restart, NOTHING pings just because the bot came
        # back up. The STARTUP SWEEP is the primary guard: pings are
        # impossible until the boot stock list is sent, and everything
        # at target on that list gets latched from LIVE data (see
        # _send_digest). Rehydration only restores:
        #   1. Persisted armed/fired latches (products.alert_state).
        #   2. The last ping timestamp (products.last_pinged_at) so the
        #      re-ping cooldown spans restarts.
        #   3. Sold-out items keep their state and clock (2026-10-02, see
        #      _restore_oos_clock). Everything else starts clean: no
        #      effective_state, and any stray oos_since is wiped.
        # ==============================================================
        try:
            products = self.db.get_products()
            restored = 0
            cleared_clocks = 0
            kept_clocks = 0
            for prod in products:
                asin = prod["asin"]

                latch = prod.get("alert_state")
                if latch in ("armed", "fired"):
                    self.alert_state[asin] = latch
                    restored += 1

                # Last announced price — without this the same-price
                # rule would forget across restarts and every deploy
                # would re-open the nag window.
                lpp = prod.get("last_pinged_price")
                if lpp is not None:
                    try:
                        self.last_pinged_price[asin] = float(lpp)
                    except (TypeError, ValueError):
                        pass

                lpa = prod.get("last_pinged_at")
                if lpa:
                    try:
                        self.last_target_ping_at[asin] = datetime.strptime(
                            lpa, "%Y-%m-%d %H:%M:%S"
                        ).timestamp()
                    except (ValueError, TypeError):
                        pass

                if self._restore_oos_clock(prod):
                    kept_clocks += 1
                elif prod.get("oos_since") is not None:
                    try:
                        self.db.save_oos_since(asin, None)
                    except Exception as e:
                        self.log.emit(f"DB clear oos_since error: {e}")
                    cleared_clocks += 1

            self.log.emit(
                f"State rehydrated: {restored} alert latches restored, "
                f"{cleared_clocks} OOS clocks reset, {kept_clocks} sold-out "
                f"clocks kept. Startup sweep begins "
                f"— no pings until the boot stock list is sent."
            )
        except Exception as e:
            self.log.emit(f"DB state rehydration error: {e}")

        try:
            settings = self.db.get_settings()
            domain = settings.get("amazon_domain", "https://www.amazon.ca")
            notifier = DiscordNotifier(settings.get("discord_webhook", ""))

            proxies = load_proxies()
            # Snapshot for the seller-verification fetches, which run
            # outside the per-product loops and need their own rotation.
            self.scan_proxies = list(proxies)
            self.log.emit(f"HTTP checker loaded {len(proxies)} source(s).")

            # HOT tier. Loaded before the pools so the split is the first
            # thing in the log: it decides where every request goes.
            self.hot_asins = load_hot_asins()
            if self.hot_asins:
                enabled = set((self._enabled_products() or {}).keys())
                hot_live = self.hot_asins & enabled if enabled else self.hot_asins
                cold = (enabled - self.hot_asins) if enabled else set()
                self.log.emit(
                    f"🔥 Tiers: {len(hot_live)} HOT (every ~{HOT_SCAN_INTERVAL:.1f}s), "
                    f"{len(cold)} cold (every {COLD_SCAN_INTERVAL:.0f}s). "
                    f"The /dp/ budget goes to the hot list."
                )
                missing = self.hot_asins - enabled if enabled else set()
                if missing:
                    self.log.emit(
                        f"⚠️ hot.txt lists {len(missing)} ASIN(s) not in the "
                        f"watchlist: {', '.join(sorted(missing))}"
                    )
            else:
                self.log.emit(
                    "🔥 No hot.txt — every product is hot (no tiering)."
                )

            # Optional rotating-gateway pool.
            self.rotating_proxies = load_rotating_proxies()
            self._page_pool = load_rotating_proxies(PAGE_PROXY_FILE)
            self._offer_pool = load_rotating_proxies(OFFER_PROXY_FILE)
            # A per-job line must also count as rotating (fresh session per
            # request, exempt from cooldown), so it joins the main pool too.
            for _p in self._page_pool + self._offer_pool:
                if _p not in self.rotating_proxies:
                    self.rotating_proxies.append(_p)
            self.log.emit(
                f"🔀 Product pages: {len(self._page_pool) or 'main'} pool entries; "
                f"offer list: {len(self._offer_pool) or 'main'} pool entries."
            )
            self._rotating_labels = {
                proxy_label_from_url(p) for p in self.rotating_proxies
            }
            if self.rotating_proxies:
                uses = []
                if ROTATING_FOR_CONFIRM:
                    uses.append("ping confirms")
                if ROTATING_FOR_MONITOR:
                    uses.append("monitoring")
                    proxies = list(self.rotating_proxies)
                    self.scan_proxies = list(proxies)
                self.log.emit(
                    f"🔄 Rotating pool loaded: {len(self.rotating_proxies)} "
                    f"gateway(s), exempt from cooldown, used for "
                    f"{' + '.join(uses) if uses else 'nothing (both flags off)'}."
                )

            semaphore = asyncio.Semaphore(HTTP_CONCURRENCY)
            checker = HTTPAmazonChecker(domain, semaphore)
            self.checker = checker
            self.notifier = notifier

            # Optional bot, purely additive. Any failure here is swallowed
            # so webhook delivery is never affected by it.
            try:
                from bot import StockPingerBot, DISCORD_AVAILABLE, BOT_TOKEN
                if BOT_TOKEN and not DISCORD_AVAILABLE:
                    self.log.emit(
                        "🤖 AMP_BOT_TOKEN set but discord.py is missing. "
                        "Run: venv/bin/pip install -U discord.py"
                    )
                elif BOT_TOKEN:
                    self.bot = StockPingerBot(self.db, worker=self, log=self.log)
                    self.log.emit(
                        "🤖 Bot token found, connecting. Webhooks continue "
                        "unchanged regardless of how this goes."
                    )
                else:
                    self.log.emit("🤖 No AMP_BOT_TOKEN, webhook-only mode.")
            except Exception as e:
                self.bot = None
                self.log.emit(f"🤖 Bot init failed, webhooks unaffected: {e}")

            # Chrome extension feed, also purely additive.
            try:
                from ws_feed import AlertFeed, WS_ENABLED
                if WS_ENABLED:
                    feed = AlertFeed(log=self.log.emit)
                    if await feed.start():
                        self.alert_feed = feed
                else:
                    self.log.emit("🔌 Extension feed disabled (AMP_WS_ENABLED=0).")
            except Exception as e:
                self.alert_feed = None
                self.log.emit(f"🔌 Extension feed failed to start, pings unaffected: {e}")

            async with aiohttp.ClientSession() as discord_session:
                self.discord_session = discord_session

                # Pick initial TLS profile.
                if PROFILE_ROTATION_ENABLED:
                    self._profile_index = 0
                    initial_profile = IMPERSONATE_PROFILES[0]
                else:
                    self._profile_index = 0
                    initial_profile = STATIC_IMPERSONATE_PROFILE

                self.scan_session = AsyncSession(
                    impersonate=initial_profile,
                    max_clients=HTTP_CONCURRENCY,
                )
                await self.scan_session.__aenter__()
                self.log.emit(
                    f"Scan session opened with impersonate={initial_profile}. "
                    f"Profile rotation {'ENABLED' if PROFILE_ROTATION_ENABLED else 'DISABLED'}."
                )

                try:
                    products = [
                        p for p in self.db.get_products()
                        if int(p.get("enabled", 1)) == 1
                    ]
                    if not products:
                        self.log.emit("No enabled products to check.")

                    # HOT items get HOT_PROBES overlapping probes, staggered so
                    # they spread across the round trip instead of firing in
                    # lockstep. Cold items keep a single probe.
                    tasks = []
                    for p in products:
                        asin_p = p.get("asin")
                        n_probes = (HOT_PROBES
                                    if (self.hot_asins and asin_p in self.hot_asins)
                                    else 1)
                        for k in range(max(1, n_probes)):
                            tasks.append(asyncio.create_task(
                                self.scan_product_forever(
                                    p, checker, proxies,
                                    stagger=(1.9 / max(1, n_probes)) * k,
                                )
                            ))
                    self.log.emit(
                        f"Spawned {len(tasks)} scan tasks "
                        f"({HOT_PROBES} probes on each hot item, "
                        f"~{1.9/max(1,HOT_PROBES):.2f}s refresh each). "
                        f"Each rotates through {len(proxies)} proxies."
                    )

                    # Wishlist HTTP fan-out — the fast stock detector.
                    wishlist_id = (self.db.get_setting("wishlist_id") or "").strip()
                    if wishlist_id:
                        self.wishlist_scanner = WishlistScanner(domain, wishlist_id)
                        self.log.emit(
                            f"Wishlist scanner enabled: HTTP fan-out @ "
                            f"{WISHLIST_HTTP_STAGGER_SECONDS}s per-proxy stagger. "
                            f"id={wishlist_id}"
                        )
                        tasks.append(asyncio.create_task(
                            self.wishlist_http_scanner_forever(proxies)
                        ))
                    else:
                        self.log.emit(
                            "Wishlist scanner DISABLED (no wishlist_id in Settings). "
                            "Add a public wishlist ID for sub-second restock detection."
                        )

                    if self.bot is not None and self.bot.enabled:
                        tasks.append(asyncio.create_task(self.bot.start()))

                    tasks.append(asyncio.create_task(self.keepalive_loop(domain)))
                    tasks.append(asyncio.create_task(self.stats_logger()))
                    tasks.append(asyncio.create_task(self.seller_warmer_forever()))
                    tasks.append(asyncio.create_task(self.cookie_reset_loop()))
                    tasks.append(asyncio.create_task(self.daily_digest_loop()))
                    tasks.append(asyncio.create_task(self.aod_shadow_loop()))
                    if PROFILE_ROTATION_ENABLED:
                        tasks.append(asyncio.create_task(self.profile_rotation_loop()))

                    self.status.emit("Running")

                    try:
                        while self.running:
                            await asyncio.sleep(0.25)
                    finally:
                        # Close the gateway cleanly rather than having it
                        # cancelled mid-frame.
                        if self.bot is not None:
                            try:
                                await self.bot.close()
                            except Exception:
                                pass
                        if self.alert_feed is not None:
                            try:
                                await self.alert_feed.close()
                            except Exception:
                                pass
                            self.alert_feed = None
                        for t in tasks:
                            if not t.done():
                                t.cancel()
                        await asyncio.gather(*tasks, return_exceptions=True)
                finally:
                    if self.scan_session is not None:
                        try:
                            await self.scan_session.__aexit__(None, None, None)
                        except Exception:
                            pass
                        self.scan_session = None

        except Exception as e:
            self.log.emit(f"FATAL ERROR: {e}")
            import traceback
            self.log.emit(traceback.format_exc())

        finally:
            # Let in-flight Discord pings finish before tearing down.
            if self.background_tasks:
                try:
                    await asyncio.wait(list(self.background_tasks), timeout=5)
                except Exception:
                    pass
            self.status.emit("Stopped")
