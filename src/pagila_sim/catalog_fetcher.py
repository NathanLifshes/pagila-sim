"""Real movie and actor fetchers for TMDB API (primary) and Wikidata SPARQL (keyless fallback)."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from typing import Any, AsyncIterator

import httpx

TMDB_BASE_URL = "https://api.themoviedb.org/3"
WIKIDATA_SPARQL_URL = "https://query.wikidata.org/sparql"

VALID_MPAA_RATINGS = frozenset({"G", "PG", "PG-13", "R", "NC-17"})

_MPAA_ALIASES: dict[str, str] = {
    "G": "G",
    "PG": "PG",
    "PG-13": "PG-13",
    "PG13": "PG-13",
    "R": "R",
    "NC-17": "NC-17",
    "NC17": "NC-17",
    "NR": "PG-13",
    "NOT RATED": "PG-13",
    "UNRATED": "R",
    "TV-G": "G",
    "TV-Y": "G",
    "TV-Y7": "G",
    "TV-PG": "PG",
    "TV-14": "PG-13",
    "TV-MA": "R",
}

_GENRE_TO_PAGILA: dict[str, str] = {
    "action": "Action",
    "action film": "Action",
    "adventure": "Action",
    "adventure film": "Action",
    "thriller": "Action",
    "thriller film": "Action",
    "superhero": "Action",
    "animation": "Animation",
    "animated film": "Animation",
    "anime": "Animation",
    "children": "Children",
    "children's film": "Children",
    "kids": "Children",
    "classic": "Classics",
    "classics": "Classics",
    "western": "Classics",
    "western film": "Classics",
    "comedy": "Comedy",
    "comedy film": "Comedy",
    "romantic comedy": "Comedy",
    "documentary": "Documentary",
    "documentary film": "Documentary",
    "drama": "Drama",
    "drama film": "Drama",
    "crime": "Drama",
    "crime film": "Drama",
    "mystery": "Drama",
    "mystery film": "Drama",
    "romance": "Drama",
    "romance film": "Drama",
    "history": "Drama",
    "historical film": "Drama",
    "biography": "Drama",
    "biographical film": "Drama",
    "war": "Drama",
    "war film": "Drama",
    "family": "Family",
    "family film": "Family",
    "foreign": "Foreign",
    "games": "Games",
    "horror": "Horror",
    "horror film": "Horror",
    "music": "Music",
    "musical": "Music",
    "musical film": "Music",
    "new": "New",
    "tv movie": "New",
    "sci-fi": "Sci-Fi",
    "science fiction": "Sci-Fi",
    "science fiction film": "Sci-Fi",
    "fantasy": "Sci-Fi",
    "fantasy film": "Sci-Fi",
    "sports": "Sports",
    "sport": "Sports",
    "sports film": "Sports",
    "travel": "Travel",
}

_ISO_TO_LANGUAGE: dict[str, str] = {
    "en": "english",
    "english": "english",
    "it": "italian",
    "italian": "italian",
    "ja": "japanese",
    "jp": "japanese",
    "japanese": "japanese",
    "zh": "mandarin",
    "cn": "mandarin",
    "mandarin": "mandarin",
    "fr": "french",
    "french": "french",
    "de": "german",
    "german": "german",
}


@dataclass(slots=True)
class FetchedActor:
    """Normalized actor name ready for Pagila's public.actor table."""

    first_name: str
    last_name: str


@dataclass(slots=True)
class FetchedFilm:
    """Normalized real movie record ready for workload_sim.catalog_staging."""

    external_id: str
    source: str
    title: str
    description: str
    release_year: int
    runtime_minutes: int
    mpaa_rating: str
    original_language: str
    genres: list[str] = field(default_factory=list)
    actors: list[FetchedActor] = field(default_factory=list)


def split_actor_name(full_name: str) -> FetchedActor | None:
    """Split a full actor name into Pagila's (first_name, last_name)."""
    cleaned = " ".join((full_name or "").strip().split())
    if not cleaned:
        return None
    parts = cleaned.split(" ", 1)
    first_name = parts[0].strip()
    last_name = parts[1].strip() if len(parts) > 1 else parts[0].strip()
    if not first_name:
        return None
    return FetchedActor(first_name=first_name[:60], last_name=last_name[:80])


def normalize_mpaa_rating(raw: str | None, *, adult: bool = False) -> str:
    """Normalize any rating string into Pagila's mpaa_rating enum."""
    if raw:
        key = raw.strip().upper()
        if key in _MPAA_ALIASES:
            return _MPAA_ALIASES[key]
        if key in VALID_MPAA_RATINGS:
            return key
    return "NC-17" if adult else "PG-13"


def map_genres_to_pagila_categories(
    genres: list[str],
    existing_categories: dict[str, int],
) -> list[int]:
    """Map TMDB/Wikidata genre names into existing public.category IDs without duplicates."""
    lower_map = {name.strip().lower(): cid for name, cid in existing_categories.items()}
    mapped_ids: list[int] = []
    seen: set[int] = set()

    for genre in genres:
        g_norm = genre.strip().lower()
        if not g_norm:
            continue
        target_name = _GENRE_TO_PAGILA.get(g_norm)
        if target_name is None:
            if g_norm in lower_map:
                cid = lower_map[g_norm]
            else:
                continue
        else:
            cid = lower_map.get(target_name.lower())
        if cid is not None and cid not in seen:
            seen.add(cid)
            mapped_ids.append(cid)

    if not mapped_ids:
        fallback = lower_map.get("new")
        if fallback is None and lower_map:
            fallback = next(iter(lower_map.values()))
        if fallback is not None:
            mapped_ids.append(fallback)
    return mapped_ids


def map_language_to_pagila(
    lang: str | None,
    existing_languages: dict[str, int],
) -> int:
    """Map an ISO-639-1 code or language name to an existing public.language ID.

    Strips trailing whitespace because Pagila stores language.name as bpchar(20).
    """
    lower_map = {name.strip().lower(): lid for name, lid in existing_languages.items()}
    if lang:
        norm = lang.strip().lower()
        mapped_name = _ISO_TO_LANGUAGE.get(norm, norm)
        if mapped_name in lower_map:
            return lower_map[mapped_name]
    if "english" in lower_map:
        return lower_map["english"]
    if lower_map:
        return next(iter(lower_map.values()))
    return 1


def _build_tmdb_auth(api_key: str) -> tuple[dict[str, str], dict[str, str]]:
    """Return (headers, query_params) supporting both TMDB v4 Bearer token and v3 API key."""
    key = api_key.strip()
    if len(key) > 60 and "." in key:
        return {"Authorization": f"Bearer {key}", "Accept": "application/json"}, {}
    return {"Accept": "application/json"}, {"api_key": key}


def _extract_us_certification(release_dates_payload: dict[str, Any]) -> str | None:
    results = release_dates_payload.get("results") or []
    for entry in results:
        if (entry.get("iso_3166_1") or "").upper() != "US":
            continue
        for item in entry.get("release_dates") or []:
            cert = (item.get("certification") or "").strip()
            if cert:
                return cert
    return None


def parse_tmdb_movie_detail(
    payload: dict[str, Any],
    *,
    max_actors_per_film: int = 8,
) -> FetchedFilm | None:
    """Convert a TMDB /movie/{id}?append_to_response=credits,release_dates payload to FetchedFilm."""
    title = (payload.get("title") or payload.get("original_title") or "").strip()
    if not title:
        return None

    release_date = str(payload.get("release_date") or "").strip()
    if len(release_date) < 4 or not release_date[:4].isdigit():
        return None
    release_year = int(release_date[:4])
    if release_year < 1901 or release_year > 2155:
        return None

    runtime_raw = payload.get("runtime")
    runtime_minutes = int(runtime_raw) if isinstance(runtime_raw, (int, float)) and runtime_raw > 0 else 100
    runtime_minutes = min(max(runtime_minutes, 1), 600)

    cert = _extract_us_certification(payload.get("release_dates") or {})
    mpaa = normalize_mpaa_rating(cert, adult=bool(payload.get("adult")))

    genres = [
        str(g["name"]).strip()
        for g in (payload.get("genres") or [])
        if isinstance(g, dict) and g.get("name")
    ]

    cast_raw = (payload.get("credits") or {}).get("cast") or []
    sorted_cast = sorted(
        (c for c in cast_raw if isinstance(c, dict) and c.get("name")),
        key=lambda c: int(c.get("order", 999)),
    )
    actors: list[FetchedActor] = []
    seen_actors: set[tuple[str, str]] = set()
    for member in sorted_cast:
        actor = split_actor_name(str(member["name"]))
        if not actor:
            continue
        key = (actor.first_name.upper(), actor.last_name.upper())
        if key in seen_actors:
            continue
        seen_actors.add(key)
        actors.append(actor)
        if len(actors) >= max_actors_per_film:
            break

    return FetchedFilm(
        external_id=str(payload.get("id") or ""),
        source="tmdb",
        title=title[:255],
        description=str(payload.get("overview") or "").strip() or f"{title} ({release_year}).",
        release_year=release_year,
        runtime_minutes=runtime_minutes,
        mpaa_rating=mpaa,
        original_language=str(payload.get("original_language") or "en").strip().lower(),
        genres=genres,
        actors=actors,
    )


def parse_wikidata_sparql_bindings(
    bindings: list[dict[str, Any]],
    *,
    max_actors_per_film: int = 8,
    existing_film_keys: set[tuple[str, int]] | None = None,
) -> list[FetchedFilm]:
    """Group Wikidata SPARQL film rows into deduplicated FetchedFilm records."""
    grouped: dict[str, dict[str, Any]] = {}
    for row in bindings:
        film_uri = (row.get("film") or {}).get("value", "")
        title = ((row.get("filmLabel") or {}).get("value") or "").strip()
        if not film_uri or not title or title.startswith("Q") and title[1:].isdigit():
            continue

        year_str = ((row.get("year") or {}).get("value") or "").strip()
        if not year_str.isdigit():
            continue
        release_year = int(year_str)
        if release_year < 1901 or release_year > 2155:
            continue

        ext_id = film_uri.rsplit("/", 1)[-1]
        entry = grouped.setdefault(
            ext_id,
            {
                "external_id": ext_id,
                "title": title,
                "description": ((row.get("desc") or {}).get("value") or "").strip(),
                "release_year": release_year,
                "runtime": None,
                "genres": set(),
                "actors": [],
                "actor_keys": set(),
            },
        )

        dur_val = (row.get("duration") or {}).get("value")
        if dur_val is not None and entry["runtime"] is None:
            try:
                parsed_dur = int(round(float(dur_val)))
                if 1 <= parsed_dur <= 600:
                    entry["runtime"] = parsed_dur
            except ValueError:
                pass

        genre_label = ((row.get("genreLabel") or {}).get("value") or "").strip()
        if genre_label and not (genre_label.startswith("Q") and genre_label[1:].isdigit()):
            entry["genres"].add(genre_label)

        actor_label = ((row.get("actorLabel") or {}).get("value") or "").strip()
        if actor_label and not (actor_label.startswith("Q") and actor_label[1:].isdigit()):
            actor = split_actor_name(actor_label)
            if actor:
                akey = (actor.first_name.upper(), actor.last_name.upper())
                if akey not in entry["actor_keys"] and len(entry["actors"]) < max_actors_per_film:
                    entry["actor_keys"].add(akey)
                    entry["actors"].append(actor)

    films: list[FetchedFilm] = []
    seen = set(existing_film_keys) if existing_film_keys else set()
    for entry in grouped.values():
        key = (entry["title"].strip().lower(), entry["release_year"])
        if key in seen:
            continue
        seen.add(key)
        desc = entry["description"] or f"{entry['title']} ({entry['release_year']})."
        films.append(
            FetchedFilm(
                external_id=entry["external_id"],
                source="wikidata",
                title=entry["title"][:255],
                description=desc,
                release_year=entry["release_year"],
                runtime_minutes=entry["runtime"] or 100,
                mpaa_rating="PG-13",
                original_language="en",
                genres=sorted(entry["genres"]),
                actors=entry["actors"],
            )
        )
    return films


async def _tmdb_get_json(
    client: httpx.AsyncClient,
    url: str,
    *,
    params: dict[str, Any],
    max_retries: int = 4,
) -> dict[str, Any] | None:
    for attempt in range(max_retries):
        resp = await client.get(url, params=params)
        if resp.status_code == 429:
            retry_after = resp.headers.get("Retry-After")
            wait_s = float(retry_after) if retry_after and retry_after.isdigit() else 1.5 * (attempt + 1)
            await asyncio.sleep(min(wait_s, 10.0))
            continue
        if resp.status_code == 404:
            return None
        resp.raise_for_status()
        return resp.json()
    return None


async def iter_tmdb_film_batches(
    *,
    api_key: str,
    count: int,
    year_from: int,
    year_to: int,
    max_actors_per_film: int = 8,
    existing_film_keys: set[tuple[str, int]] | None = None,
    concurrency: int = 8,
    cancel_event: asyncio.Event | None = None,
) -> AsyncIterator[list[FetchedFilm]]:
    """Async generator yielding real movie batches from TMDB up to count or API exhaustion."""
    headers, auth_params = _build_tmdb_auth(api_key)
    seen_keys = set(existing_film_keys) if existing_film_keys else set()
    sem = asyncio.Semaphore(max(1, concurrency))
    yielded = 0

    async with httpx.AsyncClient(headers=headers, timeout=20.0) as client:
        page = 1
        total_pages = 1

        while yielded < count and page <= min(total_pages, 500):
            if cancel_event and cancel_event.is_set():
                return

            discover_params: dict[str, Any] = {
                **auth_params,
                "primary_release_date.gte": f"{year_from}-01-01",
                "primary_release_date.lte": f"{year_to}-12-31",
                "sort_by": "popularity.desc",
                "include_adult": "false",
                "page": page,
            }
            discover = await _tmdb_get_json(
                client,
                f"{TMDB_BASE_URL}/discover/movie",
                params=discover_params,
            )
            if not discover:
                return

            total_pages = int(discover.get("total_pages") or 1)
            results = discover.get("results") or []
            if not results:
                return

            candidates: list[int] = []
            remaining = count - yielded
            for item in results:
                movie_id = item.get("id")
                title = (item.get("title") or "").strip()
                rdate = str(item.get("release_date") or "")
                year = int(rdate[:4]) if len(rdate) >= 4 and rdate[:4].isdigit() else None
                if not movie_id or not title or year is None:
                    continue
                if year < year_from or year > year_to:
                    continue
                key = (title.lower(), year)
                if key in seen_keys:
                    continue
                seen_keys.add(key)
                candidates.append(int(movie_id))
                if len(candidates) >= remaining:
                    break

            if candidates:
                async def _fetch_detail(mid: int) -> FetchedFilm | None:
                    if cancel_event and cancel_event.is_set():
                        return None
                    async with sem:
                        data = await _tmdb_get_json(
                            client,
                            f"{TMDB_BASE_URL}/movie/{mid}",
                            params={**auth_params, "append_to_response": "credits,release_dates"},
                        )
                        if not data:
                            return None
                        return parse_tmdb_movie_detail(
                            data, max_actors_per_film=max_actors_per_film
                        )

                fetched = await asyncio.gather(
                    *(_fetch_detail(mid) for mid in candidates),
                    return_exceptions=False,
                )
                batch = [f for f in fetched if f is not None]
                if batch:
                    yielded += len(batch)
                    yield batch

            page += 1


async def iter_wikidata_film_batches(
    *,
    count: int,
    year_from: int,
    year_to: int,
    max_actors_per_film: int = 8,
    existing_film_keys: set[tuple[str, int]] | None = None,
    cancel_event: asyncio.Event | None = None,
) -> AsyncIterator[list[FetchedFilm]]:
    """Keyless fallback fetcher using Wikidata's public SPARQL endpoint."""
    seen_keys = set(existing_film_keys) if existing_film_keys else set()
    yielded = 0
    page_size = min(max(count * 2, 40), 120)
    offset = 0
    max_pages = 25

    headers = {
        "Accept": "application/sparql-results+json",
        "User-Agent": "pagila-sim/0.1 (PostgreSQL DBA Lab)",
    }

    async with httpx.AsyncClient(headers=headers, timeout=45.0) as client:
        for _ in range(max_pages):
            if yielded >= count or (cancel_event and cancel_event.is_set()):
                return

            sparql = f"""
            SELECT ?film ?filmLabel ?desc ?year ?duration ?genreLabel ?actorLabel WHERE {{
              {{
                SELECT DISTINCT ?film ?year ?duration WHERE {{
                  ?film wdt:P31 wd:Q11424 ;
                        wdt:P577 ?date .
                  BIND(YEAR(?date) AS ?year)
                  FILTER(?year >= {year_from} && ?year <= {year_to})
                  OPTIONAL {{ ?film wdt:P2047 ?duration . }}
                }}
                ORDER BY DESC(?year) ?film
                LIMIT {page_size}
                OFFSET {offset}
              }}
              OPTIONAL {{ ?film wdt:P136 ?genre . }}
              OPTIONAL {{ ?film wdt:P161 ?actor . }}
              SERVICE wikibase:label {{
                bd:serviceParam wikibase:language "en" .
                ?film rdfs:label ?filmLabel ;
                      schema:description ?desc .
                ?genre rdfs:label ?genreLabel .
                ?actor rdfs:label ?actorLabel .
              }}
            }}
            """
            resp = await client.get(WIKIDATA_SPARQL_URL, params={"query": sparql})
            resp.raise_for_status()
            bindings = (resp.json().get("results") or {}).get("bindings") or []
            if not bindings:
                return

            parsed = parse_wikidata_sparql_bindings(
                bindings,
                max_actors_per_film=max_actors_per_film,
                existing_film_keys=seen_keys,
            )
            for film in parsed:
                seen_keys.add((film.title.strip().lower(), film.release_year))

            if parsed:
                remaining = count - yielded
                chunk = parsed[:remaining]
                yielded += len(chunk)
                yield chunk

            offset += page_size
