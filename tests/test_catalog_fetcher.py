"""Unit tests for TMDB and Wikidata real-movie parsing and Pagila mapping helpers."""

from pagila_sim.catalog_fetcher import (
    map_genres_to_pagila_categories,
    map_language_to_pagila,
    normalize_mpaa_rating,
    parse_tmdb_movie_detail,
    parse_wikidata_sparql_bindings,
    split_actor_name,
)


def test_split_actor_name_handles_edge_cases() -> None:
    a1 = split_actor_name("Keanu Reeves")
    assert a1 is not None
    assert (a1.first_name, a1.last_name) == ("Keanu", "Reeves")

    a2 = split_actor_name("  Helena Bonham Carter  ")
    assert a2 is not None
    assert (a2.first_name, a2.last_name) == ("Helena", "Bonham Carter")

    a3 = split_actor_name("Zendaya")
    assert a3 is not None
    assert (a3.first_name, a3.last_name) == ("Zendaya", "Zendaya")

    assert split_actor_name("   ") is None
    assert split_actor_name("") is None


def test_normalize_mpaa_rating() -> None:
    assert normalize_mpaa_rating("PG-13") == "PG-13"
    assert normalize_mpaa_rating("pg13") == "PG-13"
    assert normalize_mpaa_rating("TV-MA") == "R"
    assert normalize_mpaa_rating("G") == "G"
    assert normalize_mpaa_rating("UNKNOWN", adult=True) == "NC-17"
    assert normalize_mpaa_rating(None, adult=False) == "PG-13"


def test_map_genres_to_pagila_categories() -> None:
    existing = {
        "Action": 1,
        "Comedy": 5,
        "Drama": 7,
        "New": 13,
        "Sci-Fi": 14,
    }
    # Maps aliases cleanly and deduplicates overlapping targets (Adventure + Thriller -> Action)
    mapped = map_genres_to_pagila_categories(
        ["Science Fiction", "Thriller", "Adventure", "Mystery"], existing
    )
    assert mapped == [14, 1, 7]

    # Falls back to New when nothing matches
    assert map_genres_to_pagila_categories(["Obscure Genre"], existing) == [13]


def test_map_language_to_pagila_strips_bpchar_padding() -> None:
    existing = {
        "English             ": 1,
        "Italian             ": 2,
        "Japanese            ": 3,
        "Mandarin            ": 4,
        "French              ": 5,
        "German              ": 6,
    }
    assert map_language_to_pagila("ja", existing) == 3
    assert map_language_to_pagila("FR", existing) == 5
    assert map_language_to_pagila("German", existing) == 6
    assert map_language_to_pagila("xx", existing) == 1
    assert map_language_to_pagila(None, existing) == 1


def test_parse_tmdb_movie_detail() -> None:
    payload = {
        "id": 438631,
        "title": "Dune",
        "overview": "Paul Atreides travels to the most dangerous planet in the universe.",
        "release_date": "2021-10-22",
        "runtime": 155,
        "adult": False,
        "original_language": "en",
        "genres": [{"id": 878, "name": "Science Fiction"}, {"id": 12, "name": "Adventure"}],
        "release_dates": {
            "results": [
                {
                    "iso_3166_1": "DE",
                    "release_dates": [{"certification": "12"}],
                },
                {
                    "iso_3166_1": "US",
                    "release_dates": [{"certification": "PG-13"}],
                },
            ]
        },
        "credits": {
            "cast": [
                {"name": "Rebecca Ferguson", "order": 1},
                {"name": "Timothee Chalamet", "order": 0},
                {"name": "Oscar Isaac", "order": 2},
                {"name": "Timothee Chalamet", "order": 3},  # duplicate filtered
            ]
        },
    }
    film = parse_tmdb_movie_detail(payload, max_actors_per_film=2)
    assert film is not None
    assert film.external_id == "438631"
    assert film.source == "tmdb"
    assert film.title == "Dune"
    assert film.release_year == 2021
    assert film.runtime_minutes == 155
    assert film.mpaa_rating == "PG-13"
    assert film.genres == ["Science Fiction", "Adventure"]
    assert [(a.first_name, a.last_name) for a in film.actors] == [
        ("Timothee", "Chalamet"),
        ("Rebecca", "Ferguson"),
    ]


def test_parse_wikidata_sparql_bindings() -> None:
    bindings = [
        {
            "film": {"value": "http://www.wikidata.org/entity/Q123"},
            "filmLabel": {"value": "Arrival"},
            "desc": {"value": "2016 science fiction film"},
            "year": {"value": "2016"},
            "duration": {"value": "116"},
            "genreLabel": {"value": "science fiction film"},
            "actorLabel": {"value": "Amy Adams"},
        },
        {
            "film": {"value": "http://www.wikidata.org/entity/Q123"},
            "filmLabel": {"value": "Arrival"},
            "desc": {"value": "2016 science fiction film"},
            "year": {"value": "2016"},
            "duration": {"value": "116"},
            "genreLabel": {"value": "drama film"},
            "actorLabel": {"value": "Jeremy Renner"},
        },
        {
            "film": {"value": "http://www.wikidata.org/entity/Q456"},
            "filmLabel": {"value": "Dune"},
            "year": {"value": "2021"},
        },
    ]
    films = parse_wikidata_sparql_bindings(
        bindings,
        max_actors_per_film=5,
        existing_film_keys={("dune", 2021)},
    )
    assert len(films) == 1
    film = films[0]
    assert film.external_id == "Q123"
    assert film.title == "Arrival"
    assert film.release_year == 2016
    assert film.runtime_minutes == 116
    assert film.genres == ["drama film", "science fiction film"]
    assert [(a.first_name, a.last_name) for a in film.actors] == [
        ("Amy", "Adams"),
        ("Jeremy", "Renner"),
    ]
