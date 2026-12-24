"""REP-09: almacenes permitidos de un usuario multi-UMU (lista y búsqueda)."""

from pharmagob.mongodb_repositories.warehouses import (
    ALLOWED_SEARCH_INDEX,
    WarehouseRepository,
    allowed_umus_filter,
    allowed_umus_search_clause,
)

REAL = "MC[A-Z]{3}[0-9]{6}"
REAL_BRANCH = {"umu_id": {"$regex": f"^{REAL}$"}, "disabled": {"$ne": True}}


def test_filter_explicit_list_is_an_in():
    assert allowed_umus_filter(
        all_real=False, explicit=["MCIMB007926", "908"], real_umu_pattern=REAL
    ) == {"umu_id": {"$in": ["MCIMB007926", "908"]}}


def test_filter_all_is_real_pattern_without_disabled():
    assert allowed_umus_filter(all_real=True, explicit=[], real_umu_pattern=REAL) == REAL_BRANCH


def test_filter_all_plus_explicit_is_an_or():
    assert allowed_umus_filter(all_real=True, explicit=["908"], real_umu_pattern=REAL) == {
        "$or": [REAL_BRANCH, {"umu_id": {"$in": ["908"]}}]
    }


def test_filter_empty_scope_matches_nothing():
    assert allowed_umus_filter(all_real=False, explicit=[], real_umu_pattern=REAL) == {
        "umu_id": {"$in": []}
    }


def test_search_clause_mirrors_the_filter():
    assert allowed_umus_search_clause(
        all_real=False, explicit=["908"], real_umu_pattern=REAL
    ) == {"in": {"path": "umu_id", "value": ["908"]}}
    all_branch = {
        "compound": {
            "must": [{"regex": {"path": "umu_id", "query": REAL}}],
            "mustNot": [{"equals": {"path": "disabled", "value": True}}],
        }
    }
    assert allowed_umus_search_clause(all_real=True, explicit=[], real_umu_pattern=REAL) == all_branch
    assert allowed_umus_search_clause(all_real=True, explicit=["908"], real_umu_pattern=REAL) == {
        "compound": {
            "should": [all_branch, {"in": {"path": "umu_id", "value": ["908"]}}],
            "minimumShouldMatch": 1,
        }
    }


def test_list_combines_scope_and_query_conditions_in_and(db_manager, collection):
    repo = WarehouseRepository(db_manager, "warehouses")
    collection.count_documents.return_value = 3
    collection.find.return_value = iter([{"_id": "a"}, {"_id": "b"}])
    count, items = repo.get_allowed_paginated(
        all_real=True,
        explicit=["908"],
        real_umu_pattern=REAL,
        page=2,
        limit=50,
        and_conditions=[("type", "=", "SUBPHARMA")],
    )
    assert (count, list(items)) == (3, [{"_id": "a"}, {"_id": "b"}])
    expected = {
        "$and": [
            {"$or": [REAL_BRANCH, {"umu_id": {"$in": ["908"]}}]},
            {"type": {"$eq": "SUBPHARMA"}},
        ]
    }
    collection.count_documents.assert_called_once_with(expected)
    collection.find.assert_called_once_with(
        expected, sort=[("umu_id", 1)], skip=50, limit=50, projection=None
    )


def test_list_without_query_conditions_uses_the_scope_filter_only(db_manager, collection):
    repo = WarehouseRepository(db_manager, "warehouses")
    collection.count_documents.return_value = 0
    collection.find.return_value = iter([])
    repo.get_allowed_paginated(
        all_real=False, explicit=["MCIMB007926"], real_umu_pattern=REAL, page=1, limit=10,
        sort=[("name", 1)],
    )
    collection.count_documents.assert_called_once_with({"umu_id": {"$in": ["MCIMB007926"]}})
    collection.find.assert_called_once_with(
        {"umu_id": {"$in": ["MCIMB007926"]}}, sort=[("name", 1)], skip=0, limit=10, projection=None
    )


def test_empty_scope_never_hits_mongo(db_manager, collection):
    repo = WarehouseRepository(db_manager, "warehouses")
    count, items = repo.get_allowed_paginated(
        all_real=False, explicit=[], real_umu_pattern=REAL, page=1, limit=50
    )
    assert (count, list(items)) == (0, [])
    assert repo.search_allowed(
        "MCI", all_real=False, explicit=[], real_umu_pattern=REAL, page=1, limit=50
    ) == (0, [])
    collection.count_documents.assert_not_called()
    collection.find.assert_not_called()
    collection.aggregate.assert_not_called()


def test_search_by_key_name_or_address_within_the_scope(db_manager, collection):
    repo = WarehouseRepository(db_manager, "warehouses")
    collection.aggregate.return_value.next.return_value = {"results": [{"_id": "w"}], "count": 7}
    count, items = repo.search_allowed(
        "Vale",
        all_real=True,
        explicit=["908"],
        real_umu_pattern=REAL,
        page=3,
        limit=20,
        type="PHARMA",
        disabled=False,
        created_at_gt=5,
        created_at_lt=9,
    )
    assert (count, items) == (7, [{"_id": "w"}])
    search, facet, _ = collection.aggregate.call_args.kwargs["pipeline"]
    assert search["$search"]["index"] == ALLOWED_SEARCH_INDEX
    compound = search["$search"]["compound"]
    assert compound["must"] == [
        {
            "compound": {
                "should": [
                    {"autocomplete": {"query": "Vale", "path": "umu_id"}},
                    {"autocomplete": {"query": "Vale", "path": "name"}},
                    {"autocomplete": {"query": "Vale", "path": "address"}},
                ],
                "minimumShouldMatch": 1,
            }
        }
    ]
    assert compound["filter"] == [
        allowed_umus_search_clause(all_real=True, explicit=["908"], real_umu_pattern=REAL),
        {"equals": {"path": "type", "value": "PHARMA"}},
        {"equals": {"path": "disabled", "value": False}},
        {"range": {"path": "created_at", "gt": 5, "lt": 9}},
    ]
    assert search["$search"]["sort"] == {"umu_id": 1}
    assert facet["$facet"]["results"] == [{"$skip": 40}, {"$limit": 20}]


def test_search_defaults_keep_the_filter_to_the_scope(db_manager, collection):
    repo = WarehouseRepository(db_manager, "warehouses")
    collection.aggregate.return_value.next.return_value = {}
    assert repo.search_allowed(
        "MCIMB", all_real=False, explicit=["MCIMB007926"], real_umu_pattern=REAL, page=1, limit=50
    ) == (0, [])
    search = collection.aggregate.call_args.kwargs["pipeline"][0]["$search"]
    assert search["compound"]["filter"] == [{"in": {"path": "umu_id", "value": ["MCIMB007926"]}}]
