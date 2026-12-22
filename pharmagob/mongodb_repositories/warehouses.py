from typing import Any, Dict, Iterator, List, Optional, Tuple

from ._search import any_of, autocomplete, equals, in_range, paginated_search
from ._utils import convert_conditions_to_mongo
from .base import BaseMongoDbRepository

ALLOWED_SEARCH_INDEX = "allowed_umu_id_name"
"""Índice Atlas de `atlas_search_indexes/warehouses.allowed_umu_id_name.json`:
`umu_id` (token + string keyword + autocomplete), `name` y `address`
(autocomplete), `type` (token), `disabled` (boolean), `created_at` (number).
En DEV y PROD `name` es "ISEM" en todos los almacenes: el nombre real de la
farmacia va al inicio de `address` ("FARMACIA HOSP MPAL VALERIO TRUJANO…"),
por eso la búsqueda también autocompleta sobre `address`."""


def allowed_umus_filter(*, all_real: bool, explicit: List[str], real_umu_pattern: str) -> dict:
    """Filtro Mongo de las UMUs que el usuario puede elegir (DOM-14/REP-09):
    con `all_real`, toda UMU con forma real y no deshabilitada; más las
    explícitas, estén o no entre las reales. Sin ninguna de las dos, un
    filtro que no empata nada."""
    branches: List[dict] = []
    if all_real:
        branches.append(
            {"umu_id": {"$regex": f"^{real_umu_pattern}$"}, "disabled": {"$ne": True}}
        )
    if explicit:
        branches.append({"umu_id": {"$in": list(explicit)}})
    if not branches:
        return {"umu_id": {"$in": []}}
    if len(branches) == 1:
        return branches[0]
    return {"$or": branches}


def allowed_umus_search_clause(
    *, all_real: bool, explicit: List[str], real_umu_pattern: str
) -> dict:
    """La misma regla para el `compound.filter` de Atlas Search. `regex`
    necesita `umu_id` indexado como `string` con `lucene.keyword` (va en el
    índice `allowed_umu_id_name`); `in` usa el `token`."""
    branches: List[dict] = []
    if all_real:
        branches.append(
            {
                "compound": {
                    "must": [{"regex": {"path": "umu_id", "query": real_umu_pattern}}],
                    "mustNot": [equals("disabled", True)],
                }
            }
        )
    if explicit:
        branches.append(any_of("umu_id", list(explicit)))
    if len(branches) == 1:
        return branches[0]
    return {"compound": {"should": branches, "minimumShouldMatch": 1}}


class WarehouseRepository(BaseMongoDbRepository):
    def search_by_umu(
        self,
        search_str: str,
        *,
        page: int = 1,
        limit: int = BaseMongoDbRepository.DEFAULT_QUERY_LIMIT,
        type: Optional[str] = None,
        disable: Optional[bool] = None,
        created_at_gt: Optional[int] = None,
        created_at_lt: Optional[int] = None,
        sort: Optional[Dict[str, int]] = None,
    ) -> Tuple[int, List[dict]]:
        SEARCH_INDEX = "autocomplete_umu_id_range_created_at"
        default_sort = sort
        if default_sort is None:
            default_sort = {"created_at": BaseMongoDbRepository.DESCENDING_ORDER}
        search: dict = {
            "index": SEARCH_INDEX,
            "compound": {
                "must": [{"autocomplete": {"query": search_str, "path": "umu_id"}}]
            },
            "sort": default_sort,
        }
        if created_at_gt is not None or created_at_lt is not None:
            created_at_range: Dict[str, Any] = {"path": "created_at"}
            if created_at_gt is not None:
                created_at_range["gt"] = created_at_gt
            if created_at_lt is not None:
                created_at_range["lt"] = created_at_lt
            search["compound"]["must"].append({"range": created_at_range})
        search["compound"]["filter"] = []
        if type:
            search["compound"]["filter"].append(
                {"equals": {"path": "type", "value": type}}
            )
        if disable:
            search["compound"]["filter"].append(
                {"equals": {"path": "disable", "value": disable}}
            )
        pipeline: List[dict] = [
            {"$search": search},
            {
                "$facet": {
                    "results": [{"$skip": limit * (page - 1)}, {"$limit": limit}],
                    "totalCount": [{"$count": "count"}],
                }
            },
            {"$addFields": {"count": {"$arrayElemAt": ["$totalCount.count", 0]}}},
        ]
        aggregation_cursor = self._collection.aggregate(pipeline=pipeline)
        data: dict = aggregation_cursor.next()
        return data.get("count", 0), data.get("results", [])

    def get_allowed_paginated(
        self,
        *,
        all_real: bool,
        explicit: List[str],
        real_umu_pattern: str,
        page: int = 1,
        limit: int = BaseMongoDbRepository.DEFAULT_QUERY_LIMIT,
        and_conditions: Optional[List[Tuple[str, str, Any]]] = None,
        sort: Optional[List[Tuple[str, int]]] = None,
        projection: Optional[List[str]] = None,
    ) -> Tuple[int, Iterator[dict]]:
        """Almacenes permitidos; las condiciones de la query van en `$and`
        con el filtro del alcance (acotan, nunca amplían). Orden por defecto
        `umu_id` ascendente, el natural para un selector."""
        if not all_real and not explicit:
            return 0, iter([])
        scope_filter = allowed_umus_filter(
            all_real=all_real, explicit=explicit, real_umu_pattern=real_umu_pattern
        )
        query: dict = scope_filter
        if and_conditions:
            query = {"$and": [scope_filter, convert_conditions_to_mongo(and_conditions)]}
        if sort is None:
            sort = [("umu_id", BaseMongoDbRepository.ASCENDING_ORDER)]
        total_count = self._collection.count_documents(query)
        results = self._collection.find(
            query,
            sort=sort,
            skip=(page - 1) * limit,
            limit=limit,
            projection=projection,
        )
        return total_count, map(lambda item: item, results)

    def search_allowed(
        self,
        search_str: str,
        *,
        all_real: bool,
        explicit: List[str],
        real_umu_pattern: str,
        page: int = 1,
        limit: int = BaseMongoDbRepository.DEFAULT_QUERY_LIMIT,
        type: Optional[str] = None,
        disabled: Optional[bool] = None,
        created_at_gt: Optional[int] = None,
        created_at_lt: Optional[int] = None,
        sort: Optional[Dict[str, int]] = None,
    ) -> Tuple[int, List[dict]]:
        """Autocompletado por clave (`umu_id`), nombre o dirección (donde
        hoy vive el nombre real de la farmacia) dentro de los almacenes
        permitidos. Filtra `disabled` (el campo del modelo; la búsqueda
        heredada filtra `disable`, que no existe)."""
        if not all_real and not explicit:
            return 0, []
        search: dict = {
            "index": ALLOWED_SEARCH_INDEX,
            "compound": {
                "must": [
                    {
                        "compound": {
                            "should": [
                                autocomplete("umu_id", search_str),
                                autocomplete("name", search_str),
                                autocomplete("address", search_str),
                            ],
                            "minimumShouldMatch": 1,
                        }
                    }
                ],
                "filter": [
                    allowed_umus_search_clause(
                        all_real=all_real,
                        explicit=explicit,
                        real_umu_pattern=real_umu_pattern,
                    )
                ],
            },
            "sort": sort or {"umu_id": BaseMongoDbRepository.ASCENDING_ORDER},
        }
        if type:
            search["compound"]["filter"].append(equals("type", type))
        if disabled is not None:
            search["compound"]["filter"].append(equals("disabled", disabled))
        created_at = in_range("created_at", created_at_gt, created_at_lt)
        if created_at:
            search["compound"]["filter"].append(created_at)
        return paginated_search(self._collection, search, page=page, limit=limit)
