"""Дашборд как код: собирает ZIP-бандл Superset (подключение, датасеты, графики, дашборд)
из описания в charts.py. При старте контейнера его импортирует import_bundle.py (см. bootstrap.sh).

Почему так, а не экспорт из UI:
* одно место правды, читается как обычный код и ревьюится в PR;
* пароль ClickHouse не хранится в репозитории, он подставляется из .env при сборке бандла;
* UUID фиксированные (uuid5 от имени), поэтому повторный импорт обновляет объекты, а не плодит копии.

Правки, сделанные руками в UI, перезапишутся при следующем старте контейнера. Чтобы изменить дашборд
навсегда, поменяйте этот файл (dashboard/charts.py) и перезапустите сервис superset.

Отладка: python build_bundle.py /tmp/lab8.zip соберёт ZIP, который можно импортировать через UI.
"""
from __future__ import annotations

import io
import os
import sys
import uuid
import zipfile
from pathlib import Path
from urllib.parse import quote

import yaml

sys.path.insert(0, str(Path(__file__).parent))
from charts import CHARTS, DASHBOARD, DATASETS, FILTERS, TABS  # noqa: E402

NS = uuid.UUID("6f1c3f39-2b1a-4f4e-9d33-6c1b0a7e8a10")
ROOT = "lab8_dashboard"


def uid(kind: str, name: str) -> str:
    return str(uuid.uuid5(NS, f"{kind}:{name}"))


DB_UUID = uid("database", "clickhouse")


def database_yaml() -> dict:
    user = quote(os.environ.get("CLICKHOUSE_USER", "admin"), safe="")
    password = quote(os.environ["CLICKHOUSE_PASSWORD"], safe="")
    host = os.environ.get("CLICKHOUSE_HOST", "clickhouse")
    port = os.environ.get("CLICKHOUSE_PORT", "8123")
    return {
        "database_name": "ClickHouse (lab8)",
        "sqlalchemy_uri": f"clickhousedb://{user}:{password}@{host}:{port}/marts",
        "cache_timeout": None,
        "expose_in_sqllab": True,
        "allow_run_async": False,
        "allow_ctas": False,
        "allow_cvas": False,
        "allow_dml": False,
        "allow_file_upload": False,
        "extra": {"allows_virtual_table_explore": True},
        "uuid": DB_UUID,
        "version": "1.0.0",
    }


def dataset_yaml(name: str, spec: dict) -> dict:
    temporal = set(spec.get("temporal", []))
    columns = []
    for col in spec["columns"]:
        col_name, col_type, label = col
        columns.append({
            "column_name": col_name,
            "verbose_name": label,
            "is_dttm": col_name in temporal,
            "is_active": True,
            "type": col_type,
            "advanced_data_type": None,
            "groupby": True,
            "filterable": True,
            "expression": None,
            "description": None,
            "python_date_format": None,
            "extra": {},
        })
    metrics = [{
        "metric_name": m_name,
        "verbose_name": label,
        "metric_type": None,
        "expression": expr,
        "description": None,
        "d3format": fmt,
        "currency": None,
        "extra": {},
        "warning_text": None,
    } for m_name, expr, label, fmt in spec.get("metrics", [])]
    return {
        "table_name": name,
        "main_dttm_col": spec.get("main_dttm"),
        "description": spec.get("description"),
        "default_endpoint": None,
        "offset": 0,
        "cache_timeout": None,
        "catalog": None,
        "schema": "marts",
        "sql": None,
        "params": None,
        "template_params": None,
        "filter_select_enabled": True,
        "fetch_values_predicate": None,
        "extra": None,
        "normalize_columns": False,
        "always_filter_main_dttm": False,
        "folders": None,
        "uuid": uid("dataset", name),
        "metrics": metrics,
        "columns": columns,
        "version": "1.0.0",
        "database_uuid": DB_UUID,
    }


def chart_yaml(key: str, chart: dict) -> dict:
    params = dict(chart["params"])
    params["viz_type"] = chart["viz"]
    return {
        "slice_name": chart["title"],
        "description": chart.get("description"),
        "certified_by": None,
        "certification_details": None,
        "viz_type": chart["viz"],
        "params": params,
        "query_context": None,
        "cache_timeout": None,
        "uuid": uid("chart", key),
        "version": "1.0.0",
        "dataset_uuid": uid("dataset", chart["dataset"]),
    }


def dashboard_yaml() -> tuple[dict, dict[str, int]]:
    """Раскладка: вкладки -> строки -> графики/markdown. chartId - временные номера, импорт их переназначит."""
    chart_ids = {key: i + 1 for i, key in enumerate(CHARTS)}
    position: dict = {
        "DASHBOARD_VERSION_KEY": "v2",
        "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["TABS-main"]},
        "HEADER_ID": {"id": "HEADER_ID", "type": "HEADER", "meta": {"text": DASHBOARD["title"]}},
        "TABS-main": {"type": "TABS", "id": "TABS-main", "children": [], "parents": ["ROOT_ID"]},
    }
    for tab in TABS:
        tab_id = f"TAB-{tab['id']}"
        position["TABS-main"]["children"].append(tab_id)
        position[tab_id] = {
            "type": "TAB", "id": tab_id, "children": [], "parents": ["ROOT_ID", "TABS-main"],
            "meta": {"text": tab["title"], "defaultText": "Tab title", "placeholder": "Tab title"},
        }
        for r, row in enumerate(tab["rows"]):
            row_id = f"ROW-{tab['id']}-{r}"
            position[tab_id]["children"].append(row_id)
            parents = ["ROOT_ID", "TABS-main", tab_id]
            position[row_id] = {"type": "ROW", "id": row_id, "children": [], "parents": parents,
                                "meta": {"background": "BACKGROUND_TRANSPARENT"}}
            for c, item in enumerate(row):
                kind, ref, width, height = item
                if kind == "md":
                    node_id = f"MARKDOWN-{tab['id']}-{r}-{c}"
                    position[node_id] = {"type": "MARKDOWN", "id": node_id, "children": [],
                                         "parents": parents + [row_id],
                                         "meta": {"width": width, "height": height, "code": ref}}
                else:
                    node_id = f"CHART-{ref}"
                    position[node_id] = {"type": "CHART", "id": node_id, "children": [],
                                         "parents": parents + [row_id],
                                         "meta": {"width": width, "height": height, "chartId": chart_ids[ref],
                                                  "uuid": uid("chart", ref), "sliceName": CHARTS[ref]["title"]}}
                position[row_id]["children"].append(node_id)

    # Какие графики на какой вкладке: фильтр не применяется к графикам, у датасета которых нет его колонки.
    native_filters = []
    for f in FILTERS:
        excluded = []
        for key, chart in CHARTS.items():
            ds_cols = {c[0] for c in DATASETS[chart["dataset"]]["columns"]}
            if f["column"] not in ds_cols or key in f.get("exclude_charts", []):
                excluded.append(chart_ids[key])
        root_path = [f"TAB-{t['id']}" for t in TABS if t["id"] not in f.get("exclude_tabs", [])]
        nf = {
            "id": f"NATIVE_FILTER-{f['id']}",
            "name": f["name"],
            "description": f.get("description", ""),
            "type": "NATIVE_FILTER",
            "filterType": f["type"],
            "cascadeParentIds": [],
            "scope": {"rootPath": root_path, "excluded": excluded},
            "controlValues": f.get("control", {}),
            "defaultDataMask": f.get("default", {"extraFormData": {}, "filterState": {}, "ownState": {}}),
        }
        if f["type"] == "filter_time":
            nf["targets"] = [{}]
        else:
            nf["targets"] = [{"datasetUuid": uid("dataset", f["dataset"]), "column": {"name": f["column"]}}]
        native_filters.append(nf)

    metadata = {
        "color_scheme": "supersetColors",
        "refresh_frequency": DASHBOARD.get("refresh_sec", 0),
        "timed_refresh_immune_slices": [],
        "expanded_slices": {},
        "label_colors": DASHBOARD.get("label_colors", {}),
        "shared_label_colors": [],
        "map_label_colors": {},
        "color_scheme_domain": [],
        "cross_filters_enabled": False,
        "native_filter_configuration": native_filters,
        "chart_configuration": {},
        "global_chart_configuration": {"scope": {"rootPath": ["ROOT_ID"], "excluded": []}, "chartsInScope": []},
        "positions": position,
    }
    dashboard = {
        "dashboard_title": DASHBOARD["title"],
        "description": None,
        "css": DASHBOARD.get("css", ""),
        "slug": DASHBOARD["slug"],
        "certified_by": None,
        "certification_details": None,
        "published": True,
        "uuid": uid("dashboard", DASHBOARD["slug"]),
        "position": position,
        "metadata": metadata,
        "version": "1.0.0",
    }
    return dashboard, chart_ids


def build_files() -> dict[str, dict]:
    """Все YAML бандла: путь внутри бандла -> содержимое."""
    dashboard, _ = dashboard_yaml()
    files = {
        "metadata.yaml": {"version": "1.0.0", "type": "Dashboard", "timestamp": "2026-12-08T00:00:00+00:00"},
        "databases/ClickHouse_lab8.yaml": database_yaml(),
    }
    for name, spec in DATASETS.items():
        files[f"datasets/ClickHouse_lab8/{name}.yaml"] = dataset_yaml(name, spec)
    for key, chart in CHARTS.items():
        files[f"charts/{key}.yaml"] = chart_yaml(key, chart)
    files[f"dashboards/{DASHBOARD['slug']}.yaml"] = dashboard
    return files


def build(path: str) -> None:
    """ZIP в формате экспорта Superset: можно импортировать руками через UI (для отладки)."""
    files = build_files()
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
        for name, content in files.items():
            zf.writestr(f"{ROOT}/{name}", yaml.safe_dump(content, allow_unicode=True, sort_keys=False))
    Path(path).write_bytes(buf.getvalue())
    print(f"Бандл {path}: {len(DATASETS)} датасетов, {len(CHARTS)} графиков, вкладок {len(TABS)}")


if __name__ == "__main__":
    build(sys.argv[1] if len(sys.argv) > 1 else "/tmp/lab8_dashboard.zip")
