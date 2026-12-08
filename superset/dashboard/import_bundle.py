"""Импорт дашборда из charts.py в Superset с перезаписью.

Стандартный `superset import-dashboards` перезаписывает только сам дашборд, а уже существующие
подключение, датасеты и графики оставляет как есть. Тогда правка графика в charts.py
не применялась бы после перезапуска. Поэтому импортируем слоями, каждый с overwrite=True:
подключение -> датасеты -> графики -> дашборд. UUID стабильные, дублей не появляется.
"""
from __future__ import annotations

import os
import sys
from pathlib import Path

import yaml

sys.path.insert(0, str(Path(__file__).parent))
from build_bundle import build_files  # noqa: E402

from superset.app import create_app  # noqa: E402

app = create_app()

with app.app_context():
    from superset import security_manager
    from superset.commands.chart.importers.v1 import ImportChartsCommand
    from superset.commands.dashboard.importers.v1 import ImportDashboardsCommand
    from superset.commands.database.importers.v1 import ImportDatabasesCommand
    from superset.commands.dataset.importers.v1 import ImportDatasetsCommand
    from superset.utils.core import override_user

    files = {name: yaml.safe_dump(content, allow_unicode=True, sort_keys=False)
             for name, content in build_files().items()}

    def layer(model_type: str, prefixes: tuple[str, ...]) -> dict[str, str]:
        meta = {"version": "1.0.0", "type": model_type, "timestamp": "2026-12-08T00:00:00+00:00"}
        contents = {"metadata.yaml": yaml.safe_dump(meta)}
        contents.update({k: v for k, v in files.items() if k.startswith(prefixes)})
        return contents

    steps = [
        ("подключение", ImportDatabasesCommand, layer("Database", ("databases/",))),
        ("датасеты", ImportDatasetsCommand, layer("SqlaTable", ("databases/", "datasets/"))),
        ("графики", ImportChartsCommand, layer("Slice", ("databases/", "datasets/", "charts/"))),
        ("дашборд", ImportDashboardsCommand, files),
    ]
    admin = security_manager.find_user(username=os.environ.get("SUPERSET_ADMIN_USER", "admin"))
    with override_user(admin):
        for title, command, contents in steps:
            command(contents, overwrite=True).run()
            print(f"[lab8] импортировано: {title} ({len(contents) - 1} файлов)")
