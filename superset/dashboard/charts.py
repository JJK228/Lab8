"""Описание дашборда: датасеты (витрины marts.*), метрики, графики, вкладки и фильтры.

Определения (что такое покупка, выручка и т.д.) - в docs/marts.md, здесь они только используются.
"""
from __future__ import annotations

# ---------------------------------------------------------------- датасеты
# columns: (колонка, тип ClickHouse, подпись); metrics: (имя, SQL, подпись, d3-формат)
_SEG = ("user_segment", "LowCardinality(String)", "Сегмент (real/test)")
_CUR = ("currency", "LowCardinality(String)", "Валюта")
_DATE = ("event_date", "Date", "Дата (UTC)")

DATASETS: dict[str, dict] = {
    "tx_hourly": {
        "description": "Транзакции по часам (все, без фильтрации). Источник: business_vault.transaction",
        "main_dttm": "event_date",
        "temporal": ["event_date", "event_hour"],
        "columns": [
            ("event_hour", "DateTime('UTC')", "Час (UTC)"),
            _DATE,
            ("hour_of_day", "UInt8", "Час суток (UTC)"),
            ("weekday", "UInt8", "День недели (1 = пн)"),
            ("day_type", "LowCardinality(String)", "Будни / выходные"),
            _CUR,
            ("transaction_type", "LowCardinality(String)", "Тип транзакции"),
            ("status", "LowCardinality(String)", "Статус"),
            _SEG,
            ("is_purchase", "UInt8", "Покупка"),
            ("is_cancelled", "UInt8", "Отменена"),
            ("amount_sign", "LowCardinality(String)", "Знак суммы"),
            ("is_clean", "UInt8", "Без проблем качества"),
            ("tx_count", "UInt64", "Транзакций"),
            ("amount_tgrk", "Decimal(38, 6)", "Сумма, TGRK"),
        ],
        "metrics": [
            ("tx", "sum(tx_count)", "Транзакции", ",d"),
            ("purchases", "sumIf(tx_count, is_purchase = 1)", "Покупки", ",d"),
            ("cancelled", "sumIf(tx_count, is_cancelled = 1)", "Отменено транзакций", ",d"),
            ("cancel_pct", "round(sumIf(tx_count, is_cancelled = 1) * 100 / nullIf(sum(tx_count), 0), 2)",
             "% отменённых", ".2f"),
            ("clean_pct", "round(sumIf(tx_count, is_clean = 1) * 100 / nullIf(sum(tx_count), 0), 2)",
             "% без проблем качества", ".2f"),
            ("test_pct", "round(sumIf(tx_count, user_segment = 'test') * 100 / nullIf(sum(tx_count), 0), 2)",
             "% тестового трафика", ".2f"),
        ],
    },
    "revenue_daily": {
        "description": "Выручка по дням в TGRK. Выручка = положительные покупки (purchase+completed) минус отменённые",
        "main_dttm": "event_date",
        "temporal": ["event_date"],
        "columns": [
            _DATE, _CUR, _SEG,
            ("purchases", "UInt64", "Покупки"),
            ("revenue_purchases", "UInt64", "Покупки в выручке"),
            ("gross_amount", "Decimal(38, 4)", "Сумма покупок в валюте"),
            ("gross_tgrk", "Decimal(38, 6)", "Валовая сумма, TGRK"),
            ("cancelled_purchases", "UInt64", "Отменённые покупки"),
            ("cancelled_tgrk", "Decimal(38, 6)", "Отменено, TGRK"),
            ("revenue_tgrk", "Decimal(38, 6)", "Выручка, TGRK"),
            ("negative_purchases", "UInt64", "Покупки с суммой < 0"),
            ("negative_tgrk", "Decimal(38, 6)", "Покупки с суммой < 0, TGRK"),
            ("zero_purchases", "UInt64", "Покупки с суммой 0"),
            ("refunds", "UInt64", "Возвраты (refund)"),
            ("refunds_tgrk", "Decimal(38, 6)", "Возвраты, TGRK"),
            ("fallback_rate_purchases", "UInt64", "Покупки по запасному курсу"),
        ],
        "metrics": [
            ("revenue", "sum(revenue_tgrk)", "Выручка, TGRK", ",.0f"),
            ("gross", "sum(gross_tgrk)", "Валовая сумма покупок, TGRK", ",.0f"),
            ("cancelled_amount", "sum(cancelled_tgrk)", "Отменённые покупки, TGRK", ",.0f"),
            ("negative_amount", "sum(negative_tgrk)", "Покупки с суммой < 0, TGRK", ",.0f"),
            ("refunds_amount", "sum(refunds_tgrk)", "Возвраты (refund), TGRK", ",.0f"),
            ("purchases_cnt", "sum(purchases)", "Покупки", ",d"),
            ("avg_check", "sum(revenue_tgrk) / nullIf(sum(revenue_purchases), 0)", "Средний чек, TGRK", ",.2f"),
            ("amount_orig", "sum(gross_amount)", "Сумма покупок в исходной валюте", ",.0f"),
        ],
    },
    "promo_usage_daily": {
        "description": "Использования промокодов по дням",
        "main_dttm": "event_date",
        "temporal": ["event_date", "expiry_date"],
        "columns": [
            _DATE,
            ("promo_code_id", "Int64", "ID промокода"),
            ("promo_code", "String", "Промокод"),
            ("max_uses", "Nullable(Int64)", "Лимит использований"),
            ("expiry_date", "Nullable(Date)", "Действует по"),
            _CUR, _SEG,
            ("uses", "UInt64", "Использований"),
            ("completed_uses", "UInt64", "Успешных использований"),
            ("purchases", "UInt64", "Покупок"),
            ("expired_uses", "UInt64", "Использований после истечения"),
            ("over_limit_uses", "UInt64", "Использований сверх лимита"),
            ("revenue_tgrk", "Decimal(38, 6)", "Выручка, TGRK"),
        ],
        "metrics": [
            ("uses_sum", "sum(uses)", "Использования", ",d"),
            ("expired_sum", "sum(expired_uses)", "После истечения", ",d"),
            ("over_limit_sum", "sum(over_limit_uses)", "Сверх лимита", ",d"),
            ("expired_pct", "round(sum(expired_uses) * 100 / nullIf(sum(uses), 0), 2)", "% после истечения", ".2f"),
            ("promo_revenue", "sum(revenue_tgrk)", "Выручка с промокодом, TGRK", ",.0f"),
            ("promo_purchases", "sum(purchases)", "Покупки с промокодом", ",d"),
        ],
    },
    "promo_code_summary": {
        "description": "Промокоды за весь период: использование против лимита, статус на конец данных",
        "main_dttm": None,
        "temporal": ["expiry_date", "first_use", "last_use"],
        "columns": [
            ("promo_code_id", "Int64", "ID"),
            ("promo_code", "String", "Промокод"),
            ("in_reference", "UInt8", "Есть в справочнике"),
            ("max_uses", "Nullable(Int64)", "Лимит"),
            ("expiry_date", "Nullable(Date)", "Действует по"),
            ("uses", "UInt64", "Использований"),
            ("real_uses", "UInt64", "Из них реальные пользователи"),
            ("usage_pct", "Nullable(Float64)", "% лимита"),
            ("expired_uses", "UInt64", "После истечения"),
            ("expired_uses_pct", "Float64", "% после истечения"),
            ("over_limit_uses", "UInt64", "Сверх лимита"),
            ("purchases", "UInt64", "Покупок"),
            ("revenue_tgrk", "Decimal(38, 6)", "Выручка, TGRK"),
            ("first_use", "Nullable(DateTime('UTC'))", "Первое использование"),
            ("last_use", "Nullable(DateTime('UTC'))", "Последнее использование"),
            ("promo_state", "LowCardinality(String)", "Статус"),
        ],
        "metrics": [
            ("uses_total", "sum(uses)", "Использовано", ",d"),
            ("limit_total", "sum(max_uses)", "Лимит", ",d"),
        ],
    },
    "cancellations_daily": {
        "description": "Отмены по дню отмены, с данными отменённой транзакции",
        "main_dttm": "event_date",
        "temporal": ["event_date", "tx_date"],
        "columns": [
            ("event_date", "Date", "Дата отмены (UTC)"),
            ("tx_date", "Nullable(Date)", "Дата транзакции"),
            ("reason", "LowCardinality(String)", "Причина"),
            _CUR, _SEG,
            ("transaction_type", "LowCardinality(String)", "Тип транзакции"),
            ("match_rule", "LowCardinality(String)", "Правило связи с транзакцией"),
            ("is_matched", "UInt8", "Транзакция найдена"),
            ("is_late_arrival", "UInt8", "Поздняя отмена"),
            ("arrival", "LowCardinality(String)", "Когда пришла отмена"),
            ("time_to_cancel", "LowCardinality(String)", "Время до отмены"),
            ("cancellations", "UInt64", "Отмен"),
            ("refund_amount", "Decimal(38, 4)", "Сумма возврата"),
            ("cancelled_tgrk", "Decimal(38, 6)", "Отменено, TGRK"),
            ("minutes_to_cancel_sum", "Int64", "Сумма минут до отмены"),
            ("minutes_to_cancel_cnt", "UInt64", "Отмен с известным временем"),
        ],
        "metrics": [
            ("cancellations_sum", "sum(cancellations)", "Отмены", ",d"),
            ("avg_minutes", "round(sum(minutes_to_cancel_sum) / nullIf(sum(minutes_to_cancel_cnt), 0), 1)",
             "Среднее время до отмены, мин", ",.1f"),
            ("late_pct", "round(sumIf(cancellations, is_late_arrival = 1) * 100 / nullIf(sum(cancellations), 0), 2)",
             "% поздних отмен", ".2f"),
            ("late_sum", "sumIf(cancellations, is_late_arrival = 1)", "Поздние отмены", ",d"),
            ("unmatched_sum", "sumIf(cancellations, is_matched = 0)", "Отмены без транзакции", ",d"),
            ("cancelled_amount_tgrk", "sum(cancelled_tgrk)", "Отменено, TGRK", ",.0f"),
        ],
    },
    "data_quality_daily": {
        "description": "Флаги качества транзакций по дням (одна транзакция может иметь несколько флагов)",
        "main_dttm": "event_date",
        "temporal": ["event_date"],
        "columns": [
            _DATE, _CUR, _SEG,
            ("quality_flag", "LowCardinality(String)", "Флаг качества"),
            ("tx_count", "UInt64", "Транзакций"),
        ],
        "metrics": [("flag_tx", "sum(tx_count)", "Транзакции", ",d")],
    },
    "source_reconciliation_daily": {
        "description": "Лямбда-сверка: откуда пришла транзакция (S3, Kafka, оба)",
        "main_dttm": "event_date",
        "temporal": ["event_date"],
        "columns": [
            _DATE, _CUR, _SEG,
            ("delivered_by", "LowCardinality(String)", "Источник"),
            ("tx_count", "UInt64", "Транзакций"),
            ("lag_sec_sum", "Int64", "Сумма задержки S3 от Kafka, с"),
            ("lag_sec_cnt", "UInt64", "Транзакций с задержкой"),
        ],
        "metrics": [
            ("src_tx", "sum(tx_count)", "Транзакции", ",d"),
            ("avg_lag_min", "round(sum(lag_sec_sum) / nullIf(sum(lag_sec_cnt), 0) / 60, 1)",
             "Средняя задержка S3 после Kafka, мин", ",.1f"),
        ],
    },
    "stage_rejects": {
        "description": "Строки, отброшенные в стейджинге",
        "main_dttm": None,
        "columns": [
            ("entity", "LowCardinality(String)", "Сущность"),
            ("record_source", "LowCardinality(String)", "Источник"),
            ("reject_reason", "LowCardinality(String)", "Причина"),
            ("rows", "UInt64", "Строк"),
        ],
        "metrics": [("rejected_rows", "sum(rows)", "Отброшено строк", ",d")],
    },
    "user_activity_daily": {
        "description": "Активные пользователи по дням: новые и вернувшиеся",
        "main_dttm": "event_date",
        "temporal": ["event_date"],
        "columns": [
            _DATE, _SEG,
            ("active_users", "UInt64", "Активных пользователей"),
            ("new_users", "UInt64", "Новых"),
            ("returning_users", "UInt64", "Вернувшихся"),
            ("tx_count", "UInt64", "Транзакций"),
            ("new_users_tx", "UInt64", "Транзакций новых"),
        ],
        "metrics": [
            ("new_users_sum", "sum(new_users)", "Новые пользователи", ",d"),
            ("returning_users_sum", "sum(returning_users)", "Вернувшиеся пользователи", ",d"),
            ("active_users_sum", "sum(active_users)", "Активные пользователи (сумма по дням)", ",d"),
        ],
    },
    "v_kafka_minutely": {
        "description": "Kafka: события по минутам за последние 24 часа (считается на лету)",
        "main_dttm": "minute",
        "temporal": ["minute", "last_load_dts"],
        "columns": [
            ("minute", "DateTime", "Минута (UTC)"),
            ("source_type", "String", "Тип события (_source)"),
            ("events", "UInt64", "Событий"),
            ("invalid_events", "UInt64", "Не JSON"),
            ("last_load_dts", "DateTime64(3, 'UTC')", "Последняя загрузка"),
        ],
        "metrics": [
            ("events_sum", "sum(events)", "События Kafka", ",d"),
            ("events_5m", "sumIf(events, minute >= now() - INTERVAL 5 MINUTE)", "Событий за 5 минут", ",d"),
            ("events_60m", "sumIf(events, minute >= now() - INTERVAL 60 MINUTE)", "Событий за час", ",d"),
            ("last_event_age", "dateDiff('second', max(last_load_dts), now())", "Секунд с последнего события", ",d"),
        ],
    },
    "v_kafka_transactions_recent": {
        "description": "Kafka: транзакции по минутам за последние 24 часа",
        "main_dttm": "minute",
        "temporal": ["minute"],
        "columns": [
            ("minute", "DateTime", "Минута (UTC)"),
            ("currency", "LowCardinality(String)", "Валюта"),
            ("transaction_type", "LowCardinality(String)", "Тип"),
            ("status", "LowCardinality(String)", "Статус"),
            ("transactions", "UInt64", "Транзакций"),
            ("amount", "Nullable(Decimal(38, 4))", "Сумма"),
        ],
        "metrics": [
            ("kafka_tx", "sum(transactions)", "Транзакции", ",d"),
            ("kafka_tx_15m", "sumIf(transactions, minute >= now() - INTERVAL 15 MINUTE)", "Транзакций за 15 минут", ",d"),
            ("kafka_amount_15m", "sumIf(amount, minute >= now() - INTERVAL 15 MINUTE)", "Сумма за 15 минут", ",.0f"),
        ],
    },
}

# ---------------------------------------------------------------- помощники для параметров графиков

def _time_filter(col: str = "event_date") -> dict:
    """Фильтр периода: его значение подставит нативный фильтр «Период» на дашборде."""
    return {"clause": "WHERE", "subject": col, "operator": "TEMPORAL_RANGE", "comparator": "No filter",
            "expressionType": "SIMPLE"}


def _sql_filter(sql: str) -> dict:
    return {"clause": "WHERE", "expressionType": "SQL", "sqlExpression": sql}


def _series(x: str, metrics: list, groupby: list | None = None, *, temporal: bool = False, grain: str = "P1D",
            stack: bool = False, filters: list | None = None, x_title: str = "", y_title: str = "",
            y_format: str = "SMART_NUMBER", horizontal: bool = False, sort_by_value: bool = False,
            extra: dict | None = None) -> dict:
    p = {
        "x_axis": x,
        "metrics": metrics,
        "groupby": groupby or [],
        "adhoc_filters": filters if filters is not None else [_time_filter()],
        "row_limit": 10000,
        "truncate_metric": True,
        "show_legend": True,
        "legendType": "scroll",
        "legendOrientation": "top",
        "x_axis_title": x_title,
        "x_axis_title_margin": 30 if x_title else 15,
        "y_axis_title": y_title,
        "y_axis_title_margin": 50 if y_title else 15,
        "y_axis_title_position": "Left",
        "y_axis_format": y_format,
        "rich_tooltip": True,
        "tooltipTimeFormat": "smart_date",
        "x_axis_time_format": "smart_date",
        "comparison_type": "values",
        "annotation_layers": [],
        "order_desc": True,
        "sort_series_type": "sum",
        "color_scheme": "supersetColors",
        "only_total": True,
        "zoomable": False,
        "orientation": "horizontal" if horizontal else "vertical",
        "x_axis_sort_asc": not sort_by_value,
        "x_axis_sort_series": "sum" if sort_by_value else "name",
        "x_axis_sort_series_ascending": not sort_by_value,
    }
    if temporal:
        p["time_grain_sqla"] = grain
    else:
        p["x_axis_sort"] = (metrics[0] if isinstance(metrics[0], str) else metrics[0]["label"]) if sort_by_value else x
    if stack:
        p["stack"] = "Stack"
        p["show_value"] = False
    if extra:
        p.update(extra)
    return p


def _big(metric: str, subheader: str = "", filters: list | None = None, fmt: str = "SMART_NUMBER") -> dict:
    return {"metric": metric, "subheader": subheader, "header_font_size": 0.4, "subheader_font_size": 0.15,
            "y_axis_format": fmt, "adhoc_filters": filters if filters is not None else [_time_filter()],
            "time_format": "smart_date"}


def _pie(groupby: str, metric: str, filters: list | None = None) -> dict:
    return {"groupby": [groupby], "metric": metric,
            "adhoc_filters": filters if filters is not None else [_time_filter()],
            "row_limit": 100, "sort_by_metric": True, "color_scheme": "supersetColors",
            "show_labels_threshold": 3, "show_legend": True, "legendType": "plain", "legendOrientation": "bottom",
            "label_type": "percent", "number_format": "SMART_NUMBER", "date_format": "smart_date",
            "show_labels": True, "labels_outside": True, "outerRadius": 70, "donut": True, "innerRadius": 40}


def _table_agg(groupby: list, metrics: list, filters: list | None = None, percent: list | None = None,
               order: str | None = None, extra: dict | None = None) -> dict:
    p = {"query_mode": "aggregate", "groupby": groupby, "metrics": metrics, "all_columns": [],
         "percent_metrics": percent or [], "adhoc_filters": filters if filters is not None else [_time_filter()],
         "order_by_cols": [], "row_limit": 1000, "server_page_length": 10, "order_desc": True,
         "table_timestamp_format": "smart_date", "show_cell_bars": True, "color_pn": True,
         "allow_rearrange_columns": False, "conditional_formatting": []}
    if order:
        p["timeseries_limit_metric"] = order
    if extra:
        p.update(extra)
    return p


# ---------------------------------------------------------------- графики
# key -> {title, viz, dataset, params}
CHARTS: dict[str, dict] = {
    # ---------- обзор
    "kpi_tx": {"title": "Транзакции", "viz": "big_number_total", "dataset": "tx_hourly",
               "params": _big("tx", "всего, без дублей S3/Kafka")},
    "kpi_purchases": {"title": "Покупки", "viz": "big_number_total", "dataset": "tx_hourly",
                      "params": _big("purchases", "purchase + completed")},
    "kpi_revenue": {"title": "Выручка, TGRK", "viz": "big_number_total", "dataset": "revenue_daily",
                    "params": _big("revenue", "положительные покупки минус отменённые")},
    "kpi_avg_check": {"title": "Средний чек, TGRK", "viz": "big_number_total", "dataset": "revenue_daily",
                      "params": _big("avg_check", "выручка / покупки в выручке", fmt=",.2f")},
    "kpi_cancel_pct": {"title": "% отменённых транзакций", "viz": "big_number_total", "dataset": "tx_hourly",
                       "params": _big("cancel_pct", "от всех транзакций", fmt=".2f")},

    "tx_by_hour": {
        "title": "Распределение транзакций по часам суток (UTC)", "viz": "echarts_timeseries_bar",
        "dataset": "tx_hourly",
        "params": _series("hour_of_day", ["tx"], ["transaction_type"], stack=True, x_title="Час суток, UTC",
                          y_title="Транзакции"),
    },
    "purchases_by_hour": {
        "title": "Покупки по часам суток (UTC), самые активные сверху", "viz": "table", "dataset": "tx_hourly",
        "params": _table_agg(["hour_of_day"], ["purchases"], filters=[_time_filter(), _sql_filter("is_purchase = 1")],
                             percent=["purchases"],
                             extra={"order_by_cols": ['["hour_of_day", true]'], "order_desc": False,
                                    "row_limit": 24, "server_page_length": 24}),
    },
    "purchases_by_hour_bar": {
        "title": "Покупки по часам суток, по валютам", "viz": "echarts_timeseries_bar", "dataset": "tx_hourly",
        "params": _series("hour_of_day", ["purchases"], ["currency"], stack=True, x_title="Час суток, UTC",
                          y_title="Покупки", filters=[_time_filter(), _sql_filter("is_purchase = 1")]),
    },
    "revenue_by_day": {
        "title": "Выручка в TGRK по дням (по валюте оплаты)", "viz": "echarts_timeseries_bar",
        "dataset": "revenue_daily",
        "params": _series("event_date", ["revenue"], ["currency"], temporal=True, stack=True,
                          x_title="", y_title="TGRK"),
    },
    "revenue_breakdown": {
        "title": "Из чего складывается выручка, TGRK", "viz": "table", "dataset": "revenue_daily",
        "params": _table_agg(["currency"], ["purchases_cnt", "amount_orig", "gross", "cancelled_amount", "revenue",
                                            "avg_check", "negative_amount", "refunds_amount"],
                             order="revenue", extra={"show_totals": True}),
    },
    "tx_timeline": {
        "title": "Транзакции по часам во времени", "viz": "echarts_timeseries_line", "dataset": "tx_hourly",
        "params": _series("event_hour", ["tx"], ["user_segment"], temporal=True, grain="PT1H",
                          extra={"zoomable": True, "markerEnabled": False, "seriesType": "line"}),
    },
    "tx_heatmap": {
        "title": "Транзакции: день недели × час (UTC)", "viz": "heatmap_v2", "dataset": "tx_hourly",
        "params": {"x_axis": "hour_of_day", "groupby": "weekday", "metric": "tx",
                   "adhoc_filters": [_time_filter()], "row_limit": 10000,
                   "linear_color_scheme": "superset_seq_1", "xscale_interval": 1, "yscale_interval": 1,
                   "normalize_across": "heatmap", "left_margin": "auto", "bottom_margin": "auto",
                   "value_bounds": [None, None], "y_axis_format": "SMART_NUMBER", "x_axis_time_format": "smart_date",
                   "show_legend": True, "show_percentage": True, "show_values": False,
                   "sort_x_axis": "alpha_asc", "sort_y_axis": "alpha_asc"},
    },

    # ---------- промокоды
    "promo_table": {
        "title": "Промокоды: использование против лимита (весь период)", "viz": "table",
        "dataset": "promo_code_summary",
        "params": {"query_mode": "raw",
                   "all_columns": ["promo_code", "promo_state", "expiry_date", "max_uses", "uses", "usage_pct",
                                   "real_uses", "expired_uses", "expired_uses_pct", "over_limit_uses", "purchases",
                                   "revenue_tgrk", "first_use", "last_use"],
                   "order_by_cols": ['["revenue_tgrk", false]'], "adhoc_filters": [], "row_limit": 1000,
                   "server_page_length": 20, "table_timestamp_format": "%Y-%m-%d", "show_cell_bars": True,
                   "color_pn": False, "allow_rearrange_columns": False,
                   "column_config": {"usage_pct": {"d3NumberFormat": ".1f"},
                                     "expired_uses_pct": {"d3NumberFormat": ".1f"},
                                     "revenue_tgrk": {"d3NumberFormat": ",.0f"}},
                   "conditional_formatting": [
                       {"column": "expired_uses_pct", "colorScheme": "#ACE1C4", "operator": "=", "targetValue": 0},
                       {"column": "expired_uses_pct", "colorScheme": "#EFA1AA", "operator": ">", "targetValue": 0},
                   ]},
    },
    "promo_vs_limit": {
        "title": "Использовано vs лимит", "viz": "echarts_timeseries_bar", "dataset": "promo_code_summary",
        "params": _series("promo_code", ["uses_total", "limit_total"], [], filters=[], x_title="",
                          y_title="Использования", extra={"x_axis_sort": "promo_code", "show_value": False}),
    },
    "promo_daily": {
        "title": "Использования промокодов по дням", "viz": "echarts_timeseries_bar", "dataset": "promo_usage_daily",
        "params": _series("event_date", ["uses_sum"], ["promo_code"], temporal=True, stack=True, y_title="Использования"),
    },
    "promo_expired": {
        "title": "Использования после истечения срока", "viz": "echarts_timeseries_bar",
        "dataset": "promo_usage_daily",
        "params": _series("promo_code", ["expired_sum", "uses_sum"], [], sort_by_value=True,
                          y_title="Использования"),
    },
    "promo_revenue": {
        "title": "Какие промокоды приносят выручку, TGRK", "viz": "echarts_timeseries_bar",
        "dataset": "promo_usage_daily",
        "params": _series("promo_code", ["promo_revenue"], [], sort_by_value=True, horizontal=True,
                          extra={"show_value": True, "show_legend": False}),
    },

    # ---------- тестовые vs реальные
    "seg_share": {
        "title": "Доля трафика: тестовые vs реальные", "viz": "pie", "dataset": "tx_hourly",
        "params": _pie("user_segment", "tx"),
    },
    "seg_by_day": {
        "title": "Транзакции по дням: тестовые vs реальные", "viz": "echarts_timeseries_bar", "dataset": "tx_hourly",
        "params": _series("event_date", ["tx"], ["user_segment"], temporal=True, stack=True),
    },
    "seg_by_daytype": {
        "title": "% тестового трафика: будни vs выходные", "viz": "echarts_timeseries_bar", "dataset": "tx_hourly",
        "params": _series("day_type", ["test_pct"], [], y_format=".2f", y_title="%",
                          extra={"show_value": True, "show_legend": False}),
    },
    "seg_revenue": {
        "title": "Выручка, если бы тестовых не исключали, TGRK", "viz": "echarts_timeseries_bar",
        "dataset": "revenue_daily",
        "params": _series("event_date", ["revenue"], ["user_segment"], temporal=True, stack=True, y_title="TGRK"),
    },
    "users_new_returning": {
        "title": "Пользователи по дням: новые vs вернувшиеся", "viz": "echarts_timeseries_bar",
        "dataset": "user_activity_daily",
        "params": _series("event_date", ["new_users_sum", "returning_users_sum"], [], temporal=True, stack=True,
                          y_title="Пользователи"),
    },

    # ---------- отмены
    "kpi_cancellations": {"title": "Отмены", "viz": "big_number_total", "dataset": "cancellations_daily",
                          "params": _big("cancellations_sum", "по дате отмены")},
    "kpi_avg_minutes": {"title": "Среднее время до отмены, мин", "viz": "big_number_total",
                        "dataset": "cancellations_daily", "params": _big("avg_minutes", "", fmt=",.1f")},
    "kpi_late_pct": {"title": "% поздних отмен", "viz": "big_number_total", "dataset": "cancellations_daily",
                     "params": _big("late_pct", "отмена пришла в следующий день или позже", fmt=".2f")},
    "kpi_unmatched": {"title": "Отмены без транзакции", "viz": "big_number_total", "dataset": "cancellations_daily",
                      "params": _big("unmatched_sum", "не нашли, что отменять")},
    "cancel_reasons": {"title": "Причины отмен", "viz": "pie", "dataset": "cancellations_daily",
                       "params": _pie("reason", "cancellations_sum")},
    "cancel_time": {
        "title": "Сколько проходит до отмены", "viz": "echarts_timeseries_bar", "dataset": "cancellations_daily",
        "params": _series("time_to_cancel", ["cancellations_sum"], ["reason"], stack=True, y_title="Отмены"),
    },
    "cancel_by_day": {
        "title": "Отмены по дням: в тот же день vs поздние", "viz": "echarts_timeseries_bar",
        "dataset": "cancellations_daily",
        "params": _series("event_date", ["cancellations_sum"], ["arrival"], temporal=True, stack=True),
    },
    "cancel_pct_by_type": {
        "title": "% отменённых по типу транзакции", "viz": "echarts_timeseries_bar", "dataset": "tx_hourly",
        "params": _series("transaction_type", ["cancel_pct"], ["status"], y_format=".2f", y_title="%",
                          extra={"show_value": True}),
    },

    # ---------- качество данных и источники
    "kpi_clean_pct": {"title": "% транзакций без проблем", "viz": "big_number_total", "dataset": "tx_hourly",
                      "params": _big("clean_pct", "нет ни одного флага (тестовый пользователь не считается)",
                                     fmt=".2f")},
    "quality_flags": {
        "title": "Проблемы в данных: транзакций с флагом", "viz": "echarts_timeseries_bar",
        "dataset": "data_quality_daily",
        "params": _series("quality_flag", ["flag_tx"], [], sort_by_value=True, horizontal=True,
                          filters=[_time_filter(), _sql_filter("quality_flag != 'clean'")],
                          extra={"show_value": True, "show_legend": False}),
    },
    "quality_by_day": {
        "title": "Флаги качества по дням", "viz": "echarts_timeseries_line", "dataset": "data_quality_daily",
        "params": _series("event_date", ["flag_tx"], ["quality_flag"], temporal=True,
                          filters=[_time_filter(), _sql_filter("quality_flag NOT IN ('clean', 'test_user')")]),
    },
    "source_split": {"title": "Кто доставил транзакцию: S3, Kafka или оба", "viz": "pie",
                     "dataset": "source_reconciliation_daily", "params": _pie("delivered_by", "src_tx")},
    "source_lag": {"title": "Kafka быстрее S3 в среднем, мин", "viz": "big_number_total",
                   "dataset": "source_reconciliation_daily",
                   "params": _big("avg_lag_min", "для транзакций, пришедших из обоих источников", fmt=",.1f")},
    "stage_rejects": {
        "title": "Отброшено при загрузке (не JSON, нет ключа)", "viz": "table", "dataset": "stage_rejects",
        "params": _table_agg(["entity", "record_source", "reject_reason"], ["rejected_rows"], filters=[]),
    },

    # ---------- real-time (Kafka)
    "rt_events_5m": {"title": "Событий Kafka за 5 минут", "viz": "big_number_total", "dataset": "v_kafka_minutely",
                     "params": _big("events_5m", "все типы событий", filters=[])},
    "rt_events_60m": {"title": "Событий Kafka за час", "viz": "big_number_total", "dataset": "v_kafka_minutely",
                      "params": _big("events_60m", "", filters=[])},
    "rt_last_event": {"title": "Секунд с последнего события", "viz": "big_number_total",
                      "dataset": "v_kafka_minutely",
                      "params": _big("last_event_age", "если растёт - продюсер молчит", filters=[])},
    "rt_by_minute": {
        "title": "Kafka: события по минутам за последний час", "viz": "echarts_timeseries_bar",
        "dataset": "v_kafka_minutely",
        "params": _series("minute", ["events_sum"], ["source_type"], temporal=True, grain="PT1M", stack=True,
                          filters=[_sql_filter("minute >= now() - INTERVAL 60 MINUTE")]),
    },
    "rt_tx_15m": {
        "title": "Транзакции из Kafka за 15 минут", "viz": "table", "dataset": "v_kafka_transactions_recent",
        "params": _table_agg(["currency", "transaction_type", "status"], ["kafka_tx_15m", "kafka_amount_15m"],
                             filters=[_sql_filter("minute >= now() - INTERVAL 15 MINUTE")],
                             order="kafka_tx_15m"),
    },
}

# ---------------------------------------------------------------- пояснения на вкладках (markdown)
MD_OVERVIEW = """### Как читать
* **Время везде UTC.**
* **Покупка** = `purchase` + `completed`.
* **Выручка** = покупки с суммой > 0, переведённые в TGRK по последнему известному курсу на момент покупки, **минус** отменённые покупки.
* Покупки с отрицательной суммой и возвраты (`refund`) в выручку не входят, они в таблице ниже отдельно.
* Фильтр **«Пользователи»** по умолчанию = только реальные. Тестовых можно добавить.

Подробно: `docs/marts.md`."""

MD_SEGMENTS = """### Тестовые пользователи
Тестовый = `is_test_user` в справочнике **или** UUID в списке `test_users`.

В выручку и основные графики они **не входят** (фильтр «Пользователи» = real). На этой вкладке фильтр не действует, чтобы было видно обе группы.

**Новый пользователь** = первая транзакция за всю историю в этот день. Данные начинаются 11.11, поэтому в первые дни почти все «новые»."""

MD_CANCEL = """### Отмены
* Связь отмены с транзакцией: тот же `transaction_id`, транзакция создана не позже отмены, при нескольких кандидатах приоритет у совпадающей суммы, затем последняя.
* **Поздняя** отмена = пришла в следующий UTC-день или позже (late-arriving data). Пересчёт витрин подтягивает её к уже загруженной транзакции.
* Даты на этой вкладке = **дата отмены**."""

MD_QUALITY = """### Флаги качества
Ничего не выбрасываем, только помечаем (`business_vault.transaction.quality_flags`).

`missing_user_id`, `unknown_user`, `duplicate_transaction_id`, `negative_amount`, `zero_amount`, `expired_promo`, `promo_over_limit`, `rate_first_known` (курса ещё не было, взят первый известный) и другие.

**Источник**: одна и та же транзакция из S3 и Kafka склеивается по хешу и считается один раз."""

MD_REALTIME = """### Real-time
Считается **на лету** из журнала Kafka (`stg.kafka_events`), без Airflow. Дашборд обновляется раз в минуту.

Время = момент записи сообщения в Kafka. Фильтры дашборда сюда не действуют.

Если цифры нулевые - продюсер сейчас ничего не шлёт."""

TABS = [
    {"id": "overview", "title": "Обзор", "rows": [
        [("chart", "kpi_tx", 2, 30), ("chart", "kpi_purchases", 2, 30), ("chart", "kpi_revenue", 3, 30),
         ("chart", "kpi_avg_check", 2, 30), ("chart", "kpi_cancel_pct", 3, 30)],
        [("chart", "tx_by_hour", 8, 60), ("md", MD_OVERVIEW, 4, 60)],
        [("chart", "purchases_by_hour", 4, 70), ("chart", "purchases_by_hour_bar", 8, 70)],
        [("chart", "revenue_by_day", 12, 60)],
        [("chart", "revenue_breakdown", 12, 40)],
        [("chart", "tx_timeline", 7, 60), ("chart", "tx_heatmap", 5, 60)],
    ]},
    {"id": "promo", "title": "Промокоды", "rows": [
        [("chart", "promo_table", 12, 60)],
        [("chart", "promo_vs_limit", 6, 60), ("chart", "promo_expired", 6, 60)],
        [("chart", "promo_daily", 8, 60), ("chart", "promo_revenue", 4, 60)],
    ]},
    {"id": "segments", "title": "Тестовые vs реальные", "rows": [
        [("chart", "seg_share", 4, 55), ("chart", "seg_by_daytype", 4, 55), ("md", MD_SEGMENTS, 4, 55)],
        [("chart", "seg_by_day", 6, 60), ("chart", "seg_revenue", 6, 60)],
        [("chart", "users_new_returning", 12, 60)],
    ]},
    {"id": "cancellations", "title": "Отмены", "rows": [
        [("chart", "kpi_cancellations", 3, 30), ("chart", "kpi_avg_minutes", 3, 30),
         ("chart", "kpi_late_pct", 3, 30), ("chart", "kpi_unmatched", 3, 30)],
        [("chart", "cancel_reasons", 4, 60), ("chart", "cancel_time", 8, 60)],
        [("chart", "cancel_by_day", 8, 60), ("md", MD_CANCEL, 4, 60)],
        [("chart", "cancel_pct_by_type", 12, 50)],
    ]},
    {"id": "quality", "title": "Качество данных", "rows": [
        [("chart", "kpi_clean_pct", 4, 30), ("chart", "source_lag", 4, 30), ("md", MD_QUALITY, 4, 50)],
        [("chart", "quality_flags", 6, 60), ("chart", "source_split", 6, 60)],
        [("chart", "quality_by_day", 8, 60), ("chart", "stage_rejects", 4, 60)],
    ]},
    {"id": "realtime", "title": "Real-time (Kafka)", "rows": [
        [("chart", "rt_events_5m", 3, 30), ("chart", "rt_events_60m", 3, 30), ("chart", "rt_last_event", 3, 30),
         ("md", MD_REALTIME, 3, 30)],
        [("chart", "rt_by_minute", 12, 60)],
        [("chart", "rt_tx_15m", 12, 50)],
    ]},
]

# ---------------------------------------------------------------- фильтры дашборда
FILTERS = [
    {"id": "period", "name": "Период (UTC)", "type": "filter_time", "column": "event_date",
     "exclude_tabs": ["realtime"],
     "default": {"filterState": {"value": "No filter"}, "extraFormData": {"time_range": "No filter"}, "ownState": {}}},
    {"id": "segment", "name": "Пользователи", "type": "filter_select", "dataset": "tx_hourly",
     "column": "user_segment", "exclude_tabs": ["segments", "realtime"],
     "description": "real = реальные, test = тестовые. По умолчанию только реальные.",
     "control": {"enableEmptyFilter": False, "defaultToFirstItem": False, "multiSelect": True,
                 "searchAllOptions": False, "inverseSelection": False},
     "default": {"filterState": {"value": ["real"], "label": "real"},
                 "extraFormData": {"filters": [{"col": "user_segment", "op": "IN", "val": ["real"]}]},
                 "ownState": {}}},
    {"id": "currency", "name": "Валюта", "type": "filter_select", "dataset": "tx_hourly", "column": "currency",
     "exclude_tabs": ["realtime"],
     "control": {"enableEmptyFilter": False, "defaultToFirstItem": False, "multiSelect": True,
                 "searchAllOptions": False, "inverseSelection": False},
     "default": {"filterState": {}, "extraFormData": {}, "ownState": {}}},
    {"id": "tx_type", "name": "Тип транзакции", "type": "filter_select", "dataset": "tx_hourly",
     "column": "transaction_type", "exclude_tabs": ["realtime"],
     "control": {"enableEmptyFilter": False, "defaultToFirstItem": False, "multiSelect": True,
                 "searchAllOptions": False, "inverseSelection": False},
     "default": {"filterState": {}, "extraFormData": {}, "ownState": {}}},
]

DASHBOARD = {
    "title": "Лаба 8: транзакционная аналитика",
    "slug": "lab8",
    "refresh_sec": 60,
}
