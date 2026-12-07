"""Generate the Power BI project (PBIP) from the exported gold tables.

    python powerbi/build_pbip.py

Reads powerbi/data/_schema.json (written by scripts/export_gold.py) and writes:

    NYCMobility.pbip
    NYCMobility.SemanticModel/   TMDL: tables, columns, Power Query partitions, measures,
                                 relationships, date table, DataFolder parameter
    NYCMobility.Report/          PBIR: theme, 5 report pages and their visuals

Everything is deterministic (IDs are UUID5 hashes of names), so re-running after a model
change gives a clean git diff. Open NYCMobility.pbip in Power BI Desktop.
"""

from __future__ import annotations

import json
import shutil
import uuid
from dataclasses import dataclass, field
from pathlib import Path

ROOT = Path(__file__).parent
NAME = "NYCMobility"
MODEL_DIR = ROOT / f"{NAME}.SemanticModel"
REPORT_DIR = ROOT / f"{NAME}.Report"
NS = uuid.UUID("5d1c1f4e-6a8b-4c43-9a0e-2b7c3f9d8e10")
SCHEMA_BASE = "https://developer.microsoft.com/json-schemas/fabric"

DEFAULT_DATA_FOLDER = "C:\\Projects\\Cloud-Data-Engineering-platform\\powerbi\\data\\"


def guid(*parts: str) -> str:
    return str(uuid.uuid5(NS, "|".join(parts)))


def short_id(*parts: str) -> str:
    return uuid.uuid5(NS, "|".join(parts)).hex[:20]


def q(name: str) -> str:
    """Quote a TMDL object name when needed."""
    return name if name.replace("_", "").isalnum() else "'" + name.replace("'", "''") + "'"


# --------------------------------------------------------------------------- model spec

TABLE_DESCRIPTIONS = {
    "dim_date": "Calendar (marked as date table).",
    "dim_borough": "Conformed borough dimension shared by subway and taxi facts.",
    "dim_taxi_zone": "TLC taxi zones.",
    "dim_subway_station": "MTA subway station complexes.",
    "fct_daily_mobility_by_borough": "Daily subway ridership vs taxi demand per borough, with weather.",
    "fct_mobility_hourly_citywide": "City-wide hourly subway ridership and taxi trips with hourly weather.",
    "fct_subway_ridership_daily": "Subway ridership per day and station complex.",
    "fct_taxi_trips_daily": "Taxi trips per day, pickup zone and service.",
    "rpt_pipeline_runs": "One row per source per ingestion run.",
    "rpt_data_quality_daily": "Daily data quality rule failures.",
    "rpt_platform_cost_daily": "Daily AWS + Databricks cost (empty outside a cloud deployment).",
}

RELATIONSHIPS = [
    ("fct_daily_mobility_by_borough", "date_key", "dim_date", "date_key"),
    ("fct_daily_mobility_by_borough", "borough_key", "dim_borough", "borough_key"),
    ("fct_mobility_hourly_citywide", "date_key", "dim_date", "date_key"),
    ("fct_subway_ridership_daily", "date_key", "dim_date", "date_key"),
    ("fct_subway_ridership_daily", "station_complex_id", "dim_subway_station",
     "station_complex_id"),
    ("fct_taxi_trips_daily", "date_key", "dim_date", "date_key"),
    ("fct_taxi_trips_daily", "pu_location_id", "dim_taxi_zone", "location_id"),
    ("dim_subway_station", "borough_key", "dim_borough", "borough_key"),
    ("dim_taxi_zone", "borough_key", "dim_borough", "borough_key"),
]

INT = "#,0"
PCT = "0.0%"
SIGNED_PCT = "+0.0%;-0.0%;0.0%"
USD = "\\$#,0"
USD2 = "\\$#,0.00"


@dataclass
class Measure:
    table: str
    name: str
    expr: str
    fmt: str
    folder: str
    description: str = ""


F = "fct_daily_mobility_by_borough"
H = "fct_mobility_hourly_citywide"
MEASURES = [
    Measure(F, "Subway Ridership", f"SUM({F}[subway_ridership])", INT, "Demand",
            "Subway entries (MTA hourly ridership)."),
    Measure(F, "Taxi Trips", f"SUM({F}[taxi_trips])", INT, "Demand"),
    Measure(F, "Taxi Passengers", f"SUM({F}[taxi_passengers])", INT, "Demand"),
    Measure(F, "Taxi Revenue", f"SUM({F}[taxi_revenue])", USD, "Demand"),
    Measure(F, "Subway Share %",
            "DIVIDE([Subway Ridership], [Subway Ridership] + [Taxi Passengers])", PCT, "Demand",
            "Subway riders as a share of subway riders + taxi passengers."),
    Measure(F, "Avg Fare per Trip", "DIVIDE([Taxi Revenue], [Taxi Trips])", USD2, "Demand"),
    Measure(F, "OMNY Adoption %", f"DIVIDE(SUM({F}[omny_ridership]), [Subway Ridership])", PCT,
            "Demand", "Share of subway entries paid with OMNY (contactless) instead of MetroCard."),
    Measure(F, "Subway Ridership 7D Avg",
            "AVERAGEX(DATESINPERIOD(dim_date[date_day], MAX(dim_date[date_day]), -7, DAY), "
            "[Subway Ridership])", INT, "Trends"),
    Measure(F, "Taxi Trips 7D Avg",
            "AVERAGEX(DATESINPERIOD(dim_date[date_day], MAX(dim_date[date_day]), -7, DAY), "
            "[Taxi Trips])", INT, "Trends"),
    Measure(H, "Avg Hourly Taxi Trips", f"AVERAGE({H}[taxi_trips])", INT, "Weather"),
    Measure(H, "Avg Hourly Subway Ridership", f"AVERAGE({H}[subway_ridership])", INT, "Weather"),
    Measure(H, "Wet Hours", f"CALCULATE(COUNTROWS({H}), {H}[is_wet_hour] = TRUE())", INT,
            "Weather", "Hours with at least 0.5 mm of precipitation."),
    Measure(H, "Taxi Trips per Hour (Wet)",
            f"CALCULATE([Avg Hourly Taxi Trips], {H}[is_wet_hour] = TRUE())", INT, "Weather"),
    Measure(H, "Taxi Trips per Hour (Dry)",
            f"CALCULATE([Avg Hourly Taxi Trips], {H}[is_wet_hour] = FALSE())", INT, "Weather"),
    Measure(H, "Rain Uplift Taxi %",
            "DIVIDE([Taxi Trips per Hour (Wet)] - [Taxi Trips per Hour (Dry)], "
            "[Taxi Trips per Hour (Dry)])", SIGNED_PCT, "Weather",
            "Change in average taxi trips per hour in wet vs dry hours (not adjusted for time of day)."),
    Measure(H, "Subway per Hour (Wet)",
            f"CALCULATE([Avg Hourly Subway Ridership], {H}[is_wet_hour] = TRUE())", INT, "Weather"),
    Measure(H, "Subway per Hour (Dry)",
            f"CALCULATE([Avg Hourly Subway Ridership], {H}[is_wet_hour] = FALSE())", INT, "Weather"),
    Measure(H, "Rain Change Subway %",
            "DIVIDE([Subway per Hour (Wet)] - [Subway per Hour (Dry)], [Subway per Hour (Dry)])",
            SIGNED_PCT, "Weather"),
    Measure("fct_subway_ridership_daily", "Station Ridership",
            "SUM(fct_subway_ridership_daily[ridership])", INT, "Stations"),
    Measure("fct_taxi_trips_daily", "Zone Taxi Trips", "SUM(fct_taxi_trips_daily[trips])", INT,
            "Zones"),
    Measure("fct_taxi_trips_daily", "Zone Revenue", "SUM(fct_taxi_trips_daily[total_revenue])",
            USD, "Zones"),
    Measure("fct_taxi_trips_daily", "Avg Tip %",
            "DIVIDE(SUM(fct_taxi_trips_daily[tip_amount]), SUM(fct_taxi_trips_daily[fare_amount]))",
            PCT, "Zones", "Tips as a share of the metered fare."),
    Measure("rpt_pipeline_runs", "Ingestion Runs", "COUNTROWS(rpt_pipeline_runs)", INT,
            "Pipeline"),
    Measure("rpt_pipeline_runs", "Records Ingested", "SUM(rpt_pipeline_runs[records])", INT,
            "Pipeline"),
    Measure("rpt_data_quality_daily", "DQ Failed Rows", "SUM(rpt_data_quality_daily[failed_rows])",
            INT, "Pipeline"),
    Measure("rpt_data_quality_daily", "DQ Failure Rate %",
            "DIVIDE(CALCULATE(SUM(rpt_data_quality_daily[failed_rows]), "
            "rpt_data_quality_daily[severity] = \"error\"), "
            "CALCULATE(SUM(rpt_data_quality_daily[checked_rows]), "
            "rpt_data_quality_daily[severity] = \"error\"))", "0.00%", "Pipeline",
            "Rows failing error-severity rules, averaged over rules."),
    Measure("rpt_platform_cost_daily", "Platform Cost (USD)",
            "SUM(rpt_platform_cost_daily[cost_usd])", USD2, "Pipeline"),
]

SORT_BY = {("dim_date", "month_name"): "month", ("dim_date", "day_name"): "day_of_week"}
DATA_CATEGORY = {("dim_subway_station", "latitude"): "Latitude",
                 ("dim_subway_station", "longitude"): "Longitude"}
NO_SUM_NAMES = {"year", "quarter", "month", "iso_week", "day_of_week", "hour_of_day",
                "peak_hour", "batch_id", "location_id", "latitude", "longitude"}


def column_meta(table: str, col: str, spark_type: str) -> dict:
    is_dim = table.startswith("dim_")
    numeric = spark_type in {"int", "bigint", "double", "float", "smallint"} or \
        spark_type.startswith("decimal")
    meta: dict = {}
    if spark_type in {"int", "bigint", "smallint"}:
        meta.update(dataType="int64", m="Int64.Type", fmt="0" if col.endswith(("_key", "_id"))
                    or col in NO_SUM_NAMES else INT)
    elif numeric:
        meta.update(dataType="double", m="type number", fmt="#,0.00")
    elif spark_type == "date":
        meta.update(dataType="dateTime", m="type date", fmt="yyyy-mm-dd")
    elif spark_type == "timestamp":
        meta.update(dataType="dateTime", m="type datetime", fmt="yyyy-mm-dd hh:nn")
    elif spark_type == "boolean":
        meta.update(dataType="boolean", m="type logical", fmt=None)
    else:
        meta.update(dataType="string", m="type text", fmt=None)

    key_like = col.endswith(("_key", "_id")) or col in NO_SUM_NAMES
    meta["summarize"] = "sum" if numeric and not key_like and not is_dim else "none"
    # Foreign keys in facts and surrogate keys are plumbing: hide them from report authors
    meta["hidden"] = col.endswith("_key") or (not is_dim and col in
                                              {"pu_location_id", "station_complex_id"})
    meta["isKey"] = (table, col) == ("dim_date", "date_day")
    meta["sortBy"] = SORT_BY.get((table, col))
    meta["category"] = DATA_CATEGORY.get((table, col))
    return meta


# --------------------------------------------------------------------------- TMDL writers

def m_partition(table: str, columns: list[tuple[str, str]]) -> list[str]:
    types = ",\n".join(f'\t\t\t{{"{c}", {column_meta(table, c, t)["m"]}}}'
                       for c, t in columns)
    body = f'''let
	Source = Csv.Document(
		File.Contents(DataFolder & "{table}.csv"),
		[Delimiter = ",", Encoding = 65001, QuoteStyle = QuoteStyle.Csv]
	),
	#"Promoted Headers" = Table.PromoteHeaders(Source, [PromoteAllScalars = true]),
	#"Empty To Null" = Table.ReplaceValue(
		#"Promoted Headers", "", null, Replacer.ReplaceValue,
		Table.ColumnNames(#"Promoted Headers")
	),
	#"Changed Type" = Table.TransformColumnTypes(
		#"Empty To Null",
		{{
{types}
		}},
		"en-US"
	)
in
	#"Changed Type"'''
    return ["\t\t\t\t" + line for line in body.splitlines()]


def table_tmdl(table: str, columns: list[tuple[str, str]]) -> str:
    lines = []
    if desc := TABLE_DESCRIPTIONS.get(table):
        lines.append(f"/// {desc}")
    lines += [f"table {q(table)}", f"\tlineageTag: {guid('table', table)}"]
    if table == "dim_date":
        lines.append("\tdataCategory: Time")
    lines.append("")

    for m in [m for m in MEASURES if m.table == table]:
        if m.description:
            lines.append(f"\t/// {m.description}")
        lines += [f"\tmeasure {q(m.name)} = {m.expr}",
                  f"\t\tformatString: {m.fmt}",
                  f"\t\tdisplayFolder: {m.folder}",
                  f"\t\tlineageTag: {guid('measure', table, m.name)}", ""]

    for col, spark_type in columns:
        meta = column_meta(table, col, spark_type)
        lines += [f"\tcolumn {q(col)}", f"\t\tdataType: {meta['dataType']}"]
        if meta["hidden"]:
            lines.append("\t\tisHidden")
        if meta["isKey"]:
            lines.append("\t\tisKey")
        if meta["fmt"]:
            lines.append(f"\t\tformatString: {meta['fmt']}")
        lines.append(f"\t\tlineageTag: {guid('column', table, col)}")
        if meta["category"]:
            lines.append(f"\t\tdataCategory: {meta['category']}")
        lines.append(f"\t\tsummarizeBy: {meta['summarize']}")
        lines.append(f"\t\tsourceColumn: {col}")
        if meta["sortBy"]:
            lines.append(f"\t\tsortByColumn: {meta['sortBy']}")
        lines += ["", "\t\tannotation SummarizationSetBy = Automatic", ""]

    lines += [f"\tpartition {q(table)} = m", "\t\tmode: import", "\t\tsource ="]
    lines += m_partition(table, columns)
    lines += ["", "\tannotation PBI_ResultType = Table", ""]
    return "\n".join(lines)


def write_model(schema: dict) -> None:
    if MODEL_DIR.exists():
        shutil.rmtree(MODEL_DIR)
    (MODEL_DIR / "definition" / "tables").mkdir(parents=True)
    tables = list(schema)

    (MODEL_DIR / "definition.pbism").write_text(json.dumps(
        {"version": "4.0", "settings": {}}, indent=2) + "\n")
    (MODEL_DIR / ".platform").write_text(json.dumps({
        "$schema": f"{SCHEMA_BASE}/gitIntegration/platformProperties/2.0.0/schema.json",
        "metadata": {"type": "SemanticModel", "displayName": NAME},
        "config": {"version": "2.0", "logicalId": guid("model")},
    }, indent=2) + "\n")

    d = MODEL_DIR / "definition"
    (d / "database.tmdl").write_text("database\n\tcompatibilityLevel: 1600\n\n")
    query_order = json.dumps(["DataFolder", *tables])
    (d / "model.tmdl").write_text("\n".join([
        "model Model",
        "\tculture: en-US",
        "\tdefaultPowerBIDataSourceVersion: powerBI_V3",
        "\tdiscourageImplicitMeasures",
        "\tsourceQueryCulture: en-US",
        "\tdataAccessOptions",
        "\t\tlegacyRedirects",
        "\t\treturnErrorValuesAsNull",
        "",
        "annotation __PBI_TimeIntelligenceEnabled = 0",
        "",
        f"annotation PBI_QueryOrder = {query_order}",
        "",
        *[f"ref table {q(t)}" for t in tables],
        "", "",
    ]))
    (d / "expressions.tmdl").write_text("\n".join([
        "/// Folder containing the exported gold CSV files (must end with a backslash)",
        "expression DataFolder =",
        f'\t\t"{DEFAULT_DATA_FOLDER}" meta [',
        "\t\t\tIsParameterQuery = true,",
        '\t\t\tType = "Text",',
        "\t\t\tIsParameterQueryRequired = true",
        "\t\t]",
        f"\tlineageTag: {guid('expression', 'DataFolder')}",
        "",
        "\tannotation PBI_ResultType = Text",
        "", "",
    ]))
    rel_lines = []
    for ft, fc, tt, tc in RELATIONSHIPS:
        if ft in schema and tt in schema:
            rel_lines += [f"relationship {guid('rel', ft, fc, tt, tc)}",
                          f"\tfromColumn: {q(ft)}.{q(fc)}",
                          f"\ttoColumn: {q(tt)}.{q(tc)}", ""]
    (d / "relationships.tmdl").write_text("\n".join(rel_lines) + "\n")

    for table, info in schema.items():
        cols = [(c, t) for c, t in info["columns"]]
        (d / "tables" / f"{table}.tmdl").write_text(table_tmdl(table, cols))


# --------------------------------------------------------------------------- report spec

def literal(value: str) -> dict:
    return {"expr": {"Literal": {"Value": value}}}


def field_ref(kind: str, table: str, prop: str) -> dict:
    return {kind: {"Expression": {"SourceRef": {"Entity": table}}, "Property": prop}}


def projection(ref: str) -> dict:
    """'table.column' for a column, '[Measure]' for a measure."""
    if ref.startswith("["):
        name = ref.strip("[]")
        table = next(m.table for m in MEASURES if m.name == name)
        return {"field": field_ref("Measure", table, name), "queryRef": f"{table}.{name}",
                "nativeQueryRef": name}
    table, col = ref.split(".", 1)
    return {"field": field_ref("Column", table, col), "queryRef": ref, "nativeQueryRef": col}


@dataclass
class Visual:
    type: str
    roles: dict[str, list[str]]
    x: float
    y: float
    w: float
    h: float
    title: str = ""
    sort_desc: str | None = None  # measure to sort by, descending
    objects: dict = field(default_factory=dict)


def card(measure: str, x, y, w=230, h=110) -> Visual:
    return Visual("card", {"Values": [measure]}, x, y, w, h, measure.strip("[]"))


PAGES: list[tuple[str, list[Visual]]] = [
    ("Overview", [
        Visual("slicer", {"Values": ["dim_borough.borough"]}, 20, 20, 200, 300, "Borough"),
        card("[Subway Ridership]", 240, 20, 240),
        card("[Taxi Trips]", 500, 20, 240),
        card("[Subway Share %]", 760, 20, 240),
        card("[Avg Fare per Trip]", 1020, 20, 240),
        # Two charts, not one dual-axis combo: subway (millions) and taxi (thousands) on
        # separate y-scales in one plot would imply a correlation the data doesn't show.
        Visual("lineChart", {"Category": ["dim_date.date_day"], "Y": ["[Subway Ridership]"]},
               240, 150, 500, 280, "Daily subway ridership"),
        Visual("lineChart", {"Category": ["dim_date.date_day"], "Y": ["[Taxi Trips]"]},
               760, 150, 500, 280, "Daily taxi trips"),
        Visual("clusteredColumnChart",
               {"Category": ["dim_date.day_name"], "Y": ["[Subway Ridership]"]},
               240, 450, 500, 250, "Subway ridership by weekday"),
        Visual("clusteredColumnChart",
               {"Category": ["dim_date.day_name"], "Y": ["[Taxi Trips]"]},
               760, 450, 500, 250, "Taxi trips by weekday"),
        card("[OMNY Adoption %]", 20, 340, 200, 110),
        card("[Taxi Revenue]", 20, 470, 200, 110),
    ]),
    ("Boroughs", [
        Visual("clusteredBarChart",
               {"Category": ["dim_borough.borough"], "Y": ["[Subway Ridership]"]},
               20, 20, 610, 330, "Subway ridership by borough", "[Subway Ridership]"),
        Visual("clusteredBarChart",
               {"Category": ["dim_borough.borough"], "Y": ["[Taxi Trips]"]},
               650, 20, 610, 330, "Taxi trips by pickup borough", "[Taxi Trips]"),
        Visual("tableEx",
               {"Values": ["dim_borough.borough", "[Subway Ridership]", "[Taxi Trips]",
                           "[Subway Share %]", "[Taxi Revenue]", "[OMNY Adoption %]"]},
               20, 370, 610, 330, "Borough summary", "[Subway Ridership]"),
        Visual("lineChart",
               {"Category": ["dim_date.date_day"], "Y": ["[Subway Share %]"],
                "Series": ["dim_borough.borough"]},
               650, 370, 610, 330, "Subway share of trips by borough"),
    ]),
    ("Weather impact", [
        card("[Rain Uplift Taxi %]", 20, 20, 300),
        card("[Rain Change Subway %]", 340, 20, 300),
        card("[Wet Hours]", 660, 20, 280),
        card("[Avg Hourly Taxi Trips]", 960, 20, 300),
        Visual("clusteredColumnChart",
               {"Category": [f"{H}.weather_condition"], "Y": ["[Avg Hourly Taxi Trips]"]},
               20, 150, 610, 270, "Avg taxi trips per hour by weather", "[Avg Hourly Taxi Trips]"),
        Visual("clusteredColumnChart",
               {"Category": [f"{H}.weather_condition"], "Y": ["[Avg Hourly Subway Ridership]"]},
               650, 150, 610, 270, "Avg subway ridership per hour by weather",
               "[Avg Hourly Subway Ridership]"),
        Visual("lineChart",
               {"Category": [f"{H}.hour_of_day"], "Y": ["[Avg Hourly Taxi Trips]"],
                "Series": [f"{H}.is_wet_hour"]},
               20, 440, 1240, 260, "Taxi trips by hour of day: wet (True) vs dry (False) hours"),
    ]),
    ("Stations & zones", [
        Visual("clusteredBarChart",
               {"Category": ["dim_subway_station.station_complex"], "Y": ["[Station Ridership]"]},
               20, 20, 610, 680, "Busiest subway stations", "[Station Ridership]"),
        Visual("clusteredBarChart",
               {"Category": ["dim_taxi_zone.zone"], "Y": ["[Zone Taxi Trips]"]},
               650, 20, 610, 330, "Busiest taxi pickup zones", "[Zone Taxi Trips]"),
        Visual("tableEx",
               {"Values": ["dim_taxi_zone.zone", "dim_taxi_zone.borough", "[Zone Taxi Trips]",
                           "[Zone Revenue]", "[Avg Tip %]"]},
               650, 370, 610, 330, "Pickup zones", "[Zone Taxi Trips]"),
    ]),
    ("Pipeline health", [
        card("[Ingestion Runs]", 20, 20, 290),
        card("[Records Ingested]", 330, 20, 290),
        card("[DQ Failure Rate %]", 640, 20, 300),
        card("[Platform Cost (USD)]", 960, 20, 300),
        Visual("tableEx",
               {"Values": ["rpt_pipeline_runs.source", "rpt_pipeline_runs.status",
                           "rpt_pipeline_runs.window_start", "rpt_pipeline_runs.window_end",
                           "[Records Ingested]"]},
               20, 150, 1240, 260, "Ingestion runs"),
        Visual("clusteredBarChart",
               {"Category": ["rpt_data_quality_daily.rule"], "Y": ["[DQ Failed Rows]"],
                "Series": ["rpt_data_quality_daily.severity"]},
               20, 430, 1240, 270, "Rows failing each data quality rule", "[DQ Failed Rows]"),
    ]),
]


def visual_json(page: str, idx: int, v: Visual) -> dict:
    name = short_id("visual", page, str(idx))
    query: dict = {"queryState": {role: {"projections": [projection(r) for r in refs]}
                                  for role, refs in v.roles.items()}}
    if v.sort_desc:
        query["sortDefinition"] = {
            "sort": [{"field": projection(v.sort_desc)["field"], "direction": "Descending"}],
            "isDefaultSort": True,
        }
    visual: dict = {"visualType": v.type, "query": query}
    if v.objects:
        visual["objects"] = v.objects
    if v.title:
        visual["visualContainerObjects"] = {"title": [{"properties": {
            "show": literal("true"),
            "text": literal("'" + v.title.replace("'", "''") + "'"),
        }}]}
    visual["drillFilterOtherVisuals"] = True
    return {
        "$schema": f"{SCHEMA_BASE}/item/report/definition/visualContainer/2.0.0/schema.json",
        "name": name,
        "position": {"x": v.x, "y": v.y, "z": (idx + 1) * 1000, "height": v.h, "width": v.w,
                     "tabOrder": (idx + 1) * 1000},
        "visual": visual,
    }


THEME = {
    "name": "NYC Mobility",
    "dataColors": ["#0039A6", "#FCCC0A", "#00933C", "#EE352E", "#FF6319", "#B933AD",
                   "#6CBE45", "#808183", "#996633", "#00ADD0"],
    "background": "#FFFFFF",
    "foreground": "#1F2937",
    "tableAccent": "#0039A6",
}


def write_json(path: Path, obj: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(obj, indent=2) + "\n")


def write_report(schema: dict) -> None:
    base_theme = REPORT_DIR / "StaticResources/SharedResources/BaseThemes/CY24SU10.json"
    keep = base_theme.read_bytes() if base_theme.exists() else None
    if REPORT_DIR.exists():
        shutil.rmtree(REPORT_DIR)
    if keep is None:
        raise SystemExit(f"Missing {base_theme} (Power BI base theme shipped with the repo)")
    base_theme.parent.mkdir(parents=True)
    base_theme.write_bytes(keep)

    theme_file = "NYCMobilityTheme.json"
    write_json(REPORT_DIR / "StaticResources/RegisteredResources" / theme_file, THEME)
    write_json(REPORT_DIR / "definition.pbir", {
        "version": "4.0",
        "datasetReference": {"byPath": {"path": f"../{NAME}.SemanticModel"}},
    })
    write_json(REPORT_DIR / ".platform", {
        "$schema": f"{SCHEMA_BASE}/gitIntegration/platformProperties/2.0.0/schema.json",
        "metadata": {"type": "Report", "displayName": NAME},
        "config": {"version": "2.0", "logicalId": guid("report")},
    })
    d = REPORT_DIR / "definition"
    write_json(d / "version.json", {
        "$schema": f"{SCHEMA_BASE}/item/report/definition/versionMetadata/1.0.0/schema.json",
        "version": "2.0.0",
    })
    write_json(d / "report.json", {
        "$schema": f"{SCHEMA_BASE}/item/report/definition/report/1.3.0/schema.json",
        "themeCollection": {
            "baseTheme": {"name": "CY24SU10", "reportVersionAtImport": "5.61",
                          "type": "SharedResources"},
            "customTheme": {"name": theme_file, "reportVersionAtImport": "5.61",
                            "type": "RegisteredResources"},
        },
        "layoutOptimization": "None",
        "resourcePackages": [
            {"name": "SharedResources", "type": "SharedResources", "items": [
                {"name": "CY24SU10", "path": "BaseThemes/CY24SU10.json", "type": "BaseTheme"}]},
            {"name": "RegisteredResources", "type": "RegisteredResources", "items": [
                {"name": theme_file, "path": theme_file, "type": "CustomTheme"}]},
        ],
        "settings": {
            "useStylableVisualContainerHeader": True,
            "exportDataMode": "AllowSummarizedAndUnderlying",
            "defaultDrillFilterOtherVisuals": True,
            "allowChangeFilterTypes": True,
            "useEnhancedTooltips": True,
        },
    })

    page_ids = []
    for page_name, visuals in PAGES:
        pid = short_id("page", page_name)
        page_ids.append(pid)
        pdir = d / "pages" / pid
        write_json(pdir / "page.json", {
            "$schema": f"{SCHEMA_BASE}/item/report/definition/page/1.4.0/schema.json",
            "name": pid,
            "displayName": page_name,
            "displayOption": "FitToPage",
            "height": 720,
            "width": 1280,
        })
        for i, v in enumerate(visuals):
            missing = [r for refs in v.roles.values() for r in refs
                       if not r.startswith("[") and r.split(".")[0] not in schema]
            if missing:
                raise SystemExit(f"{page_name}: visual uses unknown table(s): {missing}")
            vj = visual_json(page_name, i, v)
            write_json(pdir / "visuals" / vj["name"] / "visual.json", vj)
    write_json(d / "pages" / "pages.json", {
        "$schema": f"{SCHEMA_BASE}/item/report/definition/pagesMetadata/1.0.0/schema.json",
        "pageOrder": page_ids,
        "activePageName": page_ids[0],
    })

    write_json(ROOT / f"{NAME}.pbip", {
        "$schema": f"{SCHEMA_BASE}/pbip/pbipProperties/1.0.0/schema.json",
        "version": "1.0",
        "artifacts": [{"report": {"path": f"{NAME}.Report"}}],
        "settings": {"enableAutoRecovery": True},
    })


def check_references(schema: dict) -> None:
    """Fail fast if a measure, relationship or visual names a column that does not exist."""
    cols = {(t, c) for t, info in schema.items() for c, _ in info["columns"]}
    problems = []
    for ft, fc, tt, tc in RELATIONSHIPS:
        for t, c in [(ft, fc), (tt, tc)]:
            if (t, c) not in cols:
                problems.append(f"relationship column {t}.{c}")
    import re
    for m in MEASURES:
        for t, c in re.findall(r"(\w+)\[(\w+)\]", m.expr):
            if (t, c) not in cols:
                problems.append(f"measure {m.name}: {t}[{c}]")
    measure_names = {m.name for m in MEASURES}
    for page, visuals in PAGES:
        for v in visuals:
            for refs in v.roles.values():
                for r in refs:
                    if r.startswith("[") and r.strip("[]") not in measure_names:
                        problems.append(f"{page}: unknown measure {r}")
                    elif not r.startswith("[") and tuple(r.split(".", 1)) not in cols:
                        problems.append(f"{page}: unknown column {r}")
    if problems:
        raise SystemExit("Broken references:\n  " + "\n  ".join(problems))


def main() -> None:
    schema = json.loads((ROOT / "data" / "_schema.json").read_text())
    check_references(schema)
    write_model(schema)
    write_report(schema)
    print(f"Wrote {NAME}.pbip: {len(schema)} tables, {len(MEASURES)} measures, "
          f"{len(RELATIONSHIPS)} relationships, {len(PAGES)} pages, "
          f"{sum(len(v) for _, v in PAGES)} visuals")


if __name__ == "__main__":
    main()
