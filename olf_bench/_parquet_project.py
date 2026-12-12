"""The projects of scenarios E and F: large Parquet files through Bronze, Silver and Gold.

Scenario E of OpenLakeForge/openlakeforge-bench#22 measures what a single multi-gigabyte Parquet file costs each
layer. `scripts/prepare_taxi_parquet.py` builds the file from NYC TLC yellow-taxi records and writes a manifest of
its row count and aggregates. `generate` writes the project around it: one Parquet source, one Floe contract, one
Gold product, and the file shipped in the project-code image the way scenario B ships its CSV fixtures.

    python -m olf_bench parquet-project --data .tmp/taxi/trips.parquet --output .tmp/parquet-project

Scenario F (`generate_dropped`) uses the same layers over a corpus of about 1 TB that
`scripts/stage_parquet_corpus.py` dropped in the stage's Bronze bucket, split over several entities
(`trips_00`, `trips_01`, ...) because Floe runs a domain's entities in parallel but one entity's files one after
another. Gold's marts read every entity.
"""

from __future__ import annotations

import json
import shutil
from collections.abc import Sequence
from pathlib import Path

from olf_bench._many_tables import _DEFINITIONS, _FLOE, _PROFILE, _write

DOMAIN = "mobility"
SOURCE = "taxi"
ENTITY = "trips"
PRODUCT = "trip_summary"
SILVER_SCHEMA = f"{DOMAIN}_silver"
SILVER_TABLE = f"{SILVER_SCHEMA}.{ENTITY}"
GOLD_SCHEMA = f"{PRODUCT}_gold"

# manifest column type -> Floe contract type
_CONTRACT_TYPES = {"int64": "integer", "double": "number", "timestamp[us]": "datetime", "string": "string"}


def generate(output: Path, *, data: Path, manifest: dict) -> dict:
    """Write the project to `output`, replacing it, and return what `expected.json` records."""
    if not data.is_file():
        raise ValueError(f"{data} is not a file")
    code = _write_project(
        output,
        entities=(ENTITY,),
        columns=manifest["columns"],
        profile=_PROFILE.replace("acme-many-tables", "acme-large-parquet"),
        loader=_LOADER,
    )
    examples = code / "bronze" / SOURCE / "examples"
    examples.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(data, examples / f"{ENTITY}.parquet")
    facts = ("source", "file", "file_bytes", "sha256", "row_groups", "compression")
    expected = _expected(
        manifest["aggregates"], {ENTITY: manifest["aggregates"]["rows"]}, {key: manifest[key] for key in facts}
    )
    _write(output / "expected.json", json.dumps(expected, indent=2, sort_keys=True) + "\n")
    return expected


def generate_dropped(output: Path, *, corpus: dict, profile: Path) -> dict:
    """Scenario F's project, over the corpus `scripts/stage_parquet_corpus.py` dropped and described in `corpus`.

    `profile` is the operator's cloud `openlakeforge.yaml`, copied as it is: provider, region, node sizing and the
    project image's registry are theirs to set.
    """
    expected = dropped_expected(corpus)
    _write_project(
        output,
        entities=tuple(sorted(corpus["entities"])),
        columns=corpus["columns"],
        profile=profile.read_text(encoding="utf-8"),
        loader=_DROP_LOADER,
    )
    _write(output / "expected.json", json.dumps(expected, indent=2, sort_keys=True) + "\n")
    return expected


def dropped_expected(corpus: dict) -> dict:
    """What Silver and Gold must hold after one load of the dropped `corpus`."""
    entities = corpus["entities"]
    for name, entity in entities.items():
        if entity["prefix"] != f"{SOURCE}/{name}/":
            raise ValueError(f"entity {name} must sit under {SOURCE}/{name}/, where Silver reads it")
    facts = ("source", "files", "file_bytes", "corpus_bytes", "bucket")
    rows = {name: entity["rows"] for name, entity in entities.items()}
    return _expected(corpus["aggregates"], rows, {key: corpus[key] for key in facts})


def _expected(aggregates: dict, rows: dict[str, int], facts: dict) -> dict:
    return {
        **facts,
        "silver": {f"{SILVER_SCHEMA}.{name}": {"rows": count} for name, count in sorted(rows.items())},
        "gold": {
            f"{GOLD_SCHEMA}.mart_trip_totals": {
                "rows": 1,
                "trips": aggregates["rows"],
                "total_amount_sum": aggregates["total_amount_sum"],
                "trip_distance_sum": aggregates["trip_distance_sum"],
            },
            f"{GOLD_SCHEMA}.mart_trips_by_payment": {
                "rows": len(aggregates["by_payment_type"]),
                "by_payment_type": aggregates["by_payment_type"],
            },
        },
    }


def _write_project(output: Path, *, entities: Sequence[str], columns: dict, profile: str, loader: str) -> Path:
    """Everything but the data: profile, governance, Bronze source and loader, Floe contracts, Gold product."""
    unknown = sorted({kind for kind in columns.values() if kind not in _CONTRACT_TYPES})
    if unknown:
        raise ValueError(f"no contract type for Parquet type(s): {', '.join(unknown)}")
    if output.exists():
        shutil.rmtree(output)
    code = output / "lakehouse_code"

    _write(output / "openlakeforge.yaml", profile)
    _write(code / "governance.yml", _GOVERNANCE)
    _write(code / "definitions.py", _DEFINITIONS)
    for package in (
        "",
        "bronze",
        "silver",
        "gold",
        "pipelines",
        "pipelines/dagster",
        "dashboards",
        "dashboards/superset",
    ):
        _write(code / package / "__init__.py", "")
    _write(
        code / "silver" / "floe.yml",
        _FLOE.replace("acme-many-tables", "acme-large-parquet").replace("many-table", "large-Parquet"),
    )
    _write(code / "silver" / "sources.yml", _SOURCES)

    bronze = code / "bronze" / SOURCE
    _write(bronze / "source.yaml", _source_descriptor(entities))
    _write(bronze / "dlt" / "__init__.py", "")
    _write(bronze / "dlt" / f"{SOURCE}.py", loader.replace("__ENTITIES__", _tuple(entities)))

    silver = code / "silver" / DOMAIN
    _write(silver / "__init__.py", "")
    _write(silver / "contracts" / "floe" / "_domain.yml", _domain())
    for entity in entities:
        _write(silver / "contracts" / "floe" / f"{entity}.yml", _entity(entity, columns))

    gold = code / "gold" / PRODUCT
    _write(gold / "__init__.py", "")
    _write(gold / "dbt" / "dbt_project.yml", _DBT_PROJECT)
    _write(
        gold / "dbt" / "packages.yml",
        "packages:\n  - local: \"{{ env_var('OPENLAKEFORGE_DBT_PACKAGES_DIR') }}/openlakeforge_dbt\"\n",
    )
    _write(gold / "dbt" / "models" / "sources.yml", _dbt_sources(entities))
    _write(gold / "dbt" / "models" / "gold" / "schema.yml", _DBT_SCHEMA)
    _write(gold / "dbt" / "models" / "gold" / "mart_trip_totals.sql", _mart_totals(entities))
    _write(gold / "dbt" / "models" / "gold" / "mart_trips_by_payment.sql", _mart_by_payment(entities))
    _write(code / "pipelines" / "dagster" / f"{PRODUCT}.py", _PIPELINE.replace("__ENTITIES__", _tuple(entities)))
    return code


def _tuple(names: Sequence[str]) -> str:
    return "(" + "".join(f'"{name}", ' for name in names).rstrip(" ") + ")"


_GOVERNANCE = f"""\
apiVersion: openlakeforge.io/v1beta2
kind: Governance
domains:
  - name: {DOMAIN}
    displayName: Mobility
    description: Generated domain for the large-Parquet benchmark.
    status: active
    products:
      - id: {PRODUCT}
        displayName: Trip summary
        description: Trip count and totals of the Silver trips tables, overall and per payment type.
        status: active
"""

_SOURCES = f"""\
sources:
  - name: "{SOURCE}"
    format: "parquet"
    path: "{SOURCE}/{{{{resource}}}}"
    storage: "lakehouse_bronze"
    options: {{ glob: "*.parquet" }}
"""


def _source_descriptor(entities: Sequence[str]) -> str:
    lines = [
        "apiVersion: openlakeforge.io/v1beta1",
        "kind: Source",
        f"name: {SOURCE}",
        "displayName: NYC taxi trips",
        "description: Large Parquet files of NYC TLC yellow-taxi trip records for the large-Parquet benchmark.",
        "status: active",
        "resources:",
    ]
    for entity in entities:
        lines += [f"  - name: {entity}", "    description: Taxi trips."]
    return "\n".join(lines) + "\n"


_LOADER = f'''\
"""Bronze loader for the large-Parquet benchmark: upload the file as it is.

Parquet needs no parsing to land: the object store takes the file whole, and the row count is in its footer. The
upload streams in multipart chunks, so memory stays flat whatever the file size.
"""

from __future__ import annotations

import os
from pathlib import Path

import boto3
import pyarrow.parquet as pq
from botocore.client import Config
from openlakeforge_runtime.bronze_csv import BronzeLoadResult

ENTITIES = __ENTITIES__

_RAW_DIR = Path(__file__).resolve().parents[1] / "examples"


def load_{SOURCE}_entities_to_bronze(
    entities: tuple[str, ...],
    raw_dir: Path | None = None,
) -> dict[str, BronzeLoadResult]:
    raw_dir = raw_dir or _RAW_DIR
    bucket = os.environ["OPENLAKEFORGE_STORAGE_BRONZE_BUCKET"]
    client = boto3.client(
        "s3",
        endpoint_url=os.environ.get("AWS_ENDPOINT_URL_S3"),
        region_name=os.environ.get("AWS_REGION") or os.environ.get("AWS_DEFAULT_REGION") or "us-east-1",
        config=Config(s3={{"addressing_style": "path"}}),
    )
    results = {{}}
    for entity in entities:
        if entity not in ENTITIES:
            raise ValueError(f"unsupported entity for Bronze load: {{entity}}")
        source_file = raw_dir / f"{{entity}}.parquet"
        rows = pq.ParquetFile(source_file).metadata.num_rows
        key = f"{SOURCE}/{{entity}}/{{entity}}.parquet"
        client.upload_file(str(source_file), bucket, key)
        results[entity] = BronzeLoadResult(
            entity=entity, rows=rows, uri=f"s3://{{bucket}}/{{key}}", source_file=str(source_file)
        )
    return results
'''

_DROP_LOADER = f'''\
"""Bronze loader for the cloud cost benchmark: check a delivery already dropped in the Bronze bucket.

The sender (`scripts/stage_parquet_corpus.py`) drops each entity's Parquet files under `{SOURCE}/<entity>/` and a
delivery manifest under `{SOURCE}/_delivery/<entity>.json`. Landing is done; this step checks the delivery against
the manifest, every file present at its size and nothing extra, and reports the manifest's row count. It reads no
data: Silver reads the files.
"""

from __future__ import annotations

import json
import os
from pathlib import Path

import boto3
from botocore.client import Config
from openlakeforge_runtime.bronze_csv import BronzeLoadResult

ENTITIES = __ENTITIES__
MANIFEST_KEY = "{SOURCE}/_delivery/{{entity}}.json"


def load_{SOURCE}_entities_to_bronze(
    entities: tuple[str, ...],
    raw_dir: Path | None = None,
) -> dict[str, BronzeLoadResult]:
    bucket = os.environ["OPENLAKEFORGE_STORAGE_BRONZE_BUCKET"]
    client = boto3.client(
        "s3",
        endpoint_url=os.environ.get("AWS_ENDPOINT_URL_S3"),
        region_name=os.environ.get("AWS_REGION") or os.environ.get("AWS_DEFAULT_REGION") or "us-east-1",
        config=Config(s3={{"addressing_style": "path"}}),
    )
    results = {{}}
    for entity in entities:
        if entity not in ENTITIES:
            raise ValueError(f"unsupported entity for Bronze load: {{entity}}")
        key = MANIFEST_KEY.format(entity=entity)
        manifest = json.loads(client.get_object(Bucket=bucket, Key=key)["Body"].read())
        sizes = {{}}
        for page in client.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=manifest["prefix"]):
            for item in page.get("Contents", []):
                sizes[item["Key"]] = item["Size"]
        missing = [name for name in manifest["keys"] if sizes.get(name) != manifest["file_bytes"]]
        extra = sorted(set(sizes) - set(manifest["keys"]))
        if missing or extra:
            raise RuntimeError(
                f"delivery s3://{{bucket}}/{{manifest['prefix']}} does not match {{key}}: "
                f"{{len(missing)}} missing or wrong-sized, {{len(extra)}} unexpected"
            )
        results[entity] = BronzeLoadResult(
            entity=entity,
            rows=manifest["rows"],
            uri=f"s3://{{bucket}}/{{manifest['prefix']}}",
            source_file=f"s3://{{bucket}}/{{key}}",
        )
    return results
'''


def _domain() -> str:
    return f'''name: "{DOMAIN}"
defaults:
  incremental_mode: "none"
  sink:
    write_mode: "overwrite"
    accepted:
      format: "iceberg"
      path: "{DOMAIN}/{{{{entity.name}}}}"
      storage: "lakehouse_silver"
      iceberg: {{ catalog: "iceberg_catalog", namespace: "{SILVER_SCHEMA}" }}
    rejected: {{ format: "csv", path: "floe/rejected/{DOMAIN}/{{{{entity.name}}}}", storage: "lakehouse_silver" }}
  policy: {{ severity: "reject" }}
  schema:
    normalize_columns: {{ enabled: true, strategy: "snake_case" }}
'''


def _entity(entity: str, columns: dict[str, str]) -> str:
    lines = [
        f'name: "{entity}"',
        f'source: {{ ref: "{SOURCE}", resource: "{entity}" }}',
        "schema:",
        "  columns:",
    ]
    # Every column is nullable: the TLC data has nulls and out-of-range values, and a rejected row would make
    # Silver hold fewer rows than the file, which the benchmark must report as a finding, not hide.
    lines += [
        f'    - {{ name: "{name}", type: "{_CONTRACT_TYPES[kind]}", nullable: true }}' for name, kind in columns.items()
    ]
    return "\n".join(lines) + "\n"


_DBT_PROJECT = f"""\
name: {PRODUCT}
version: "1.0.0"
config-version: 2

profile: {PRODUCT}

model-paths: ["models"]
macro-paths: []
target-path: "target"
clean-targets: ["target", "dbt_packages"]

models:
  {PRODUCT}:
    +database: "{{{{ env_var('OPENLAKEFORGE_CATALOG_NAME') }}}}"
    +materialized: table
    +on_table_exists: replace
    +meta:
      dagster:
        group: {PRODUCT}
    gold:
      +tags: ["{DOMAIN}", "{PRODUCT}", "gold"]
"""


def _dbt_sources(entities: Sequence[str]) -> str:
    lines = [
        "version: 2",
        "",
        "sources:",
        "  - name: silver",
        "    database: \"{{ env_var('OPENLAKEFORGE_CATALOG_NAME') }}\"",
        f"    schema: \"{{{{ env_var('OPENLAKEFORGE_CATALOG_SCHEMA_PREFIX', '') }}}}{SILVER_SCHEMA}\"",
        "    description: Silver taxi trips.",
        "    tables:",
    ]
    lines += [f"      - name: {entity}" for entity in entities]
    return "\n".join(lines) + "\n"


_DBT_SCHEMA = """\
version: 2

models:
  - name: mart_trip_totals
    description: Trip count and totals over every Silver trips table, one row.
  - name: mart_trips_by_payment
    description: Trip count and total amount per payment type.
"""


def _trips(entities: Sequence[str]) -> str:
    """Every Silver trips table as one relation."""
    selects = [
        f"    select payment_type, total_amount, trip_distance from {{{{ source('silver', '{entity}') }}}}"
        for entity in entities
    ]
    return "(\n" + "\n    union all\n".join(selects) + "\n) as trips"


def _mart_totals(entities: Sequence[str]) -> str:
    return f"""\
select
    count(*) as trips,
    sum(total_amount) as total_amount_sum,
    sum(trip_distance) as trip_distance_sum
from {_trips(entities)}
"""


def _mart_by_payment(entities: Sequence[str]) -> str:
    return f"""\
select
    coalesce(cast(payment_type as varchar), 'null') as payment_type,
    count(*) as trips,
    sum(total_amount) as total_amount_sum
from {_trips(entities)}
group by 1
"""


_PIPELINE = f'''\
from __future__ import annotations

from openlakeforge_runtime.product_dagster import ProductDefinitionSpec, build_product_definitions

{PRODUCT.upper()}_SILVER_INPUTS = __ENTITIES__

{PRODUCT.upper()}_GOLD_ASSETS = ("mart_trip_totals", "mart_trips_by_payment")

defs = build_product_definitions(
    ProductDefinitionSpec(
        domain="{DOMAIN}",
        product="{PRODUCT}",
        silver_inputs={PRODUCT.upper()}_SILVER_INPUTS,
        bronze_inputs=tuple(("{SOURCE}", table) for table in {PRODUCT.upper()}_SILVER_INPUTS),
        gold_assets={PRODUCT.upper()}_GOLD_ASSETS,
    )
)
'''
