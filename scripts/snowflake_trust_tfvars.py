#!/usr/bin/env python3
"""Turn Snowflake's DESC output into Terraform variables for the read-only role's trust policy.

Snowflake issues an IAM user ARN and an external ID for the external volume (snowflake/02) and for the
catalog integration (snowflake/03). The second Terraform apply needs them (docs/runbooks/setup-order.md,
steps 4 to 6). This script reads the JSON that Snowflake CLI prints and writes a tfvars JSON file, so
nobody has to copy values by hand.

Example:
  snow sql -q "DESC EXTERNAL VOLUME LAKEHOUSE_ICEBERG_VOL" --format json > volume.json
  snow sql -q "DESC CATALOG INTEGRATION LAKEHOUSE_GLUE_CATALOG" --format json > catalog.json
  python scripts/snowflake_trust_tfvars.py --volume volume.json --catalog catalog.json \\
      --out terraform/environments/dev/snowflake.auto.tfvars.json

The values are identifiers, not secrets, but they are account specific, so the output file is ignored by git.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path


def find_values(obj: object, key: str) -> list[str]:
    """Find every value for `key` in Snowflake DESC output, however it is nested.

    DESC EXTERNAL VOLUME puts the IAM details inside a JSON string (property STORAGE_LOCATION_1).
    DESC CATALOG INTEGRATION returns one row per property, with the value in property_value.
    """
    found: list[str] = []
    if isinstance(obj, dict):
        lowered = {str(k).lower(): v for k, v in obj.items()}
        if str(lowered.get("property", "")).upper() == key and lowered.get("property_value"):
            found.append(str(lowered["property_value"]))
        for k, v in obj.items():
            if str(k).upper() == key and isinstance(v, str) and v:
                found.append(v)
            else:
                found.extend(find_values(v, key))
    elif isinstance(obj, list):
        for item in obj:
            found.extend(find_values(item, key))
    elif isinstance(obj, str) and obj.lstrip().startswith(("{", "[")):
        try:
            found.extend(find_values(json.loads(obj), key))
        except json.JSONDecodeError:
            pass
    return found


def one(values: list[str], what: str) -> str:
    unique = sorted(set(values))
    if len(unique) != 1:
        raise ValueError(f"Expected exactly one {what} in the DESC output, found {len(unique)}: {unique}")
    return unique[0]


def build_tfvars(volume: object, catalog: object) -> dict:
    volume_user = one(find_values(volume, "STORAGE_AWS_IAM_USER_ARN"), "STORAGE_AWS_IAM_USER_ARN")
    volume_id = one(find_values(volume, "STORAGE_AWS_EXTERNAL_ID"), "STORAGE_AWS_EXTERNAL_ID")
    glue_user = one(find_values(catalog, "GLUE_AWS_IAM_USER_ARN"), "GLUE_AWS_IAM_USER_ARN")
    glue_id = one(find_values(catalog, "GLUE_AWS_EXTERNAL_ID"), "GLUE_AWS_EXTERNAL_ID")
    if volume_user != glue_user:
        # The module trusts one Snowflake IAM user (setup-order.md, "Glue and Snowflake identities").
        raise ValueError(
            "Snowflake reported different IAM users for the external volume and the catalog integration. "
            "Extend the trust policy in terraform/modules/shared_environment to accept both."
        )
    return {"snowflake_iam_user_arn": volume_user, "snowflake_external_ids": sorted({volume_id, glue_id})}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--volume", required=True, type=Path, help="DESC EXTERNAL VOLUME as JSON")
    parser.add_argument("--catalog", required=True, type=Path, help="DESC CATALOG INTEGRATION as JSON")
    parser.add_argument("--out", required=True, type=Path, help="tfvars JSON file to write")
    args = parser.parse_args()
    try:
        tfvars = build_tfvars(json.loads(args.volume.read_text()), json.loads(args.catalog.read_text()))
    except ValueError as err:
        sys.exit(str(err))
    args.out.write_text(json.dumps(tfvars, indent=2) + "\n")
    print(f"Wrote {args.out} with {len(tfvars['snowflake_external_ids'])} external IDs")


if __name__ == "__main__":
    main()
