"""PyIceberg client for the shared REST catalog (the same catalog Spark uses as `lake`)."""

from pyiceberg.catalog import Catalog, load_catalog

from lakehouse.config import settings


def catalog() -> Catalog:
    s = settings()
    s3 = {"s3.region": s.s3_region}
    if s.s3_endpoint:  # SeaweedFS: explicit endpoint, static keys, path-style URLs
        s3 |= {"s3.endpoint": s.s3_endpoint, "s3.access-key-id": s.s3_access_key,
               "s3.secret-access-key": s.s3_secret_key.get_secret_value(), "s3.force-virtual-addressing": "false"}
    return load_catalog(
        "lake",
        type="rest",
        uri=s.iceberg_rest_uri,
        warehouse=s.warehouse,
        **s3,
    )
