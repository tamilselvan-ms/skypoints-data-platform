from src.adapters import FileSpec
from src.ingestion import connect
from src.pipeline import run


def test_shared_warehouse_business_vectors(tmp_path, business_vectors):
    db_path = tmp_path / "vectors.duckdb"
    initial = [FileSpec.from_path(file) for file in business_vectors.initial]
    run(db_path, initial)
    with connect(db_path) as db:
        business_vectors.verify(db, updated=False)
    update = [FileSpec.from_path(file) for file in business_vectors.update]
    late = [FileSpec.from_path(file) for file in business_vectors.late]
    run(db_path, update)
    run(db_path, late + initial + update)
    with connect(db_path) as db:
        business_vectors.verify(db, updated=True)
