
from pathlib import Path
from minio import Minio

# MinIO connection
client = Minio(
    "localhost:9000",
    access_key="supplyadmin",
    secret_key="supplyflow_local_2026",
    secure=False
)

BUCKET = "supplyflow"
ORC_DIR = Path("data/orc")

# Create bucket if it doesn't exist
if not client.bucket_exists(BUCKET):
    client.make_bucket(BUCKET)

# Upload ORC files
for file in ORC_DIR.glob("*.orc"):

    table_name = file.stem.lower().replace(" ", "_")

    object_name = f"bronze/{table_name}/data.orc"

    client.fput_object(
        BUCKET,
        object_name,
        str(file)
    )

    print(f"Uploaded: {object_name}")

print("\nAll ORC files uploaded successfully!")
