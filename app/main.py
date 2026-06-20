from fastapi import FastAPI, UploadFile, File
from .database import Base, engine, SessionLocal
from .models import ChunkMetadata
import os
from fastapi.responses import FileResponse

app = FastAPI()

Base.metadata.create_all(bind=engine)

CHUNK_SIZE = 1024 * 1024   # 1MB
nodes = [
     "storage_nodes/node1",
    "storage_nodes/node2",
    "storage_nodes/node3"
]

def split_into_chunks(data):
     chunks = []
     for i in range(0, len(data), CHUNK_SIZE):
          chunks.append(data[i:i + CHUNK_SIZE])
     
     return chunks

@app.get("/")
def home():
     return {"message": "Distributed Storage System"}


@app.post("/upload")
async def upload_file(file: UploadFile = File(...)):

    content = await file.read()

    chunks = split_into_chunks(content)

    db = SessionLocal()

    try:

        for i, chunk in enumerate(chunks):

            primary_node = nodes[i % len(nodes)]
            replica_node = nodes[(i + 1) % len(nodes)]

            chunk_name = f"{file.filename}_chunk_{i}"

            primary_path = os.path.join(primary_node, chunk_name)
            replica_path = os.path.join(replica_node, chunk_name)

            # Save primary copy
            with open(primary_path, "wb") as f:
                f.write(chunk)

            # Save replica copy
            with open(replica_path, "wb") as f:
                f.write(chunk)

            # Store primary metadata
            db.add(
                ChunkMetadata(
                    file_name=file.filename,
                    chunk_number=i,
                    node_name=os.path.basename(primary_node),
                    chunk_path=primary_path
                )
            )

            # Store replica metadata
            db.add(
                ChunkMetadata(
                    file_name=file.filename,
                    chunk_number=i,
                    node_name=os.path.basename(replica_node),
                    chunk_path=replica_path
                )
            )

        db.commit()

        return {
            "filename": file.filename,
            "chunks": len(chunks),
            "replication_factor": 2,
            "status": "stored successfully"
        }

    finally:
        db.close()


from collections import defaultdict
from fastapi.responses import FileResponse
import os

@app.get("/download/{filename}")
def download_file(filename: str):

    db = SessionLocal()

    try:

        metadata = (
            db.query(ChunkMetadata)
            .filter(ChunkMetadata.file_name == filename)
            .all()
        )

        if not metadata:
            return {"error": "File not found"}

        chunk_map = defaultdict(list)

        for row in metadata:
            chunk_map[row.chunk_number].append(row)

        output_path = f"downloads/{filename}"

        with open(output_path, "wb") as output_file:

            for chunk_number in sorted(chunk_map.keys()):

                chunk_found = False

                for replica in chunk_map[chunk_number]:

                    if os.path.exists(replica.chunk_path):

                        with open(replica.chunk_path, "rb") as chunk_file:
                            output_file.write(chunk_file.read())

                        chunk_found = True
                        break

                if not chunk_found:
                    return {
                        "error": f"All replicas missing for chunk {chunk_number}"
                    }

        return FileResponse(
            path=output_path,
            filename=filename,
            media_type="application/octet-stream"
        )

    finally:
        db.close()

        
@app.delete("/simulate-failure/{node_name}")
def simulate_failure(node_name: str):

    node_path = f"storage_nodes/{node_name}"

    if not os.path.exists(node_path):
        return {"error": "Node not found"}

    for file in os.listdir(node_path):
        os.remove(os.path.join(node_path, file))

    return {
        "message": f"{node_name} failed successfully"
    }