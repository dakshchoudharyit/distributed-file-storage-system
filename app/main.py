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
async def upload_file(file : UploadFile = File(...)):
     content = await file.read()

     chunks = split_into_chunks(content)

     db = SessionLocal()
     try:
          for i, chunk in enumerate(chunks):

               node = nodes[i % len(nodes)]
               chunk_name = f"{file.filename}_chunk_{i}"
               chunk_path = os.path.join(node, chunk_name)
            # Save chunk to disk
               with open(chunk_path, "wb") as f:
                    f.write(chunk)

            # Save metadata to MySQL
               metadata = ChunkMetadata(
                file_name=file.filename,
                chunk_number=i,
                node_name=os.path.basename(node),
                chunk_path=chunk_path
               )

               db.add(metadata)

          db.commit()

          return {
            "filename": file.filename,
            "chunks": len(chunks),
            "status": "stored successfully"
        }

     finally:
        db.close()


@app.get("/download/{filename}")
def download_file(filename: str):

    db = SessionLocal()

    try:

        chunks = (
            db.query(ChunkMetadata)
            .filter(ChunkMetadata.file_name == filename)
            .order_by(ChunkMetadata.chunk_number)
            .all()
        )

        if not chunks:
            return {"error": "File not found"}

        output_path = f"downloads/{filename}"

        with open(output_path, "wb") as output_file:

            for chunk in chunks:

                with open(chunk.chunk_path, "rb") as chunk_file:

                    output_file.write(chunk_file.read())

        return FileResponse(
            path=output_path,
            filename=filename,
            media_type="application/octet-stream"
        )

    finally:
        db.close()