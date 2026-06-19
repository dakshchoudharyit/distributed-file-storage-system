from sqlalchemy import Column, Integer, String
from .database import Base

class ChunkMetadata(Base):
    __tablename__ = "chunk_metadata"

    id = Column(Integer, primary_key=True)

    file_name = Column(String(255))

    chunk_number = Column(Integer)

    node_name = Column(String(50))

    chunk_path = Column(String(255))