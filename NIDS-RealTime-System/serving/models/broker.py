from sqlalchemy import Column, Integer, String
from sqlalchemy.ext.declarative import declarative_base

Base = declarative_base()

class Broker(Base):
    __tablename__ = 'brokers'

    id = Column(Integer, primary_key=True, index=True)
    name = Column(String, index=True)
    status = Column(String, index=True)
    confidence = Column(Integer)  # Assuming confidence is stored as an integer percentage

    def __repr__(self):
        return f"<Broker(id={self.id}, name={self.name}, status={self.status}, confidence={self.confidence})>"