import datetime
from sqlalchemy.ext.declarative import declarative_base
from sqlalchemy import Column, DateTime, Integer, Table, Boolean
def fmt_column_value(value):
    if str(type(value)) in ["<class 'datetime.datetime'>", "<class 'datetime.date'>"]:
        return str(value)
    return value

Base = declarative_base()

class BaseModel(Base):
    """
    ElevateBase is extended version of Base Model with extra column and functions
    """

    __abstract__ = True
    __table__: Table

    id = Column(Integer, unique=True, autoincrement=True, nullable=False, index=True, primary_key=True)
    is_active = Column(Boolean, default=True)

    # Do we need to enable timezone for below two fields
    created_at = Column(DateTime, default=datetime.datetime.now)
    updated_at = Column(DateTime, default=datetime.datetime.now, onupdate=datetime.datetime.now)


    def to_dict(self):
        """
        Returns a dictionary representation of the database record, filtering out SQLAlchemy-specific items.
        """
        dict_repr = {column.name: fmt_column_value(getattr(self, column.name)) for column in self.__table__.columns if column.name not in ["password", "salt"]}
        return dict_repr

    @classmethod
    def get_by_id(cls, db, id):
        return db.query(cls).filter(cls.id == id).first()