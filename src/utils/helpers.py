import hashlib
import os
import jwt
from sqlalchemy import text
from datetime import datetime, timedelta

SECRET_KEY = os.environ.get("SECRET_KEY", "")


def password_hashing(password, salt=None):
    """
    Password hashing method, Return hash_password and salt
    :param password: password to be hashed,
    :param salt: Default is none, If salt is not passed new salt will be generated
    :return: password_hash, salt
    """
    if not salt:
        # create salt based on urandom
        salt = os.urandom(8).hex()
    hash = hashlib.sha512()
    # TODO: shouldn't this update function use password, salt??
    hash.update(('%s%s' % (password, salt)).encode('utf-8'))
    password_hash = hash.hexdigest()
    return (password_hash, salt)

def create_access_token(data: dict, expires_delta: timedelta = timedelta(minutes=60 * 24)):
    to_encode = data.copy()
    expire = datetime.utcnow() + expires_delta
    to_encode.update({"exp": expire})

    encoded_jwt = jwt.encode(to_encode, SECRET_KEY, algorithm="HS256")
    return encoded_jwt


def execute_raw_query(session, query, params={}):
    """
    Executes a raw SQL query with optional schema switching and parameters.

    :param session: SQLAlchemy session object
    :param query: Raw SQL query as a string
    :param schema: One or multiple schemas as a comma-separated value (default to SCHEMA_NAME)
    :param params: Dictionary of parameters to safely inject into the query
    :return: Result set of the query
    """
    try:
        # Prepare the query with SQLAlchemy's text function and execute with params
        result = session.execute(text(query), params)

        # Fetch and return result
        rows = result.fetchall()
        return rows
    except Exception as e:
        # Rollback in case of error
        session.rollback()
        print(f"Error: {e}")
        return None
