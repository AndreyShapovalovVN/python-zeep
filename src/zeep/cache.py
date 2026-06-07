import base64
import datetime
import errno
import hashlib
import logging
import os
import threading
from contextlib import contextmanager
from typing import Any, Dict, Tuple, Union, cast

try:
    from redis import Redis
except ImportError:
    Redis = None

import platformdirs

# The sqlite3 is not available on Google App Engine so we handle the
# ImportError here and set the sqlite3 var to None.
# See https://github.com/mvantellingen/python-zeep/issues/243
try:
    import sqlite3
except ImportError:
    sqlite3 = None  # type: ignore

logger = logging.getLogger(__name__)


class Base:
    """Base class for caching backends."""

    def add(self, url, content):
        raise NotImplementedError()

    def get(self, url):
        raise NotImplementedError()


class VersionedCacheBase(Base):
    """Versioned base class for caching backends.
    Note when subclassing a version class attribute must be provided.
    """

    def _encode_data(self, data):
        """Helper function for encoding cacheable content as base64.
        :param data: Content to be encoded.
        :rtype: bytes
        """
        data = base64.b64encode(data)
        return self._version_string + data

    def _decode_data(self, data):
        """Helper function for decoding base64 cached content.
        :param data: Content to be decoded.
        :rtype: bytes
        """
        if data.startswith(self._version_string):
            return base64.b64decode(data[len(self._version_string) :])

    @property
    def _version_string(self):
        """Expose the version prefix to be used in content serialization.
        :rtype: bytes
        """
        assert getattr(self, "_version", None) is not None, (
            "A version must be provided in order to use the VersionedCacheBase backend."
        )
        prefix = "$ZEEP:%s$" % self._version
        return bytes(prefix.encode("ascii"))


class InMemoryCache(Base):
    """Simple in-memory caching using dict lookup with support for timeouts"""

    #: global cache, thread-safe by default
    _cache: Dict[str, Tuple[datetime.datetime, Union[bytes, str]]] = {}

    def __init__(self, timeout=3600):
        self._timeout = timeout

    def add(self, url, content):
        logger.debug("Caching contents of %s", url)
        if not isinstance(content, (str, bytes)):
            raise TypeError(
                "a bytes-like object is required, not {}".format(type(content).__name__)
            )
        self._cache[url] = (datetime.datetime.now(datetime.timezone.utc), content)

    def get(self, url):
        try:
            created, content = self._cache[url]
        except KeyError:
            pass
        else:
            if not _is_expired(created, self._timeout):
                logger.debug("Cache HIT for %s", url)
                return content
        logger.debug("Cache MISS for %s", url)
        return None


class SqliteCache(VersionedCacheBase):
    """Cache contents via a sqlite database on the filesystem."""

    _version = "1"

    def __init__(self, path=None, timeout=3600):
        if sqlite3 is None:
            raise RuntimeError("sqlite3 module is required for the SqliteCache")

        # No way we can support this when we want to achieve thread safety
        if path == ":memory:":
            raise ValueError(
                "The SqliteCache doesn't support :memory: since it is not "
                + "thread-safe. Please use zeep.cache.InMemoryCache()"
            )

        self._lock = threading.RLock()
        self._timeout = timeout
        self._db_path = path if path else _get_default_cache_path()

        # Initialize db
        with self.db_connection() as conn:
            cursor = conn.cursor()
            cursor.execute(
                """
                CREATE TABLE IF NOT EXISTS request
                (
                    created
                    timestamp,
                    url
                    text,
                    content
                    text
                )
                """
            )
            conn.commit()

    @contextmanager
    def db_connection(self):
        assert sqlite3

        with self._lock:
            connection = sqlite3.connect(
                self._db_path, detect_types=sqlite3.PARSE_DECLTYPES
            )
            yield connection
            connection.close()

    def add(self, url, content):
        logger.debug("Caching contents of %s", url)
        data = self._encode_data(content)

        with self.db_connection() as conn:
            cursor = conn.cursor()
            cursor.execute("DELETE FROM request WHERE url = ?", (url,))
            cursor.execute(
                "INSERT INTO request (created, url, content) VALUES (?, ?, ?)",
                (datetime.datetime.now(datetime.timezone.utc), url, data),
            )
            conn.commit()

    def get(self, url):
        with self.db_connection() as conn:
            cursor = conn.cursor()
            cursor.execute("SELECT created, content FROM request WHERE url=?", (url,))
            rows = cursor.fetchall()

        if rows:
            created, data = rows[0]
            if not _is_expired(created, self._timeout):
                logger.debug("Cache HIT for %s", url)
                return self._decode_data(data)
        logger.debug("Cache MISS for %s", url)


class RedisCache(Base):
    """
    Provides a caching mechanism backed by Redis.

    This class is designed for caching purposes, used Redis as the underlying
    storage. It supports caching content with a specified time-to-live (TTL) and
    identifying cached data through unique keys derived from URLs. The cache can
    accommodate both storing and retrieving cached data, making it suitable for
    applications requiring temporary storage of frequently accessed resources.

    :ivar redis_client: A Redis client instance is used to interact with Redis.
    :type redis_client: Redis
    :ivar ttl: The time-to-live (in seconds) for cached content.
    :type ttl: Int
    :ivar prefix: The prefix used to generate cache keys.
    :type prefix: String
    """

    _version = "1"

    def __new__(cls, path: str | Any | None = None, timeout: int = 3600):
        if Redis is None:
            logger.warning("Redis is not installed, caching will not be available")
            return InMemoryCache(timeout=timeout)

        if isinstance(path, str):
            redis_client = Redis.from_url(path)
        elif isinstance(path, Redis):
            redis_client = path
        else:
            raise TypeError("path must be str or Redis")

        try:
            redis_client.ping()
        except Exception as e:
            logger.warning(
                "Could not connect to Redis: %s. Caching will not be available. Error: %s",
                path,
                e,
            )
            return InMemoryCache(timeout=timeout)

        instance = super().__new__(cls)
        instance._redis_client = redis_client
        return instance

    def __init__(self, path: str | Redis | None = None, timeout: int = 3600):
        """
        Initializes a cache object for managing data with Redis as a backend.

        :param path: A Redis connection URL as a string or an instance of the Redis client
            object. If none is provided, a TypeError is raised.
        :param timeout: The time-to-live (TTL) for the cached data, specified in seconds.
            Defaults to 3600 seconds (1 hour).

        :raises TypeError: If `path` is not a string or an instance of Redis.
        """
        self.redis_client = self._redis_client
        self.ttl = timeout
        self.prefix = "zeep:cache:"

    def _key(self, url: str) -> str:
        digest = hashlib.sha256(url.encode("utf-8")).hexdigest()
        return f"{self.prefix}{digest}"

    def add(self, url: str, content: bytes):
        """
        Adds content to the cache associated with a specific URL.

        This function caches the provided content using the URL as a key. The content is
        stored in the cache for the configured time-to-live (TTL) period. The key used for
        caching is generated from the URL, which ensures that the content is identifiable
        and retrievable.

        :param url: The URL to serve as the key for caching. It must be a string.
        :param content: The content to cache, provided as a sequence of bytes.
        :return: None
        """
        logger.debug("Caching contents of %s", url)
        key = self._key(url)
        self.redis_client.set(key, content, ex=self.ttl)

    def get(self, url: str) -> bytes | None:
        """
        Retrieve content from a cache based on the provided URL. If the content is
        found in the cache (cache hit), it is returned. Otherwise, it logs a cache
        miss and returns None.

        :param url: The URL used to retrieve the cached content.
        :type url: String
        :return: The cached content as bytes if the key exists in the cache; None
            otherwise.
        :rtype: Bytes or None
        """
        key = self._key(url)
        content = cast(bytes | None, self.redis_client.get(key))
        if content:
            logger.debug("Cache HIT for %s", url)
            return content
        logger.debug("Cache MISS for %s", url)
        return None


def _is_expired(value, timeout):
    """Return boolean if the value is expired"""
    if timeout is None:
        return False

    now = datetime.datetime.now(datetime.timezone.utc)
    max_age = value.replace(tzinfo=datetime.timezone.utc)
    max_age += datetime.timedelta(seconds=timeout)
    return now > max_age


def _get_default_cache_path():
    path = platformdirs.user_cache_dir("zeep", False)
    try:
        os.makedirs(path)
    except OSError as exc:
        if exc.errno == errno.EEXIST and os.path.isdir(path):
            pass
        else:
            raise
    return os.path.join(path, "cache.db")
