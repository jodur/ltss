"""Support for recording details."""

import asyncio
import concurrent.futures
from contextlib import contextmanager
from datetime import datetime, timedelta
import logging
import queue
import threading
import time
import json
from typing import Any, Dict, Optional, Callable

import voluptuous as vol
from sqlalchemy import exc, create_engine, inspect, text
from sqlalchemy.engine import Engine, make_url
from sqlalchemy.orm import scoped_session, sessionmaker

import psycopg2

from homeassistant.const import (
    ATTR_ENTITY_ID,
    CONF_DOMAINS,
    CONF_ENTITIES,
    CONF_EXCLUDE,
    CONF_INCLUDE,
    EVENT_HOMEASSISTANT_FINAL_WRITE,
    EVENT_HOMEASSISTANT_START,
    EVENT_HOMEASSISTANT_STOP,
    EVENT_STATE_CHANGED,
    STATE_UNKNOWN,
)
from homeassistant.components import persistent_notification
from homeassistant.core import CoreState, HomeAssistant, callback
import homeassistant.helpers.config_validation as cv
from homeassistant.helpers.entityfilter import (
    convert_include_exclude_filter,
    INCLUDE_EXCLUDE_BASE_FILTER_SCHEMA,
)
from homeassistant.helpers.typing import ConfigType
import homeassistant.util.dt as dt_util

try:
    from homeassistant.helpers.json import json_bytes_strip_null
except ImportError:  # Home Assistant before 2023.3
    from homeassistant.helpers.json import JSONEncoder

    def _json_serializer(obj) -> str:
        return json.dumps(obj, cls=JSONEncoder)

else:

    def _json_serializer(obj) -> str:
        """Encode attributes the way the recorder does (orjson).

        Faster than json.dumps, and NaN/Infinity become null instead of
        invalid JSON that PostgreSQL refuses. SQLAlchemy needs a str.
        """
        return json_bytes_strip_null(obj).decode("utf-8")


from .models import Base, LTSS
from .migrations import check_and_migrate

_LOGGER = logging.getLogger(__name__)

DOMAIN = "ltss"

CONF_DB_URL = "db_url"
CONF_CHUNK_TIME_INTERVAL = "chunk_time_interval"

CONF_DB_RETRY_WAIT = "db_retry_wait"
CONF_DB_RETRY_LIMIT = "db_retry_limit"
CONF_MAX_QUEUE_SIZE = "max_queue_size"

DEFAULT_DB_RETRY_WAIT = 3.0
DEFAULT_MAX_QUEUE_SIZE = 50000


def force_psycopg2_driver(db_url: str) -> str:
    """Make a plain postgresql:// URL use the psycopg2 driver.

    SQLAlchemy 2.1 (Home Assistant 2026.12) picks psycopg (v3) for a bare
    postgresql:// URL, and that driver is not installed. An explicit driver
    in the configured URL is left alone.
    """
    url = make_url(db_url)
    if url.drivername in ("postgresql", "postgres"):
        url = url.set(drivername="postgresql+psycopg2")
    return url.render_as_string(hide_password=False)


CONFIG_SCHEMA = vol.Schema(
    {
        DOMAIN: INCLUDE_EXCLUDE_BASE_FILTER_SCHEMA.extend(
            {
                vol.Required(CONF_DB_URL): cv.string,
                # Seconds between two attempts to reach the database.
                vol.Optional(
                    CONF_DB_RETRY_WAIT, default=DEFAULT_DB_RETRY_WAIT
                ): cv.positive_float,
                # Connection attempts at startup; null (the default) = forever.
                vol.Optional(CONF_DB_RETRY_LIMIT, default=None): vol.Any(
                    None, cv.positive_int
                ),
                # States held in memory while the database is unreachable;
                # newer states are dropped once it is full.
                vol.Optional(
                    CONF_MAX_QUEUE_SIZE, default=DEFAULT_MAX_QUEUE_SIZE
                ): cv.positive_int,
                vol.Optional(
                    CONF_CHUNK_TIME_INTERVAL, default=2592000000000
                ): cv.positive_int,  # 30 days
            }
        )
    },
    extra=vol.ALLOW_EXTRA,
)


async def async_setup(hass: HomeAssistant, config: ConfigType) -> bool:
    """Set up LTSS."""
    conf = config[DOMAIN]

    db_url = conf.get(CONF_DB_URL)
    chunk_time_interval = conf.get(CONF_CHUNK_TIME_INTERVAL)
    entity_filter = convert_include_exclude_filter(conf)

    instance = LTSS_DB(
        hass=hass,
        uri=db_url,
        chunk_time_interval=chunk_time_interval,
        entity_filter=entity_filter,
        db_retry_wait=conf.get(CONF_DB_RETRY_WAIT),
        db_retry_limit=conf.get(CONF_DB_RETRY_LIMIT),
        max_queue_size=conf.get(CONF_MAX_QUEUE_SIZE),
    )
    instance.async_initialize()
    instance.start()

    if instance.db_retry_limit is None:
        # Retrying forever: do not hold up Home Assistant's startup while the
        # database is away. States are queued from now on and written once
        # the connection is up.
        return True
    return await instance.async_db_ready


class LTSS_DB(threading.Thread):
    """A threaded LTSS class."""

    def __init__(
        self,
        hass: HomeAssistant,
        uri: str,
        chunk_time_interval: int,
        entity_filter: Callable[[str], bool],
        db_retry_wait: float = DEFAULT_DB_RETRY_WAIT,
        db_retry_limit: Optional[int] = 10,
        max_queue_size: int = DEFAULT_MAX_QUEUE_SIZE,
    ) -> None:
        """Initialize the ltss."""
        threading.Thread.__init__(self, name="LTSS")

        self.hass = hass
        self.queue: Any = queue.Queue()
        self.recording_start = dt_util.utcnow()
        self.db_url = uri
        self.db_retry_wait = db_retry_wait
        self.db_retry_limit = db_retry_limit
        self.max_queue_size = max_queue_size
        self.stop_requested = threading.Event()
        self.dropped = 0
        self.chunk_time_interval = chunk_time_interval
        self.async_db_ready = asyncio.Future()
        self.engine: Any = None
        self.run_info: Any = None

        self.entity_filter = entity_filter

        self.get_session = None

    @callback
    def async_initialize(self):
        """Initialize the ltss."""
        self.hass.bus.async_listen(EVENT_STATE_CHANGED, self.event_listener)

        @callback
        def request_stop(event):
            """Stop retrying a database that is down when Home Assistant stops."""
            self.stop_requested.set()

        # Registered before connecting, so a startup that is still waiting for
        # the database does not keep Home Assistant from shutting down.
        self.hass.bus.async_listen_once(EVENT_HOMEASSISTANT_STOP, request_stop)

    def run(self):
        """Start processing events to save."""
        tries = 1
        connected = False

        while not connected and (
            self.db_retry_limit is None or tries <= self.db_retry_limit
        ):
            if self.stop_requested.is_set():
                return
            if tries != 1:
                self.stop_requested.wait(self.db_retry_wait)
            try:
                self._setup_connection()
                connected = True
                _LOGGER.debug("Connected to ltss database")
            except Exception as err:  # pylint: disable=broad-except
                if self._should_log_retry(tries):
                    _LOGGER.error(
                        "Error during connection setup (attempt %d): %s "
                        "(retrying in %s seconds)",
                        tries,
                        err,
                        self.db_retry_wait,
                    )
                tries += 1

        if not connected:

            @callback
            def connection_failed():
                """Connect failed tasks."""
                self.async_db_ready.set_result(False)
                persistent_notification.async_create(
                    self.hass,
                    "LTSS could not start, please check the log",
                    "LTSS",
                )

            self.hass.add_job(connection_failed)
            return

        shutdown_task = object()
        hass_started = concurrent.futures.Future()

        @callback
        def register():
            """Post connection initialize."""
            self.async_db_ready.set_result(True)

            async def shutdown(event):
                """Shut down the ltss at final write, like the recorder.

                States that change while Home Assistant stops (entities
                going unavailable) are still written this way.
                """
                self.stop_requested.set()
                if not hass_started.done():
                    hass_started.set_result(shutdown_task)
                self.queue.put(None)
                await self.hass.async_add_executor_job(self.join)

            self.hass.bus.async_listen_once(
                EVENT_HOMEASSISTANT_FINAL_WRITE, shutdown
            )

            if self.hass.state == CoreState.running:
                hass_started.set_result(None)
            else:

                @callback
                def notify_hass_started(event):
                    """Notify that hass has started."""
                    hass_started.set_result(None)

                self.hass.bus.async_listen_once(
                    EVENT_HOMEASSISTANT_START, notify_hass_started
                )

        self.hass.add_job(register)
        result = hass_started.result()

        # If shutdown happened before Home Assistant finished starting
        if result is shutdown_task:
            return

        while True:
            event = self.queue.get()

            if event is None:
                self._close_connection()
                self.queue.task_done()
                return

            # A database that is unreachable is waited for, however long it
            # takes: states queue up in memory (up to max_queue_size) and are
            # written once it is back. Only shutdown ends the wait.
            tries = 1
            updated = False
            while not updated:
                if tries != 1:
                    if self.stop_requested.wait(self.db_retry_wait):
                        _LOGGER.error(
                            "Home Assistant is stopping while the database is "
                            "unreachable: %d unwritten states are lost",
                            self.queue.qsize() + 1,
                        )
                        self._close_connection()
                        return
                try:
                    with self.get_session() as session:
                        with session.begin():
                            try:
                                row = LTSS.from_event(event)
                                session.add(row)
                            except (TypeError, ValueError):
                                _LOGGER.warning(
                                    "State is not JSON serializable: %s",
                                    event.data.get("new_state"),
                                )

                        updated = True

                except exc.OperationalError as err:
                    if self._should_log_retry(tries):
                        _LOGGER.error(
                            "Error in database connectivity (attempt %d, %d "
                            "states waiting): %s (retrying in %s seconds)",
                            tries,
                            self.queue.qsize() + 1,
                            err,
                            self.db_retry_wait,
                        )
                    tries += 1

                except exc.SQLAlchemyError:
                    updated = True
                    _LOGGER.exception("Error saving event: %s", event)

                except Exception:
                    updated = True
                    _LOGGER.exception("Error during saving of event: %s", event)

            if tries > 1:
                _LOGGER.warning(
                    "Database reachable again after %d attempts; writing %d "
                    "queued states",
                    tries,
                    self.queue.qsize(),
                )

            self.queue.task_done()

    @staticmethod
    def _should_log_retry(tries: int) -> bool:
        """Log the first few failures, then one in every hundred."""
        return tries <= 3 or tries % 100 == 0

    @callback
    def event_listener(self, event):
        """Listen for new events and put them in the process queue."""
        # Filer on entity_id
        entity_id = event.data.get(ATTR_ENTITY_ID)
        state = event.data.get("new_state")

        if entity_id is not None and state is not None and state.state != STATE_UNKNOWN:
            if self.entity_filter(entity_id):
                if self.queue.qsize() >= self.max_queue_size:
                    self.dropped += 1
                    if self.dropped == 1 or self.dropped % 1000 == 0:
                        _LOGGER.error(
                            "LTSS queue is full (%d states): %d states dropped "
                            "so far. Is the database reachable?",
                            self.max_queue_size,
                            self.dropped,
                        )
                    return
                if self.dropped:
                    _LOGGER.warning(
                        "LTSS queue has room again; %d states were dropped",
                        self.dropped,
                    )
                    self.dropped = 0
                self.queue.put(event)

    def _setup_connection(self):
        """Ensure database is ready to fly."""

        if self.engine is not None:
            self.engine.dispose()

        self.engine = create_engine(
            force_psycopg2_driver(self.db_url),
            echo=False,
            # Test pooled connections before use, so a database restart does
            # not cost a failed write per stale connection.
            pool_pre_ping=True,
            json_serializer=_json_serializer,
        )

        inspector = inspect(self.engine)

        with self.engine.connect() as con:
            con = con.execution_options(isolation_level="AUTOCOMMIT")
            available_extensions = {
                row.name: row.installed_version
                for row in con.execute(
                    text("SELECT name, installed_version FROM pg_available_extensions")
                )
            }

            # create table if necessary
            if not inspector.has_table(LTSS.__tablename__):
                self._create_table(available_extensions)

            if "timescaledb" in available_extensions:
                # chunk_time_interval can be adjusted even after first setup
                try:
                    con.execute(
                        text(
                            f"""SELECT set_chunk_time_interval('{LTSS.__tablename__}', {
                                self.chunk_time_interval})"""
                        )
                    )
                except exc.ProgrammingError as exception:
                    if isinstance(exception.orig, psycopg2.errors.UndefinedTable):
                        # The table does exist but is not a hypertable, not much we can do except log that fact
                        _LOGGER.exception(
                            "TimescaleDB is available as an extension but the LTSS table is not a hypertable!"
                        )
                    else:
                        raise

        # check if table has been set up with location extraction
        if "location" in [
            column_conf["name"]
            for column_conf in inspector.get_columns(LTSS.__tablename__)
        ]:
            # activate location extraction in model/ORM
            LTSS.activate_location_extraction()

        # Migrate to newest schema if required
        check_and_migrate(self.engine)

        self.get_session = scoped_session(sessionmaker(bind=self.engine))

    def _create_table(self, available_extensions):
        _LOGGER.info("Creating LTSS table")
        with self.engine.connect() as con:
            con = con.execution_options(isolation_level="AUTOCOMMIT")
            if "postgis" in available_extensions:
                _LOGGER.info(
                    "PostGIS extension is available, activating location extraction..."
                )
                con.execute(text("CREATE EXTENSION IF NOT EXISTS postgis CASCADE"))

                # activate location extraction in model/ORM to add necessary column when calling create_all()
                LTSS.activate_location_extraction()

            Base.metadata.create_all(self.engine)

            if "timescaledb" in available_extensions:
                _LOGGER.info(
                    "TimescaleDB extension is available, creating hypertable..."
                )
                con.execute(text("CREATE EXTENSION IF NOT EXISTS timescaledb CASCADE"))

                # Create hypertable
                con.execute(
                    text(
                        f"""SELECT create_hypertable(
                                '{LTSS.__tablename__}',
                                'time',
                                if_not_exists => TRUE);"""
                    )
                )

    def _close_connection(self):
        """Close the connection."""
        self.engine.dispose()
        self.engine = None
        self.get_session = None
