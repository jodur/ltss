# LTSS: Long time state storage for Home Assistant

[![HACS Custom](https://img.shields.io/badge/HACS-Custom-41BDF5.svg)](https://hacs.xyz/docs/faq/custom_repositories/)
[![GitHub release](https://img.shields.io/github/v/release/jodur/ltss)](https://github.com/jodur/ltss/releases/latest)
[![License](https://img.shields.io/github/license/jodur/ltss)](LICENSE)

[![Open your Home Assistant instance and open this repository in HACS.](https://my.home-assistant.io/badges/hacs_repository.svg)](https://my.home-assistant.io/redirect/hacs_repository/?owner=jodur&repository=ltss&category=integration)

**Maintained fork** of [freol35241/ltss](https://github.com/freol35241/ltss), which is [no longer maintained](https://github.com/freol35241/ltss/issues/277). Kept working with current Home Assistant releases; see the changes below.

**New to TimescaleDB history in Home Assistant? Use [Scribe](https://github.com/jonathan-gtd/scribe) instead.** It is actively developed and offers more: asynchronous batched writes, compression and retention policies, hourly and daily rollups, entity/device/area context tables, a `scribe.query` action and Repairs notifications. It also ships a script to import an existing LTSS history.

**This fork is for existing LTSS users:** you have been recording with LTSS for a long time and have built Grafana dashboards, SQL sensors or other integrations on the `ltss` table. Moving to Scribe means a different schema (`states_raw` + `entities` instead of one `ltss` table, no PostGIS `location` column), so every query has to be rewritten. This fork lets you keep your data and queries as they are.

**Scope:** this fork keeps LTSS working when a new Home Assistant release breaks it. Feature requests and pull requests that add new options are not taken. Report breakage in the [issue tracker](https://github.com/jodur/ltss/issues).

**2.2.0:** works with Home Assistant 2026.12 (SQLAlchemy 2.1, issue freol35241/ltss#314), keeps retrying an unreachable database instead of dropping states, and pins its libraries to tested version ranges.

**2.2.1:** stores states whose attributes contain a NUL character (some Bluetooth devices put one in their name); PostgreSQL refused them before. The character is replaced by U+FFFD.

**2.3.0:** follows the current Home Assistant recorder more closely. LTSS now stops at the final write stage of shutdown, so states that change while Home Assistant stops (entities going unavailable) are stored too. Attributes are encoded with Home Assistant's own JSON encoder (orjson): faster, and NaN/Infinity values are stored as null instead of the row being refused. Stored data is otherwise unchanged.


**NOTE:** From version 2.0 LTSS requires at least Home Assistant 2023.3

**NOTE:** Starting 2020-09-13 attributes are stored with type JSONB instead of as a plain string, in addition a GIN index is created on this column by default. At first startup after updating of LTSS, migration of your DB happens automatically. Note that this can take a couple of minutes and HASS will not finish starting (i.e. frontend will not be available) until migration is done.

**WARNING:** I take no responsibility for any data loss that may happen as a result of this. Please make sure to backup your data before upgrading!

----

Enabling simple long time state storage (LTSS) for your sensor states in a PostgreSQL database.

The following extensions are required for full functionality:
* TimescaleDB
* PostGIS

LTSS automatically detects the available extensions and creates the necessary table accordingly. A PostgeSQL instance without those extensions can be used but will lack some features: efficient storing and accessing time-series data (without TimescaleDB) and directly accessing geolocation data of logged data (without PostGis).

This component is not to be considered as a replacement to the recorder component in Home Assistant but rather as an alternative to the InfluxDB component for more space-efficient long time storage of specific sensor states.

Nice to know:
* Fully SQL compatible -> works with the [SQL sensor](https://www.home-assistant.io/integrations/sql/) in Home Assistant
* Compatible with Grafana for visualization of time series:
    * https://blog.timescale.com/blog/grafana-time-series-exploration-visualization-postgresql-8c7baa9c3bfe/
    * https://grafana.com/docs/grafana/latest/features/datasources/postgres/

## Installation

Precondition
* Make sure that you PostgreSQL instance is up and running and that you have created a database, ```DB_NAME```. 
* I recommend the following docker image (includes postgis): https://hub.docker.com/r/timescale/timescaledb-ha to get started quickly and easy.
* If you are using an armv7-system (like raspberry pi) you can find a precompiled docker-image [here](https://hub.docker.com/repository/docker/dekiesel/timescaledb-postgis).


Manual installation:
* Put the ```ltss``` folder from ```custom_components``` folder in this repo to a folder named ```custom_components``` in your HA config folder

Installation through HACS (Home Assistant's Marketplace):
* Click the **Open this repository in HACS** button at the top of this page, or add `https://github.com/jodur/ltss` as a custom repository (category: Integration).
* Install **ltss** and restart Home Assistant.

Switching from the original freol35241/ltss:
* Remove the original LTSS in HACS, then install this one as above and restart. Your table, data and `configuration.yaml` stay as they are.


configuration.yaml
* Add a section to your HA configuration.yaml:

        ltss:
            db_url: postgresql://USER:PASSWORD@HOST_ADRESS/DB_NAME
            chunk_time_interval: 2592000000000
            include:
                domains:
                - sensor
                entities:
                - person.john_doe

**NOTE**: During the initial startup of the component, the extensions will be created on the specified database. This requires superuser priviligies on the PostgreSQL instance. Once the extensions are created, a user without superuser rights can be used! Ref: https://community.home-assistant.io/t/can-i-use-timescale-db-as-an-alternative-to-influx-db-in-homeassistant-for-grafana/120517/11

## Configuration

    ltss
    (map)(Required) 
    Enables the recorder integration. Only allowed once.

        db_url
        (string)(Required)
        The URL that points to your database. A plain `postgresql://` URL is
        connected through psycopg2; an explicit driver such as
        `postgresql+psycopg2://` is used as given.

        db_retry_wait
        (float)(Optional)
        Seconds between two attempts to reach the database. Defaults to 3.

        db_retry_limit
        (int)(Optional)
        Connection attempts at startup before LTSS gives up. Defaults to `null`:
        keep trying, without holding up Home Assistant's startup. While running,
        LTSS always waits for an unreachable database instead of dropping states.

        max_queue_size
        (int)(Optional)
        States held in memory while the database is unreachable. Defaults to
        50000 (about 100-150 MB at most); newer states are dropped (and
        logged) once it is full.

        chunk_time_interval
        (int)(Optional)
        The time interval to be used for chunking in TimescaleDB in microseconds. Defaults to 2592000000000 (30 days). Ignored for databases without TimescaleDB extension.

        exclude
        (map)(Optional)
        Configure which integrations should be excluded from recordings.

            domains
            (list)(Optional)
            The list of domains to be excluded from recordings.

            entities
            (list)(Optional)
            The list of entity ids to be excluded from recordings.

            entity_globs:
            (list)(Optional)
            Exclude all entities matching a listed pattern from recordings (e.g., `sensor.weather_*`).

        include
        (map)(Optional)
        Configure which integrations should be included in recordings. If set, all other entities will not be recorded.

            domains
            (list)(Optional)
            The list of domains to be included in the recordings.

            entities
            (list)(Optional)
            The list of entity ids to be included in the recordings.

            entity_globs:
            (list)(Optional)
            Include all entities matching a listed pattern from recordings (e.g., `sensor.weather_*`).

## Details
The states are stored in a single table ([hypertable](https://docs.timescale.com/latest/using-timescaledb/hypertables), when TimescaleDB is available) with the following layout:

| Column name: | time | entity_id | state | attributes | location [PostGIS-only] |
|:---:|:---:|:---:|:---:|:---:|:-----------------------:|
| Type: | timestamp with timezone | string | string | JSONB |       POINT(4326)       |
| Primary key: | x | x |  |  |  |
| Index: | x | x | x | x |                         |

### Only available with TimescaleDB:
[Chunk size](https://docs.timescale.com/latest/using-timescaledb/hypertables#best-practices) of the hypertable is configurable using the `chunk_time_interval` config option. It defaults to 2592000000000 microseconds (30 days).

### Only available with PosttGIS:
The location column is populated for those states where ```latitude``` and ```longitude``` is part of the state attributes.

## Credits
Big thanks to the authors of the [recorder component](https://github.com/home-assistant/home-assistant/tree/dev/homeassistant/components/recorder) for Home Assistant for a great starting point code-wise!
