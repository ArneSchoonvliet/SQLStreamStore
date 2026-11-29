/* The schema of package 6.0.0: what PostgresStreamStore.GetSchemaCreationScript() returned at git tag
   v6.0.0, with the schema name still as __schema__.
   A fixture for the migration tests: never edit it. */
CREATE SEQUENCE IF NOT EXISTS __schema__.streams_seq
  START 1;

CREATE TABLE IF NOT EXISTS __schema__.streams (
  id                   CHAR(42)      NOT NULL,
  id_original          VARCHAR(1000) NOT NULL,
  id_internal          INT           NOT NULL DEFAULT nextval('__schema__.streams_seq'),
  version              INT           NOT NULL DEFAULT (-1),
  position             BIGINT        NOT NULL DEFAULT (-1),
  max_age              INT           NULL,
  max_count            INT           NULL,
  CONSTRAINT pk_streams PRIMARY KEY (id_internal),
  CONSTRAINT uq_streams_id UNIQUE (id),
  CONSTRAINT ck_version_gte_negative_one CHECK (version >= -1)
);

CREATE INDEX IF NOT EXISTS ix_id_original
  ON __schema__.streams (id_original);

CREATE INDEX IF NOT EXISTS ix_id_original_reversed
  ON __schema__.streams (REVERSE(id_original));

COMMENT ON SCHEMA __schema__
IS '{ "version": 3 }';

ALTER SEQUENCE __schema__.streams_seq
  OWNED BY __schema__.streams.id_internal;

CREATE SEQUENCE IF NOT EXISTS __schema__.messages_seq
  START 0
  MINVALUE 0;

CREATE TABLE IF NOT EXISTS __schema__.messages (
  stream_id_internal INT          NOT NULL,
  stream_version     INT          NOT NULL,
  "position"         BIGINT       NOT NULL DEFAULT nextval('__schema__.messages_seq'),
  message_id         UUID         NOT NULL,
  created_utc        TIMESTAMP WITH TIME ZONE   NOT NULL,
  type               VARCHAR(128) NOT NULL,
  json_data          JSONB      NOT NULL,
  json_metadata      JSONB,
  transaction_id     XID8       NOT NULL,
  CONSTRAINT pk_messages PRIMARY KEY (position),
  CONSTRAINT fk_messages_stream FOREIGN KEY (stream_id_internal) REFERENCES __schema__.streams (id_internal),
  CONSTRAINT uq_messages_stream_id_internal_and_stream_version UNIQUE (stream_id_internal, stream_version),
  CONSTRAINT uq_stream_id_internal_and_message_id UNIQUE (stream_id_internal, message_id),
  CONSTRAINT ck_stream_version_gte_zero CHECK (stream_version >= 0)
);

ALTER SEQUENCE __schema__.messages_seq
  OWNED BY __schema__.messages.position;

DO $F$
BEGIN
  CREATE TYPE __schema__.new_stream_message AS (
    message_id    UUID,
    "type"        VARCHAR(128),
    json_data     JSONB,
    json_metadata JSONB);
  EXCEPTION
  WHEN duplicate_object
    THEN null;
END $F$;
CREATE OR REPLACE FUNCTION __schema__.append_to_stream(
  _stream_id           CHAR(42),
  _stream_id_original  VARCHAR(1000),
  _metadata_stream_id  CHAR(42),
  _expected_version    INT,
  _created_utc         TIMESTAMP WITH TIME ZONE,
  _new_stream_messages __schema__.new_stream_message [])
  RETURNS TABLE(
    current_version  INT,
    current_position BIGINT
  ) AS $F$
DECLARE
  _current_version    INT;
  _current_position   BIGINT;
  _stream_id_internal INT;
  _success            INT;
  _max_age            INT;
  _max_count          INT;
BEGIN
  IF _created_utc IS NULL
  THEN
    _created_utc = now() at time zone 'utc';
  END IF;

  IF _expected_version < 0
  THEN
    SELECT __schema__.messages.json_data :: JSON->>'MaxAge', __schema__.messages.json_data :: JSON->>'MaxCount'
        INTO _max_age, _max_count
    FROM __schema__.messages
           JOIN __schema__.streams ON __schema__.messages.stream_id_internal = __schema__.streams.id_internal
    WHERE __schema__.streams.id = _metadata_stream_id
    ORDER BY __schema__.messages.stream_version DESC
    LIMIT 1;

    INSERT INTO __schema__.streams (id, id_original, max_age, max_count)
    SELECT _stream_id, _stream_id_original, _max_age, _max_count
    ON CONFLICT DO NOTHING;
    GET DIAGNOSTICS _success = ROW_COUNT;

  END IF;

  IF _expected_version = -1 /* ExpectedVersion.Empty */
  THEN

    IF _success = 0 AND
       cardinality(_new_stream_messages) > 0 AND
       (SELECT __schema__.streams.version FROM __schema__.streams WHERE __schema__.streams.id_internal = _stream_id_internal) > 0
    THEN

      RAISE EXCEPTION 'WrongExpectedVersion';
    END IF;
  ELSIF _expected_version = -3 /* ExpectedVersion.NoStream */
    THEN
      IF _success = 0 AND cardinality(_new_stream_messages) > 0
      THEN
        PERFORM __schema__.enforce_idempotent_append(
                  _stream_id,
                  0,
                  false,
                  _new_stream_messages);
        SELECT version, position, id_internal
            INTO _current_version, _current_position, _stream_id_internal
        FROM __schema__.streams
        WHERE __schema__.streams.id = _stream_id;

        RETURN QUERY
        SELECT _current_version, _current_position;
        RETURN;
      END IF;
  END IF;

  SELECT (CASE _expected_version
            WHEN -2 /* ExpectedVersion.Any */
                    THEN coalesce(
                           __schema__.read_stream_version_of_message_id(
                             __schema__.streams.id_internal,
                             _new_stream_messages [ 1 ].message_id) - 1,
                           __schema__.streams.version)
            WHEN -3 THEN -1 /* ExpectedVersion.NoStream */
            WHEN -1 THEN -1 /* ExpectedVersion.Empty */
            ELSE _expected_version END), __schema__.streams.position, __schema__.streams.id_internal
      INTO _current_version, _current_position, _stream_id_internal
  FROM __schema__.streams
  WHERE __schema__.streams.id = _stream_id;

  IF (_expected_version >= 0 AND (
                                   SELECT __schema__.streams.version
                                   FROM __schema__.streams
                                   WHERE __schema__.streams.id_internal = _stream_id_internal
                                 ) < _expected_version)
  THEN
    RAISE EXCEPTION 'WrongExpectedVersion';
  END IF;

  IF (_expected_version >= 0 AND _stream_id_internal IS NULL)
  THEN
    RAISE EXCEPTION 'WrongExpectedVersion';
  END IF;

  IF cardinality(_new_stream_messages) > 0
  THEN
    INSERT INTO __schema__.messages (message_id,
                                     stream_id_internal,
                                     stream_version,
                                     created_utc,
                                     type,
                                     json_data,
                                     json_metadata,
                                     transaction_id)
    SELECT m.message_id, _stream_id_internal, _current_version + (row_number()
        over ()) :: int, _created_utc, m.type, m.json_data, m.json_metadata, pg_current_xact_id()
    FROM unnest(_new_stream_messages) m
    ON CONFLICT DO NOTHING;
    GET DIAGNOSTICS _success = ROW_COUNT;

    IF (_success <> cardinality(_new_stream_messages))
    THEN
      IF (_expected_version = -2) /* ExpectedVersion.Any */
      THEN

        PERFORM __schema__.enforce_idempotent_append(
                  _stream_id,
                  _current_version + 1 - _success,
                  false,
                  _new_stream_messages);

      ELSEIF _expected_version = -3 /* ExpectedVersion.NoStream */
        THEN
          RAISE EXCEPTION 'WhyAreYouHere'; /* there is no way to get here? */
      ELSEIF _expected_version = -1 /* ExpectedVersion.Empty */
        THEN
          PERFORM __schema__.enforce_idempotent_append(
                    _stream_id,
                    0,
                    false,
                    _new_stream_messages);
      ELSE
        PERFORM __schema__.enforce_idempotent_append(
                  _stream_id,
                  _expected_version + 1 - _success,
                  true,
                  _new_stream_messages);
        SELECT version, position, id_internal
            INTO _current_version, _current_position, _stream_id_internal
        FROM __schema__.streams
        WHERE __schema__.streams.id = _stream_id;

        RETURN QUERY
        SELECT _current_version, _current_position;
        RETURN;
      END IF;
    END IF;

    SELECT COALESCE(__schema__.messages.position, -1), COALESCE(__schema__.messages.stream_version, -1)
        INTO _current_position, _current_version
    FROM __schema__.messages
    WHERE __schema__.messages.stream_id_internal = _stream_id_internal
    ORDER BY __schema__.messages.position DESC
    LIMIT 1;

    UPDATE __schema__.streams
    SET "version"  = _current_version,
        "position" = _current_position
    WHERE id_internal = _stream_id_internal;

    RETURN QUERY
    SELECT _current_version, _current_position;

  ELSE
    RETURN QUERY
    SELECT -1, -1 :: BIGINT;

  END IF;

END;

$F$
LANGUAGE 'plpgsql';
CREATE OR REPLACE FUNCTION __schema__.delete_stream(
  _stream_id                  CHAR(42),
  _expected_version           INT,
  _created_utc                TIMESTAMP WITH TIME ZONE,
  _deletion_tracking_disabled BOOLEAN,
  _deleted_stream_id          CHAR(42),
  _deleted_stream_id_original VARCHAR(1000),
  _deleted_stream_message     __schema__.new_stream_message)
  RETURNS VOID
AS $F$
DECLARE
  _stream_id_internal    INT;
  _latest_stream_version INT;
  _affected              INT;
BEGIN
  IF _created_utc IS NULL
  THEN
    _created_utc = now() at time zone 'utc';
  END IF;
  SELECT __schema__.streams.id_internal
      INTO _stream_id_internal
  FROM __schema__.streams
  WHERE __schema__.streams.id = _stream_id;

  IF _expected_version = -1 /* ExpectedVersion.NoStream */
  THEN
    RAISE EXCEPTION 'WrongExpectedVersion';
  ELSIF _expected_version >= 0 /* ExpectedVersion */
    THEN
      IF _stream_id_internal IS NULL
      THEN
        RAISE EXCEPTION 'WrongExpectedVersion';
      END IF;

      SELECT __schema__.messages.stream_version
          INTO _latest_stream_version
      FROM __schema__.messages
      WHERE __schema__.messages.stream_id_internal = _stream_id_internal
      ORDER BY __schema__.messages.position DESC
      LIMIT 1;

      IF _latest_stream_version != _expected_version
      THEN
        RAISE EXCEPTION 'WrongExpectedVersion';
      END IF;
  END IF;

  DELETE FROM __schema__.messages WHERE __schema__.messages.stream_id_internal = _stream_id_internal;

  DELETE FROM __schema__.streams WHERE __schema__.streams.id = _stream_id;

  IF (_deletion_tracking_disabled = TRUE)
      THEN
      RETURN;
  END IF;

  GET DIAGNOSTICS _affected = ROW_COUNT;

  IF _affected > 0
  THEN
    PERFORM __schema__.append_to_stream(
              _deleted_stream_id,
              _deleted_stream_id_original,
              NULL,
              -2,
              _created_utc,
              ARRAY [_deleted_stream_message]);

  END IF;
END;

$F$
LANGUAGE 'plpgsql';
CREATE OR REPLACE FUNCTION __schema__.delete_stream_messages(
  _stream_id                  CHAR(42),
  _message_ids                UUID [],
  _deletion_tracking_disabled BOOLEAN,
  _deleted_stream_id          CHAR(42),
  _deleted_stream_id_original VARCHAR(1000),
  _created_utc                TIMESTAMP WITH TIME ZONE,
  _deleted_messages           __schema__.new_stream_message []
)
  RETURNS VOID
AS $F$
DECLARE
  _stream_id_internal INT;
  _deleted_count      NUMERIC;
BEGIN
  IF _created_utc IS NULL THEN
    _created_utc = now() at time zone 'utc';
  END IF;

  SELECT __schema__.streams.id_internal
      INTO _stream_id_internal
  FROM __schema__.streams
  WHERE __schema__.streams.id = _stream_id;

  WITH deleted AS (DELETE FROM __schema__.messages
  WHERE __schema__.messages.stream_id_internal = _stream_id_internal
        AND __schema__.messages.message_id = ANY (_message_ids)
  RETURNING *)
  SELECT count(*)
  FROM deleted
      INTO _deleted_count;

  IF (_deletion_tracking_disabled = FALSE AND _deleted_count > 0) 
  THEN
    PERFORM __schema__.append_to_stream(
              _deleted_stream_id,
              _deleted_stream_id_original,
              NULL,
              -2,
              _created_utc,
              _deleted_messages);
  END IF;
END;

$F$
LANGUAGE 'plpgsql';
CREATE OR REPLACE FUNCTION __schema__.enforce_idempotent_append(
  _stream_id           CHAR(42),
  _start               INT,
  _check_length        BOOLEAN,
  _new_stream_messages __schema__.new_stream_message [])
  RETURNS VOID AS $F$
DECLARE
  _message_id_record RECORD;
  _message_id_cursor REFCURSOR;
  _message_ids       UUID [] = '{}' :: UUID [];
BEGIN
  _message_id_cursor = (SELECT *
                        FROM __schema__.read(_stream_id, cardinality(_new_stream_messages), _start, true, false)
                        OFFSET 1);

  FETCH FROM _message_id_cursor
  INTO _message_id_record;

  WHILE FOUND LOOP
    _message_ids = array_append(_message_ids, _message_id_record.message_id);

    FETCH FROM _message_id_cursor
    INTO _message_id_record;
  END LOOP;

  IF (_check_length AND cardinality(_new_stream_messages) > cardinality(_message_ids))
  THEN
    RAISE EXCEPTION 'WrongExpectedVersion'
    USING HINT = 'Wrong message count';
  END IF;

  IF _message_ids <> (SELECT ARRAY(SELECT n.message_id FROM unnest(_new_stream_messages) n))
  THEN
    RAISE EXCEPTION 'WrongExpectedVersion';
  END IF;
END;
$F$
LANGUAGE 'plpgsql';
CREATE OR REPLACE FUNCTION __schema__.list_streams(
  _max_count         INT,
  _after_id_internal INT
)
  RETURNS TABLE(
    stream_id   VARCHAR(1000),
    id_internal INT
  ) AS $F$
BEGIN
  RETURN QUERY
  SELECT __schema__.streams.id_original, __schema__.streams.id_internal
  FROM __schema__.streams
  WHERE __schema__.streams.id_internal > _after_id_internal
  ORDER BY __schema__.streams.id_internal ASC
  LIMIT _max_count;
END;

$F$
LANGUAGE 'plpgsql';
CREATE OR REPLACE FUNCTION __schema__.list_streams_starting_with(
  _pattern           VARCHAR(1000),
  _max_count         INT,
  _after_id_internal INT
)
  RETURNS TABLE(
    stream_id   VARCHAR(1000),
    id_internal INT
  ) AS $F$
BEGIN
  RETURN QUERY
  SELECT __schema__.streams.id_original, __schema__.streams.id_internal
  FROM __schema__.streams
  WHERE __schema__.streams.id_original LIKE CONCAT(_pattern, '%')
    AND __schema__.streams.id_internal > _after_id_internal
  ORDER BY __schema__.streams.id_internal ASC
  LIMIT _max_count;
END;

$F$
LANGUAGE 'plpgsql';
CREATE OR REPLACE FUNCTION __schema__.list_streams_ending_with(
  _pattern           VARCHAR(1000),
  _max_count         INT,
  _after_id_internal INT
)
  RETURNS TABLE(
    stream_id   VARCHAR(1000),
    id_internal INT
  ) AS $F$
BEGIN
  RETURN QUERY
  SELECT __schema__.streams.id_original, __schema__.streams.id_internal
  FROM __schema__.streams
  WHERE REVERSE(__schema__.streams.id_original) LIKE CONCAT(REVERSE(_pattern), '%')
    AND __schema__.streams.id_internal > _after_id_internal
  ORDER BY __schema__.streams.id_internal ASC
  LIMIT _max_count;
END;

$F$
LANGUAGE 'plpgsql';
CREATE OR REPLACE FUNCTION __schema__.read(
  _stream_id CHAR(42),
  _count     INT,
  _version   INT,
  _forwards  BOOLEAN,
  _prefetch  BOOLEAN
)
  RETURNS SETOF REFCURSOR
AS $F$
DECLARE
  _stream_id_internal INT;
  _stream_info        REFCURSOR := 'stream_info';
  _messages           REFCURSOR := 'messages';
BEGIN
  SELECT __schema__.streams.id_internal
      INTO _stream_id_internal
  FROM __schema__.streams
  WHERE __schema__.streams.id = _stream_id;

  OPEN _stream_info FOR
  SELECT __schema__.streams.version  as stream_version,
         __schema__.streams.position as position,
         __schema__.streams.max_age  as max_age
  FROM __schema__.streams
  WHERE __schema__.streams.id_internal = _stream_id_internal;

  RETURN NEXT _stream_info;

  OPEN _messages FOR
  SELECT __schema__.streams.id_original AS stream_id,
         __schema__.messages.message_id,
         __schema__.messages.stream_version,
         __schema__.messages.position,
         __schema__.messages.created_utc,
         __schema__.messages.type,
         __schema__.messages.json_metadata,
         (CASE _prefetch
            WHEN TRUE THEN __schema__.messages.json_data
            ELSE NULL END)
  FROM __schema__.messages
         INNER JOIN __schema__.streams ON __schema__.messages.stream_id_internal = __schema__.streams.id_internal
  WHERE (CASE
           WHEN _forwards THEN __schema__.messages.stream_version >= _version AND id_internal = _stream_id_internal
           ELSE __schema__.messages.stream_version <= _version AND id_internal = _stream_id_internal END)
  ORDER BY (CASE
              WHEN _forwards THEN __schema__.messages.stream_version
              ELSE -__schema__.messages.stream_version END)
  LIMIT _count;

  RETURN NEXT _messages;
END;
$F$
LANGUAGE 'plpgsql';
CREATE OR REPLACE FUNCTION __schema__.read_all(
  _count    INT,
  _position BIGINT,
  _forwards BOOLEAN,
  _prefetch BOOLEAN
)
    RETURNS TABLE(
                     stream_id      VARCHAR(1000),
                     message_id     UUID,
                     stream_version INT,
                     "position"     BIGINT,
                     created_utc    TIMESTAMPTZ,
                     "type"         VARCHAR(128),
                     transaction_id XID8,
                     json_metadata  JSONB,
                     json_data      JSONB,
                     max_age        INT
                 )
AS $F$

BEGIN
    RETURN QUERY
      WITH messages AS (
          SELECT __schema__.streams.id_original,
                 __schema__.messages.message_id,
                 __schema__.messages.stream_version,
                 __schema__.messages.position,
                 __schema__.messages.created_utc,
                 __schema__.messages.type,
                 __schema__.messages.transaction_id,
                 __schema__.messages.json_metadata,
                 (CASE _prefetch
                    WHEN TRUE THEN __schema__.messages.json_data
                    ELSE NULL END),
                 __schema__.streams.max_age
          FROM __schema__.messages
                 INNER JOIN __schema__.streams ON __schema__.messages.stream_id_internal = __schema__.streams.id_internal
          WHERE (CASE
                   WHEN _forwards THEN __schema__.messages.position >= _position
                   ELSE __schema__.messages.position <= _position END)
          ORDER BY
              (CASE WHEN _forwards THEN __schema__.messages.position END),
              (CASE WHEN not _forwards THEN __schema__.messages.position END) DESC
          LIMIT _count
      )
      SELECT * FROM messages LIMIT _count;

END;
$F$
LANGUAGE 'plpgsql';
CREATE OR REPLACE FUNCTION __schema__.read_trusted_forward(
    _fromPosition   BIGINT,
    _toPosition     BIGINT,
    _prefetch       BOOLEAN
)
    RETURNS TABLE(
                     stream_id      VARCHAR(1000),
                     message_id     UUID,
                     stream_version INT,
                     "position"     BIGINT,
                     created_utc    TIMESTAMPTZ,
                     "type"         VARCHAR(128),
                     transaction_id XID8,
                     json_metadata  JSONB,
                     json_data      JSONB,
                     max_age        INT
                 )
AS $F$
BEGIN
    RETURN QUERY
        WITH messages AS (
            SELECT
                __schema__.streams.id_original,
                __schema__.messages.message_id,
                __schema__.messages.stream_version,
                __schema__.messages.position,
                __schema__.messages.created_utc,
                __schema__.messages.type,
                __schema__.messages.transaction_id,
                __schema__.messages.json_metadata,
                (CASE _prefetch
                     WHEN TRUE THEN __schema__.messages.json_data
                     ELSE NULL END),
                __schema__.streams.max_age
            FROM __schema__.messages
                     INNER JOIN __schema__.streams ON __schema__.messages.stream_id_internal = __schema__.streams.id_internal
            WHERE __schema__.messages.position >= _fromPosition AND __schema__.messages.position <= _toPosition
            ORDER BY
                __schema__.messages.position
        )
        SELECT * FROM messages;
END;
$F$
LANGUAGE 'plpgsql';
CREATE OR REPLACE FUNCTION __schema__.read_json_data(
  _stream_id      CHAR(42),
  _stream_version INT
)
  RETURNS VARCHAR
AS $F$
BEGIN
  RETURN (SELECT __schema__.messages.json_data
          FROM __schema__.messages
                 JOIN __schema__.streams ON __schema__.messages.stream_id_internal = __schema__.streams.id_internal
          WHERE __schema__.messages.stream_version = _stream_version
            AND __schema__.streams.id = _stream_id
          LIMIT 1);
END;
$F$
LANGUAGE 'plpgsql';
CREATE OR REPLACE FUNCTION __schema__.read_head_position()
  RETURNS BIGINT
AS $F$
BEGIN
  RETURN (SELECT max(__schema__.messages.position) FROM __schema__.messages);
END;
$F$
LANGUAGE 'plpgsql';
CREATE OR REPLACE FUNCTION __schema__.read_stream_head_position(
  _stream_id      CHAR(42)
)
  RETURNS BIGINT
AS $F$
BEGIN
  RETURN (SELECT (__schema__.streams.position) FROM __schema__.streams WHERE __schema__.streams.id = _stream_id);
END;
$F$
LANGUAGE 'plpgsql';
CREATE OR REPLACE FUNCTION __schema__.read_stream_head_version(
  _stream_id      CHAR(42)
)
  RETURNS INT
AS $F$
BEGIN
  RETURN (SELECT (__schema__.streams.version) FROM __schema__.streams WHERE __schema__.streams.id = _stream_id);
END;
$F$
LANGUAGE 'plpgsql';
CREATE OR REPLACE FUNCTION __schema__.read_schema_version()
  RETURNS INT
AS $F$
BEGIN

  RETURN (
    SELECT obj_description :: JSON -> 'version'
    FROM obj_description('__schema__' :: REGNAMESPACE, 'pg_namespace')
  );

END;
$F$
LANGUAGE 'plpgsql';
CREATE OR REPLACE FUNCTION __schema__.read_stream_version_of_message_id(
  _stream_id_internal INT,
  _message_id         UUID
)
  RETURNS INT
AS $F$
BEGIN
  RETURN (SELECT __schema__.messages.stream_version
          FROM __schema__.messages
          WHERE __schema__.messages.message_id = _message_id
            AND __schema__.messages.stream_id_internal = _stream_id_internal);
END;
$F$
LANGUAGE 'plpgsql';
CREATE OR REPLACE FUNCTION __schema__.read_xmin()
  RETURNS XID8
AS $F$
BEGIN
  RETURN (SELECT pg_snapshot_xmin(pg_current_snapshot()));
END;
$F$
LANGUAGE 'plpgsql';
CREATE OR REPLACE FUNCTION __schema__.read_transactions(
    _datname NAME
)
    RETURNS TABLE(
        backend_xid      XID
    ) AS $F$
BEGIN
    RETURN QUERY
        SELECT a.backend_xid FROM pg_stat_activity a
        WHERE datname = _datname AND a.backend_xid IS NOT NULL;
END;

$F$
LANGUAGE 'plpgsql';
CREATE OR REPLACE FUNCTION __schema__.scavenge(
  _stream_id CHAR(42)
)
  RETURNS TABLE(
    message_id UUID
  ) AS $F$
DECLARE
  _stream_id_internal INT;
  _max_count          INT;
BEGIN
  SELECT __schema__.streams.id_internal, __schema__.streams.max_count
      INTO _stream_id_internal, _max_count
  FROM __schema__.streams
  WHERE __schema__.streams.id = _stream_id;

  IF (_max_count IS NULL)
  THEN RETURN;
  END IF;

  RETURN QUERY
  SELECT __schema__.messages.message_id
  FROM __schema__.messages
  WHERE __schema__.messages.stream_id_internal = _stream_id_internal
    AND __schema__.messages.message_id NOT IN(SELECT __schema__.messages.message_id
                                              FROM __schema__.messages
                                              WHERE __schema__.messages.stream_id_internal = _stream_id_internal
                                              ORDER BY __schema__.messages.stream_version desc
                                              LIMIT _max_count)
  ORDER BY __schema__.messages.stream_version;

END;
$F$
LANGUAGE 'plpgsql';
CREATE OR REPLACE FUNCTION __schema__.set_stream_metadata(
  _stream_id                   CHAR(42),
  _metadata_stream_id          CHAR(42),
  _metadata_stream_id_original CHAR(42),
  _max_age                     INT,
  _max_count                   INT,
  _expected_version            INT,
  _created_utc                 TIMESTAMP WITH TIME ZONE,
  _metadata_message            __schema__.new_stream_message)
  RETURNS INT AS $F$
DECLARE
  _current_version INT;
BEGIN
  IF _created_utc IS NULL
  THEN
    _created_utc = now() at time zone 'utc';
  END IF;

  SELECT current_version
  FROM __schema__.append_to_stream(
         _metadata_stream_id,
         _metadata_stream_id_original,
         NULL,
         _expected_version,
         _created_utc,
         ARRAY [_metadata_message]
      )
      INTO _current_version;

  UPDATE __schema__.streams
  SET max_age   = _max_age,
      max_count = _max_count
  WHERE __schema__.streams.id = _stream_id;

  RETURN _current_version;
END;
$F$
LANGUAGE 'plpgsql';
