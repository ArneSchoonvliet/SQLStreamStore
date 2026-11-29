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
  _stream_id_internal INT;
  _stream_version     INT;
  _affected           INT;
BEGIN
  IF _created_utc IS NULL
  THEN
    _created_utc = now() at time zone 'utc';
  END IF;

  /* The version of the stream, not that of its last message: it is the version readers and writers
     know, and it does not go back when the last message is deleted. */
  SELECT __schema__.streams.id_internal, __schema__.streams.version
      INTO _stream_id_internal, _stream_version
  FROM __schema__.streams
  WHERE __schema__.streams.id = _stream_id;

  IF _expected_version = -3 /* ExpectedVersion.NoStream */
  THEN
    IF _stream_id_internal IS NOT NULL
    THEN
      RAISE EXCEPTION 'WrongExpectedVersion';
    END IF;
  ELSIF _expected_version <> -2 /* ExpectedVersion.Any */
    THEN
      /* A version, or ExpectedVersion.EmptyStream: -1, which is the version of an empty stream. */
      IF _stream_id_internal IS NULL OR _stream_version <> _expected_version
      THEN
        RAISE EXCEPTION 'WrongExpectedVersion';
      END IF;
  END IF;

  DELETE FROM __schema__.messages WHERE __schema__.messages.stream_id_internal = _stream_id_internal;

  DELETE FROM __schema__.streams WHERE __schema__.streams.id = _stream_id;
  GET DIAGNOSTICS _affected = ROW_COUNT;

  IF _affected > 0 AND NOT _deletion_tracking_disabled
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