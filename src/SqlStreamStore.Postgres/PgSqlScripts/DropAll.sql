/* Functions are looked up by name and dropped whatever their parameters are. A list of signatures
   goes stale without anybody noticing: DROP ... IF EXISTS just skips a signature that no longer
   matches. Looking them up also removes overloads left behind by an older version of the schema. */
DO $F$
DECLARE
  _function REGPROCEDURE;
BEGIN
  FOR _function IN
  SELECT pg_proc.oid :: REGPROCEDURE
  FROM pg_proc
  WHERE pg_proc.pronamespace = to_regnamespace('__schema__') /* NULL when the schema does not exist */
        AND pg_proc.prokind = 'f'
        AND pg_proc.proname IN (
          'append_to_stream',
          'delete_stream',
          'delete_stream_messages',
          'enforce_idempotent_append',
          'list_streams',
          'list_streams_ending_with',
          'list_streams_starting_with',
          'read',
          'read_all',
          'read_head_position',
          'read_json_data',
          'read_schema_version',
          'read_stream_head_position',
          'read_stream_head_version',
          'read_stream_version_of_message_id',
          'read_transactions',
          'read_trusted_forward',
          'read_xmin',
          'scavenge',
          'set_stream_metadata',
          /* No longer created, but an upgraded database can still have them. */
          'read_any_transactions_in_progress',
          'read_stream_message_before_created_count')
  LOOP
    EXECUTE 'DROP FUNCTION IF EXISTS ' || _function || ' CASCADE';
  END LOOP;
END $F$;

DROP TABLE IF EXISTS __schema__.messages CASCADE;
DROP SEQUENCE IF EXISTS __schema__.messages_seq CASCADE;
DROP TABLE IF EXISTS __schema__.streams CASCADE;
DROP SEQUENCE IF EXISTS __schema__.streams_seq CASCADE;
DROP TYPE IF EXISTS __schema__.new_stream_message CASCADE;
