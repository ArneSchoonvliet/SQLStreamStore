/* Only what CREATE OR REPLACE cannot do. Scripts.Migration follows this with every function of the
   current version and the version stamp, so the result is the same as a new installation. */

/* read_all returned a set of cursors up to package 5.0.0; a return type cannot be replaced. */
DROP FUNCTION IF EXISTS __schema__.read_all;
