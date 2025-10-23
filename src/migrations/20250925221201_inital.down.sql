-- Add down migration script here


DROP INDEX IF EXISTS title_idx;
DROP INDEX IF EXISTS last_name_idx;
DROP INDEX IF EXISTS first_name_idx;
DROP TABLE IF EXISTS book;
DROP TABLE IF EXISTS author;
DROP EXTENSION IF EXISTS "uuid-ossp";
