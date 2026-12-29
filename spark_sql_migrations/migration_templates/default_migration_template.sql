-- revision_id:{{revision_id}};
-- prev_revision_id:{{prev_revision_id}};
begin
-- replace the statements below with the idempotent statements you
-- would like to have applied to databricks db or local spark(for testing)
-- crutch scaffolding will use jinja to fill in the cat and schema that are sent to it
-- this is also taken care of in the gh build.
-- is_dbr is filled in too: statements only databricks understands go in a jinja
-- conditional on it, outside the begin/end, rather than in a second chain. pass
-- --add-is-dbr to create_new_migration to have that conditional written for you.

-- e.g:
-- create schema if not exists {{cat}}.{{schema}};
-- create table if not exists {{cat}}.{{schema}}.test_table(int_id bigint, stuff string);
--
-- there is no add column if not exists, so catch FIELD_ALREADY_EXISTS (SQLSTATE 42710).
-- an exit handler leaves the block it is declared in, so give the add its own block,
-- or every statement after it is skipped once the column exists:
-- begin
--   declare exit handler for sqlstate '42710' begin end;
--   alter table {{cat}}.{{schema}}.test_table add column more_stuff string;
-- end;
end;