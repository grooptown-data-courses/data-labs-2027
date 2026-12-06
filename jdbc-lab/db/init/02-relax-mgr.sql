-- KING (the president) has no manager: the Lab 1 DDL declares MGR NOT NULL, which makes his INSERT fail.
ALTER TABLE emp ALTER COLUMN mgr DROP NOT NULL;
