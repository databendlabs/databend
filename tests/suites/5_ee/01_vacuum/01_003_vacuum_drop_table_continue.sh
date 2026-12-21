#!/usr/bin/env bash

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
. "$CURDIR"/../../../shell_env.sh

stmt "create or replace database test_vacuum_drop_table_continue" 

# Table a lives in a bucket of its own, which is gone while vacuum runs.
BUCKET=s3://vacuum-drop-table-continue
KEEP=s3://testbucket/01_003_vacuum_drop_table_continue_keep/
aws_s3 rb --force "$BUCKET" >/dev/null 2>&1
aws_s3 rm --recursive "$KEEP"
aws_s3 mb "$BUCKET" >/dev/null

stmt "create table test_vacuum_drop_table_continue.a(c int) '$BUCKET/' ${S3_CONNECTION}"

stmt "create table test_vacuum_drop_table_continue.b(c int)" 

stmt "create table test_vacuum_drop_table_continue.c(c int)" 

stmt "create table test_vacuum_drop_table_continue.d(c int)" 


stmt "insert into test_vacuum_drop_table_continue.a values (1)" 

stmt "insert into test_vacuum_drop_table_continue.b values (1)" 

stmt "insert into test_vacuum_drop_table_continue.c values (1)" 

stmt "insert into test_vacuum_drop_table_continue.d values (1)" 

aws_s3 mv --recursive "$BUCKET/" "$KEEP"
aws_s3 rb "$BUCKET" >/dev/null

stmt "drop database test_vacuum_drop_table_continue" 

# can't vacuum files of table a, but can go on vacuum other tables
stmt "set data_retention_time_in_days=0; vacuum drop table" > /dev/null 2>&1

aws_s3 mb "$BUCKET" >/dev/null
aws_s3 mv --recursive "$KEEP" "$BUCKET/"

stmt "undrop database test_vacuum_drop_table_continue" 

query "use test_vacuum_drop_table_continue;show tables" 

query "select * from test_vacuum_drop_table_continue.a" 
