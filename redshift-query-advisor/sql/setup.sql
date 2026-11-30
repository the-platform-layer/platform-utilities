-- Run once as the admin user (awsuser) through the Data API. Each statement is sent on its own.
-- TICKIT sample: listing is left EVEN with no sort key on purpose, so there is something for the advisor to find.
create table if not exists public.listing(
  listid integer not null, sellerid integer not null, eventid integer not null, dateid smallint not null,
  numtickets smallint not null, priceperticket decimal(8,2), totalprice decimal(8,2), listtime timestamp)
  diststyle even;
create table if not exists public.sales(
  salesid integer not null, listid integer not null distkey, sellerid integer not null, buyerid integer not null,
  eventid integer not null, dateid smallint not null, qtysold smallint not null, pricepaid decimal(8,2),
  commission decimal(8,2), saletime timestamp)
  sortkey(dateid);
copy public.listing from 's3://redshift-downloads/tickit/listings_pipe.txt' iam_role default delimiter '|' region 'us-east-1';
copy public.sales from 's3://redshift-downloads/tickit/sales_tab.txt' iam_role default delimiter '\t' timeformat 'MM/DD/YYYY HH:MI:SS' region 'us-east-1';
analyze public.sales;
-- people who run queries: they sign in with temporary IAM credentials, so no passwords
create group pl_demo_analysts;
create user analyst_1 password disable in group pl_demo_analysts;
grant usage on schema public to group pl_demo_analysts;
grant select on public.sales, public.listing to group pl_demo_analysts;
-- the advisor: sees everyone's queries in the system tables, writes its suggestions to pl_demo.advice
create user pl_demo_advisor password disable syslog access unrestricted;
grant select on public.sales, public.listing to pl_demo_advisor;
create schema if not exists pl_demo;
create table if not exists pl_demo.advice(
  query_id integer, username varchar(128), rules varchar(400), action varchar(40), sql_text varchar(65535),
  what_went_wrong varchar(2000), fix_sql varchar(65535), table_changes varchar(8000), why varchar(8000),
  confidence varchar(10), fix_plan_ok boolean, redshift_said varchar(2000), model varchar(100),
  created_at timestamp default getdate());
grant usage on schema pl_demo to pl_demo_advisor;
grant select, insert on pl_demo.advice to pl_demo_advisor;
grant usage on schema pl_demo to group pl_demo_analysts;
grant select on pl_demo.advice to group pl_demo_analysts;
grant select on svv_table_info to pl_demo_advisor;
grant select on stv_wlm_service_class_config to pl_demo_advisor;
