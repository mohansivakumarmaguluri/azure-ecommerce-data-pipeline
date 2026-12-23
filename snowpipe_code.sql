create database ecommerce_db;
use schema bronze;

create file format csv_format
    type='csv'
    field_delimiter=','
    skip_header=1;

create storage integration datalake_int
    enabled=true
    type=external_stage
    storage_provider=azure
    storage_allowed_locations=('azure://ecommercestorageacc01.blob.core.windows.net/bronze/ecommerce_data/')
    azure_tenant_id='9d876020-4756-4ee8-a9a7-a75edc05dfb4';

desc integration datalake_int;

create stage datalake_stage
    url='azure://ecommercestorageacc01.blob.core.windows.net/bronze/ecommerce_data/'
    storage_integration=datalake_int
    file_format=csv_format

list @datalake_stage;

create notification integration azure_noti
    type=queue
    enabled=true
    notification_provider='azure_storage_queue'
    azure_tenant_id='9d876020-4756-4ee8-a9a7-a75edc05dfb4'
    azure_storage_queue_primary_uri='https://ecommercestorageacc01.queue.core.windows.net/snowflake';

desc integration azure_noti;
