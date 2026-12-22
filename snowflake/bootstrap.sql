-- Run once with a role permitted to create warehouses/databases and integrations.
-- Replace all placeholder strings before execution. See README.
CREATE WAREHOUSE IF NOT EXISTS RETAIL_WH
  WAREHOUSE_SIZE = 'XSMALL' AUTO_SUSPEND = 60 AUTO_RESUME = TRUE INITIALLY_SUSPENDED = TRUE;
CREATE DATABASE IF NOT EXISTS RETAIL;
CREATE SCHEMA IF NOT EXISTS RETAIL.RAW;
CREATE SCHEMA IF NOT EXISTS RETAIL.ANALYTICS;

-- Configure an AWS IAM role scoped to read-only access to the retail prefix.
-- Obtain the integration's STORAGE_AWS_IAM_USER_ARN and STORAGE_AWS_EXTERNAL_ID
-- from DESC INTEGRATION and update the AWS role trust policy before testing.
CREATE STORAGE INTEGRATION IF NOT EXISTS RETAIL_S3_INT
  TYPE = EXTERNAL_STAGE
  STORAGE_PROVIDER = 'S3'
  ENABLED = TRUE
  STORAGE_AWS_ROLE_ARN = 'arn:aws:iam::YOUR_ACCOUNT_ID:role/YOUR_READ_ONLY_ROLE'
  STORAGE_ALLOWED_LOCATIONS = ('s3://YOUR_BUCKET/retail/');
DESC INTEGRATION RETAIL_S3_INT;

USE DATABASE RETAIL;
USE SCHEMA RAW;
CREATE FILE FORMAT IF NOT EXISTS JSON_FORMAT TYPE=JSON STRIP_OUTER_ARRAY=FALSE;
CREATE STAGE IF NOT EXISTS RETAIL_STAGE
  URL = 's3://YOUR_BUCKET/retail/'
  STORAGE_INTEGRATION = RETAIL_S3_INT
  FILE_FORMAT = JSON_FORMAT;
CREATE TABLE IF NOT EXISTS SALES (payload VARIANT, source_filename VARCHAR, source_row NUMBER, loaded_at TIMESTAMP_LTZ);
CREATE TABLE IF NOT EXISTS RETURNS (payload VARIANT, source_filename VARCHAR, source_row NUMBER, loaded_at TIMESTAMP_LTZ);
CREATE TABLE IF NOT EXISTS INVENTORY (payload VARIANT, source_filename VARCHAR, source_row NUMBER, loaded_at TIMESTAMP_LTZ);

-- Create a service role/user and grant only required usage/select/insert rights
-- on these objects plus CREATE TABLE/VIEW in RETAIL.ANALYTICS.
-- Ensure a separate trusted role owns the storage integration/stage.
