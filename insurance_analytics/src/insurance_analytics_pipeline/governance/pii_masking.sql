CREATE OR REPLACE FUNCTION insurance.silver.mask_pii_text (col STRING)
RETURNS STRING
COMMENT 'Masks direct-identifier text unless caller is in insurance-pii-readers'
RETURN IF(
  is_account_group_member('insurance-pii-readers'),
  col,
  '***MASKED***'
);

CREATE OR REPLACE FUNCTION insurance.silver.mask_pii_date (col DATE)
RETURNS DATE
COMMENT 'Reduces date of birth to its year unless caller is in insurance-pii-readers'
RETURN IF(
  is_account_group_member('insurance-pii-readers'),
  col,
  CAST(CONCAT(CAST(year(col) AS STRING), '-01-01') AS DATE)
);

-- ----------------------------------------------------------------------------
-- 2. Governed tags (20 assignments, verified via
--    system.information_schema.column_tags, catalog insurance)
-- ----------------------------------------------------------------------------

-- bronze.policy_holders (raw-case source columns)
ALTER TABLE insurance.bronze.policy_holders ALTER COLUMN NationalID    SET TAGS ('class.za_id_number');
ALTER TABLE insurance.bronze.policy_holders ALTER COLUMN FirstName     SET TAGS ('class.name');
ALTER TABLE insurance.bronze.policy_holders ALTER COLUMN LastName      SET TAGS ('class.name');
ALTER TABLE insurance.bronze.policy_holders ALTER COLUMN DateOfBirth   SET TAGS ('class.date_of_birth');
ALTER TABLE insurance.bronze.policy_holders ALTER COLUMN Mobile_Number SET TAGS ('class.phone_number');

-- silver.policy_holders
ALTER TABLE insurance.silver.policy_holders ALTER COLUMN national_id    SET TAGS ('class.za_id_number');
ALTER TABLE insurance.silver.policy_holders ALTER COLUMN first_name     SET TAGS ('class.name');
ALTER TABLE insurance.silver.policy_holders ALTER COLUMN last_name      SET TAGS ('class.name');
ALTER TABLE insurance.silver.policy_holders ALTER COLUMN date_of_birth  SET TAGS ('class.date_of_birth');
ALTER TABLE insurance.silver.policy_holders ALTER COLUMN mobile_number  SET TAGS ('class.phone_number');
ALTER TABLE insurance.silver.policy_holders ALTER COLUMN gender         SET TAGS ('class.gender');

-- gold.dim_customer
ALTER TABLE insurance.gold.dim_customer ALTER COLUMN national_id    SET TAGS ('class.za_id_number');
ALTER TABLE insurance.gold.dim_customer ALTER COLUMN first_name     SET TAGS ('class.name');
ALTER TABLE insurance.gold.dim_customer ALTER COLUMN last_name      SET TAGS ('class.name');
ALTER TABLE insurance.gold.dim_customer ALTER COLUMN date_of_birth  SET TAGS ('class.date_of_birth');
ALTER TABLE insurance.gold.dim_customer ALTER COLUMN mobile_number  SET TAGS ('class.phone_number');
ALTER TABLE insurance.gold.dim_customer ALTER COLUMN gender         SET TAGS ('class.gender');

-- gold.dim_beneficiary
ALTER TABLE insurance.gold.dim_beneficiary ALTER COLUMN first_name  SET TAGS ('class.name');

-- silver.central_quarantine (quarantined typed payload)
ALTER TABLE insurance.silver.central_quarantine ALTER COLUMN typed_record SET TAGS ('class.name');
ALTER TABLE insurance.silver.central_quarantine ALTER COLUMN typed_record SET TAGS ('class.secret');

-- ----------------------------------------------------------------------------
-- 3. ABAC column-mask policies (names/comments verified via
--    SHOW POLICIES ON CATALOG insurance; scope = catalog insurance)
-- ----------------------------------------------------------------------------

CREATE POLICY mask_pii_id ON CATALOG insurance
COMMENT 'Masks national ID (class.za_id_number). Unmasked only for insurance-pii-readers members (UDF check) and the pipeline run_as.'
COLUMN MASK insurance.silver.mask_pii_text
TO `account users`
EXCEPT `stephen.mandivinga@gmail.com`
FOR TABLES
MATCH COLUMNS has_tag('class.za_id_number') AS c
ON COLUMN c;

CREATE POLICY mask_pii_name ON CATALOG insurance
COMMENT 'Masks personal names (class.name). Unmasked only for insurance-pii-readers members (UDF check) and the pipeline run_as.'
COLUMN MASK insurance.silver.mask_pii_text
TO `account users`
EXCEPT `stephen.mandivinga@gmail.com`
FOR TABLES
MATCH COLUMNS has_tag('class.name') AS c
ON COLUMN c;

CREATE POLICY mask_pii_phone ON CATALOG insurance
COMMENT 'Masks mobile numbers (class.phone_number). Unmasked only for insurance-pii-readers members (UDF check) and the pipeline run_as.'
COLUMN MASK insurance.silver.mask_pii_text
TO `account users`
EXCEPT `stephen.mandivinga@gmail.com`
FOR TABLES
MATCH COLUMNS has_tag('class.phone_number') AS c
ON COLUMN c;

CREATE POLICY mask_pii_dob ON CATALOG insurance
COMMENT 'Reduces date of birth (class.date_of_birth) to year. Unmasked only for insurance-pii-readers members (UDF check) and the pipeline run_as.'
COLUMN MASK insurance.silver.mask_pii_date
TO `account users`
EXCEPT `stephen.mandivinga@gmail.com`
FOR TABLES
MATCH COLUMNS has_tag('class.date_of_birth') AS c
ON COLUMN c;