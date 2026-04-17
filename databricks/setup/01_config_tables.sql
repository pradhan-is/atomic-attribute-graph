-- =============================================================================
-- Configuration Tables
-- attribute_name_registry and source_priority are seeded here for reference.
-- In production, use dbt seed (dbt/seeds/) which manages these as version-
-- controlled CSV files with schema tests.
-- =============================================================================

-- ---------------------------------------------------------------------------
-- Attribute Name Registry
-- Maps source-specific field names to canonical rel_type values.
-- All pipeline logic reads this table — never hardcodes field names.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS :catalog.config.attribute_name_registry (
    source_system    STRING  NOT NULL,
    source_field     STRING  NOT NULL,
    canonical_name   STRING  NOT NULL  COMMENT 'MACH ODM-aligned: email, firstName, phone, ...',
    rel_type         STRING  NOT NULL  COMMENT 'Graph relationship type: HAS_EMAIL, HAS_PHONE, ...',
    registry_version STRING  NOT NULL  DEFAULT 'v1',
    is_active        BOOLEAN NOT NULL  DEFAULT TRUE,
    notes            STRING
);

-- Salesforce Contact
INSERT INTO :catalog.config.attribute_name_registry VALUES
('salesforce', 'Email',            'email',        'HAS_EMAIL',         'v1', true, NULL),
('salesforce', 'FirstName',        'firstName',    'HAS_FIRST_NAME',    'v1', true, NULL),
('salesforce', 'LastName',         'lastName',     'HAS_LAST_NAME',     'v1', true, NULL),
('salesforce', 'Phone',            'phone',        'HAS_PHONE',         'v1', true, NULL),
('salesforce', 'MobilePhone',      'mobilePhone',  'HAS_MOBILE_PHONE',  'v1', true, NULL),
('salesforce', 'MailingCity',      'city',         'HAS_CITY',          'v1', true, NULL),
('salesforce', 'MailingPostalCode','postalCode',   'HAS_POSTAL_CODE',   'v1', true, NULL),
('salesforce', 'MailingCountry',   'country',      'HAS_COUNTRY',       'v1', true, NULL),
('salesforce', 'MailingStreet',    'street',       'HAS_STREET',        'v1', true, NULL);

-- SAP KNA1 + ADR6
INSERT INTO :catalog.config.attribute_name_registry VALUES
('sap', 'SMTP_ADDR',  'email',      'HAS_EMAIL',       'v1', true, 'From ADR6 join'),
('sap', 'NAME_FIRST', 'firstName',  'HAS_FIRST_NAME',  'v1', true, NULL),
('sap', 'NAME_LAST',  'lastName',   'HAS_LAST_NAME',   'v1', true, NULL),
('sap', 'TEL1_NUMBR', 'phone',      'HAS_PHONE',       'v1', true, NULL),
('sap', 'CITY1',      'city',       'HAS_CITY',        'v1', true, NULL),
('sap', 'PSTLZ',      'postalCode', 'HAS_POSTAL_CODE', 'v1', true, NULL),
('sap', 'COUNTRY',    'country',    'HAS_COUNTRY',     'v1', true, NULL),
('sap', 'STRAS',      'street',     'HAS_STREET',      'v1', true, NULL),
('sap', 'REGIO',      'region',     'HAS_REGION',      'v1', true, NULL);

-- Shopify Customer
INSERT INTO :catalog.config.attribute_name_registry VALUES
('shopify', 'email',              'email',       'HAS_EMAIL',         'v1', true, NULL),
('shopify', 'first_name',         'firstName',   'HAS_FIRST_NAME',    'v1', true, NULL),
('shopify', 'last_name',          'lastName',    'HAS_LAST_NAME',     'v1', true, NULL),
('shopify', 'phone',              'phone',       'HAS_PHONE',         'v1', true, NULL),
('shopify', 'city',               'city',        'HAS_CITY',          'v1', true, NULL),
('shopify', 'country',            'country',     'HAS_COUNTRY',       'v1', true, NULL),
('shopify', 'accepts_marketing',  'emailConsent','HAS_EMAIL_CONSENT', 'v1', true, 'Field-level ts: accepts_marketing_updated_at');

-- Segment (traits are already snake_case)
INSERT INTO :catalog.config.attribute_name_registry VALUES
('segment', 'email',       'email',      'HAS_EMAIL',        'v1', true, NULL),
('segment', 'first_name',  'firstName',  'HAS_FIRST_NAME',   'v1', true, NULL),
('segment', 'last_name',   'lastName',   'HAS_LAST_NAME',    'v1', true, NULL),
('segment', 'phone',       'phone',      'HAS_PHONE',        'v1', true, NULL),
('segment', 'city',        'city',       'HAS_CITY',         'v1', true, NULL),
('segment', 'country',     'country',    'HAS_COUNTRY',      'v1', true, NULL);

-- Zendesk
INSERT INTO :catalog.config.attribute_name_registry VALUES
('zendesk', 'email', 'email',    'HAS_EMAIL', 'v1', true, NULL),
('zendesk', 'name',  'fullName', 'HAS_FULL_NAME', 'v1', true, 'Zendesk stores full name as single field'),
('zendesk', 'phone', 'phone',    'HAS_PHONE', 'v1', true, NULL);

-- ---------------------------------------------------------------------------
-- Source Priority
-- Lower number = higher trust. Used as tiebreaker when updated_at is equal.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS :catalog.config.source_priority (
    source_system  STRING  NOT NULL,
    priority       INTEGER NOT NULL  COMMENT '1 = highest trust',
    notes          STRING
);

INSERT INTO :catalog.config.source_priority VALUES
('salesforce', 1, 'CRM is master for contact data post-sales'),
('sap',        2, 'ERP is master for billing address and legal entity'),
('shopify',    3, 'Commerce master for email consent and purchase contact'),
('zendesk',    4, 'Support portal — customer self-service updates'),
('segment',    5, 'Behavioural tracking — lowest trust for PII fields');
