-- =============================================================================
-- Workforce 360 - Amazon Redshift Data Warehouse DDL
-- =============================================================================
-- Run this script once on your Redshift cluster before running gold_layer.py.

CREATE SCHEMA IF NOT EXISTS dwh;

-- Dimension: Employee Details
CREATE TABLE IF NOT EXISTS dwh.dim_employee (
    empid               VARCHAR(64)     NOT NULL,
    emp_name            VARCHAR(256),
    email               VARCHAR(256),
    department          VARCHAR(128),
    designation         VARCHAR(128),
    location            VARCHAR(128),
    hire_date           DATE,
    status              VARCHAR(32),
    updated_at          TIMESTAMP,
    _gold_updated_ts    TIMESTAMP,
    PRIMARY KEY (empid)
)
DISTSTYLE KEY
DISTKEY (empid)
SORTKEY (department, empid);

-- Fact: Department-wise Salary Summary (Employee + Payroll Join)
CREATE TABLE IF NOT EXISTS dwh.fact_dept_salary_summary (
    empid               VARCHAR(64)     NOT NULL,
    emp_name            VARCHAR(256),
    department          VARCHAR(128)    NOT NULL,
    location            VARCHAR(128),
    pay_year_month      VARCHAR(16)     NOT NULL,
    total_base_salary   DOUBLE PRECISION,
    total_bonus         DOUBLE PRECISION,
    total_deductions    DOUBLE PRECISION,
    total_net_salary    DOUBLE PRECISION,
    payroll_records     BIGINT,
    _gold_updated_ts    TIMESTAMP,
    PRIMARY KEY (empid, department, pay_year_month)
)
DISTSTYLE KEY
DISTKEY (empid)
SORTKEY (pay_year_month, department);

-- Fact: Monthly Attendance Summary
CREATE TABLE IF NOT EXISTS dwh.fact_attendance_summary (
    empid               VARCHAR(64)     NOT NULL,
    attendance_month    VARCHAR(16)     NOT NULL,
    total_days_logged   BIGINT,
    total_hours_worked  DOUBLE PRECISION,
    avg_daily_hours     DOUBLE PRECISION,
    present_days        BIGINT,
    absent_days         BIGINT,
    _gold_updated_ts    TIMESTAMP,
    PRIMARY KEY (empid, attendance_month)
)
DISTSTYLE KEY
DISTKEY (empid)
SORTKEY (attendance_month, empid);

-- Fact: Recruitment Metrics
CREATE TABLE IF NOT EXISTS dwh.fact_recruitment_metrics (
    department          VARCHAR(128)    NOT NULL,
    source_channel      VARCHAR(128)    NOT NULL,
    applied_month       VARCHAR(16)     NOT NULL,
    total_applicants    BIGINT,
    total_hired         BIGINT,
    conversion_rate_pct DOUBLE PRECISION,
    _gold_updated_ts    TIMESTAMP,
    PRIMARY KEY (department, source_channel, applied_month)
)
DISTSTYLE ALL
SORTKEY (applied_month, department);
