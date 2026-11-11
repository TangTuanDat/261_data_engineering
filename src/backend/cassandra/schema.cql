-- Query-driven serving tables (report: architect.tex, tab:cassandra_tables).
-- Every write is an upsert on the primary key, so replaying a micro-batch is idempotent.

CREATE KEYSPACE IF NOT EXISTS oulad
  WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};

-- BR1: latest at-risk alerts for one module presentation (one tutor's list).
CREATE TABLE IF NOT EXISTS oulad.alerts_by_module (
  code_module         text,
  code_presentation   text,
  sim_day             int,
  id_student          int,
  days_inactive       int,
  clicks_7d           int,
  module_median_7d    double,
  reason              text,      -- 'inactive' | 'low_activity' | 'both'
  updated_at          timestamp,
  PRIMARY KEY ((code_module, code_presentation), sim_day, id_student)
) WITH CLUSTERING ORDER BY (sim_day DESC, id_student ASC);

-- BR1, BR3: one student's daily activity in one module presentation.
CREATE TABLE IF NOT EXISTS oulad.activity_by_enrolment (
  id_student          int,
  code_module         text,
  code_presentation   text,
  sim_day             int,
  sum_click           int,
  n_materials         int,
  updated_at          timestamp,
  PRIMARY KEY ((id_student, code_module, code_presentation), sim_day)
);

-- BR2: students of one assessment grouped by submission status.
CREATE TABLE IF NOT EXISTS oulad.submission_status_by_assessment (
  id_assessment       int,
  status              text,      -- 'on_time' | 'late' | 'missing' | 'banked' | 'unregistered'
  id_student          int,
  code_module         text,
  code_presentation   text,
  deadline            int,
  date_submitted      int,
  score               double,
  updated_at          timestamp,
  PRIMARY KEY ((id_assessment), status, id_student)
);

-- BR5: risk scores of one module presentation at the end of one week.
CREATE TABLE IF NOT EXISTS oulad.risk_by_module (
  code_module         text,
  code_presentation   text,
  week                int,
  id_student          int,
  risk_score          double,
  model_version       text,
  snapshot_day        int,
  PRIMARY KEY ((code_module, code_presentation, week), id_student)
);

-- Last simulated day the streaming job has closed (shown in the application header).
CREATE TABLE IF NOT EXISTS oulad.sim_clock (
  name                text PRIMARY KEY,
  sim_day             int,
  updated_at          timestamp
);

-- BR1 alerts from the Flink job (phương án A of the streaming benchmark, oulad.flink).
-- Same layout as alerts_by_module, so check C10 compares the two directly.
CREATE TABLE IF NOT EXISTS oulad.alerts_by_module_flink (
  code_module         text,
  code_presentation   text,
  sim_day             int,
  id_student          int,
  days_inactive       int,
  clicks_7d           int,
  module_median_7d    double,
  reason              text,
  updated_at          timestamp,
  PRIMARY KEY ((code_module, code_presentation), sim_day, id_student)
) WITH CLUSTERING ORDER BY (sim_day DESC, id_student ASC);
