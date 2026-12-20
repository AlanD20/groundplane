CREATE ROLE qa_app LOGIN PASSWORD 'disposable-gp-qa';
CREATE ROLE qa_reporting LOGIN PASSWORD 'disposable-gp-qa';
CREATE DATABASE qa_app OWNER qa_app;
CREATE DATABASE qa_reporting OWNER qa_reporting;
REVOKE ALL ON DATABASE qa_app FROM PUBLIC;
REVOKE ALL ON DATABASE qa_reporting FROM PUBLIC;
