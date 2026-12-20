CREATE DATABASE qa_app;
CREATE DATABASE qa_reporting;
CREATE USER 'qa_app'@'%' IDENTIFIED BY 'disposable-gp-qa';
CREATE USER 'qa_reporting'@'%' IDENTIFIED BY 'disposable-gp-qa';
GRANT ALL ON qa_app.* TO 'qa_app'@'%';
GRANT ALL ON qa_reporting.* TO 'qa_reporting'@'%';
