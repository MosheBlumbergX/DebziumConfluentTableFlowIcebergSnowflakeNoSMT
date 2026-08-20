CREATE USER 'debezium'@'%' IDENTIFIED WITH mysql_native_password BY 'dbz';
GRANT SELECT, RELOAD, SHOW DATABASES, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'debezium'@'%';
FLUSH PRIVILEGES;

CREATE DATABASE IF NOT EXISTS mydb;
GRANT ALL PRIVILEGES ON mydb.* TO 'debezium'@'%';

USE mydb;

CREATE TABLE IF NOT EXISTS team (
  id            INT          NOT NULL PRIMARY KEY AUTO_INCREMENT,
  name          VARCHAR(255) NOT NULL,
  email         VARCHAR(255) NOT NULL,
  last_modified DATETIME     NOT NULL
);

INSERT INTO team (name, email, last_modified) VALUES
  ('kafka', 'kafka@apache.org', NOW()),
  ('another', 'another@apache.org', NOW());

ALTER TABLE team AUTO_INCREMENT = 101;
