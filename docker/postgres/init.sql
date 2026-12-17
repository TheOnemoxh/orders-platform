-- Database-per-service on one Postgres instance (fine for local/demo; each service only
-- ever connects to its own database, so splitting them across servers needs no code change).
CREATE DATABASE orders;
CREATE DATABASE inventory;
CREATE DATABASE payments;
CREATE DATABASE shipping;
CREATE DATABASE notifications;
