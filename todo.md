# 14. TODO

* MLflow: stop saving the model with pickle.
* Build a lightweight AI agent:

| Component    | Choice                       |
| ------------ | ---------------------------- |
| Model        | Qwen 2.5 0.5B (Q4)           |
| Runtime      | llama.cpp   / pydentic       |
| Agent Logic  | Custom Python                |
| Tool Calls   | Function dispatch dictionary |
| Memory       | SQLite                       |
| Vector Store | None initially               |

# airflow ui
mdp:1234
user:admin
---------------------------------------------------------

install posgtgresql
sudo apt update
sudo apt install postgresql postgresql-contrib
then
sudo service postgresql start
output:  * Starting PostgreSQL 12 database server   

sudo -u postgres psql
CREATE DATABASE airflow;
CREATE USER airflow WITH PASSWORD 'airflow';
GRANT ALL PRIVILEGES ON DATABASE airflow TO airflow;
then exit
\q 

change in airflow config file
[database]
sql_alchemy_conn = postgresql+psycopg2://airflow:airflow@localhost/airflow
ie with
username = airflow
password = airflow
db name = airflow

airflow db migrate

download prometheus

PROM_VERSION="3.12.0"
wget https://github.com/prometheus/prometheus/releases/download/v${PROM_VERSION}/prometheus-${PROM_VERSION}.linux-amd64.tar.gz
wget https://github.com/prometheus/prometheus/releases/download/v${PROM_VERSION}/sha256sums.txt

grep "prometheus-${PROM_VERSION}.linux-amd64.tar.gz" sha256sums.txt | sha256sum -c -
tar xvfz prometheus-${PROM_VERSION}.linux-amd64.tar.gz

run prometheus
./prometheus-${PROM_VERSION}.linux-amd64/prometheus --config.file=./prometheus-${PROM_VERSION}.linux-amd64/prometheus.yml


# prometheus
access the UI: http://localhost:9090
command to enter in the UI:

see the **Useful queries** table in section C.3.1.
grafana
install grafana
```shell
sudo apt install grafana
```
lunch grafana
```shell
sudo grafana-server   --homepath /usr/share/grafana   --config /etc/grafana/grafana.ini
```
reach grafana : http://localhost:3000

user : admin
password = airflow

#### TODO: display logs

workflow: Airflow Workers/Scheduler
          ↓
      Log files
          ↓
       Promtail
          ↓
         Loki
          ↓
       Grafana
