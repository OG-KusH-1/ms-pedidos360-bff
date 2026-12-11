#!/bin/bash
# ============================================================
# deploy.sh - Script de despliegue Pedidos360 en EC2
# Evaluación Parcial N° 5 & Presentación Final (EP6)
# Despliega:
#   - Swap 4GB automático (protección OOM en EC2)
#   - Clúster RabbitMQ (2 nodos) con Docker Compose
#   - Clúster Apache Kafka (3 Zookeepers + 3 Brokers) + Kafka-UI (:8090)
#   - ms-pedidos360-bff    (p. 8080)
#   - ms-productos360      (p. 8081)
#   - ms-pedidos360-notify (p. 8082)
# SO: Amazon Linux 2023 / Ubuntu
# Uso: bash deploy.sh
# ============================================================

set -e
RED='\033[0;31m'; GREEN='\033[0;32m'; YELLOW='\033[1;33m'; NC='\033[0m'

log()  { echo -e "${GREEN}[OK]${NC} $1"; }
warn() { echo -e "${YELLOW}[INFO]${NC} $1"; }
err()  { echo -e "${RED}[ERROR]${NC} $1"; exit 1; }

echo "============================================"
echo "   PEDIDOS360 - Despliegue Examen Final Transversal"
echo "   RabbitMQ + 3 ZK + 3 Kafka + Kafka-UI + 3 MS + Frontend"
echo "============================================"

# Rama a desplegar (se puede sobrescribir: BRANCH=main bash deploy.sh)
BRANCH="${BRANCH:-feature/eft-final}"
# SKIP_GIT=1 despliega el código ya presente en $APP_DIR sin sincronizar con GitHub
SKIP_GIT="${SKIP_GIT:-0}"
APP_DIR="/opt/pedidos360"
LOG_DIR="/var/log/pedidos360"
GITHUB_USER="OG-KusH-1"

# ============================================================
# PASO 0: Garantizar Swap de 4GB (evita OOM Killer en EC2)
# ============================================================
TOTAL_MEM_MB=$(free -m | awk '/^Mem:/{print $2}')
if [ "$TOTAL_MEM_MB" -ge 7000 ]; then
  log "RAM ${TOTAL_MEM_MB} MB: no se necesita swap."
elif [ "$(swapon --show | wc -l)" -eq 0 ]; then
  warn "Configurando archivo Swap de 4GB..."
  sudo fallocate -l 4G /swapfile 2>/dev/null || sudo dd if=/dev/zero of=/swapfile bs=1M count=4096 status=none
  sudo chmod 600 /swapfile
  sudo mkswap /swapfile >/dev/null
  sudo swapon /swapfile
  grep -q "/swapfile" /etc/fstab || echo '/swapfile none swap sw 0 0' | sudo tee -a /etc/fstab >/dev/null
  log "Swap de 4GB activo."
else
  log "Swap ya configurado."
fi

if [ "$TOTAL_MEM_MB" -lt 7000 ]; then
  warn "La instancia tiene ${TOTAL_MEM_MB} MB de RAM. Para 3 ZK + 3 Kafka + 2 RabbitMQ + 3 JVM se recomienda >= 8 GB (t3.large)."
fi

# ============================================================
# PASO 1: Java 21, Maven y Git
# ============================================================
warn "Verificando Java 21, Maven y Git..."
if ! ls -d /usr/lib/jvm/java-21-amazon-corretto* &>/dev/null && ! ls -d /usr/lib/jvm/java-21-openjdk* &>/dev/null; then
  warn "Instalando Java 21..."
  sudo dnf install -y java-21-amazon-corretto-devel 2>/dev/null || sudo apt-get install -y openjdk-21-jdk-headless
fi
command -v mvn &>/dev/null || { warn "Instalando Maven..."; sudo dnf install -y maven 2>/dev/null || sudo apt-get install -y maven; }
command -v git &>/dev/null || { warn "Instalando Git..."; sudo dnf install -y git 2>/dev/null || sudo apt-get install -y git; }

# Fijar JAVA_HOME en Java 21 DESPUÉS de instalar (Maven puede traer Java 17 como default)
export JAVA_HOME=$(ls -d /usr/lib/jvm/java-21-amazon-corretto* /usr/lib/jvm/java-21-openjdk* 2>/dev/null | head -n 1)
[ -n "$JAVA_HOME" ] || err "No se encontró Java 21 en /usr/lib/jvm"
export PATH="$JAVA_HOME/bin:$PATH"
java -version 2>&1 | head -1 | grep -q '"21' || err "java no apunta a Java 21: $(java -version 2>&1 | head -1)"
log "Java: $(java -version 2>&1 | head -1)"
log "Maven: $(mvn -v 2>/dev/null | head -1)"

# ============================================================
# PASO 2: Docker + plugin Docker Compose v2
# ============================================================
warn "Verificando Docker y Docker Compose..."
if ! command -v docker &>/dev/null; then
  warn "Instalando Docker..."
  sudo dnf install -y docker 2>/dev/null || sudo apt-get install -y docker.io
  sudo usermod -aG docker "$USER" || true
fi
sudo systemctl enable --now docker >/dev/null 2>&1 || sudo systemctl start docker

# En Amazon Linux 2023 "dnf install docker" NO incluye el plugin compose
if ! sudo docker compose version &>/dev/null; then
  warn "Instalando plugin Docker Compose v2..."
  if ! sudo apt-get install -y docker-compose-plugin 2>/dev/null; then
    ARCH=$(uname -m)
    sudo mkdir -p /usr/local/lib/docker/cli-plugins
    sudo curl -fsSL "https://github.com/docker/compose/releases/latest/download/docker-compose-linux-${ARCH}" \
      -o /usr/local/lib/docker/cli-plugins/docker-compose
    sudo chmod +x /usr/local/lib/docker/cli-plugins/docker-compose
  fi
fi
# docker compose build (frontend) requiere el plugin buildx >= 0.17
if ! sudo docker buildx version &>/dev/null; then
  warn "Instalando plugin Docker Buildx..."
  BX=$(curl -fsSL https://api.github.com/repos/docker/buildx/releases/latest | grep -m1 tag_name | cut -d'"' -f4)
  sudo mkdir -p /usr/local/lib/docker/cli-plugins
  sudo curl -fsSL -o /usr/local/lib/docker/cli-plugins/docker-buildx "https://github.com/docker/buildx/releases/download/${BX}/buildx-${BX}.linux-amd64"
  sudo chmod +x /usr/local/lib/docker/cli-plugins/docker-buildx
fi
sudo docker compose version &>/dev/null || err "Docker Compose no quedó instalado."
log "Docker activo. $(sudo docker compose version)"

dc() { sudo docker compose "$@"; }

# ============================================================
# PASO 3: Detener procesos Java previos (solo los .jar, no este script)
# ============================================================
warn "Deteniendo microservicios previos..."
for svc in ms-pedidos360-bff ms-productos360 ms-pedidos360-notify; do
  sudo pkill -f "java .*${svc}-.*\.jar" 2>/dev/null || true
done
sleep 3

# ============================================================
# PASO 4: Preparar directorios y sincronizar Git
# ============================================================
sudo mkdir -p "$APP_DIR" "$LOG_DIR"
sudo chown -R "$USER":"$USER" "$APP_DIR" "$LOG_DIR" 2>/dev/null || true
cd "$APP_DIR"

warn "Sincronizando repositorios en rama '$BRANCH'..."
sync_repo() {
  local repo_name=$1
  local repo_url="https://github.com/${GITHUB_USER}/${repo_name}.git"
  if [ -d "$repo_name/.git" ]; then
    warn "Actualizando $repo_name..."
    git -C "$repo_name" fetch origin
    git -C "$repo_name" checkout "$BRANCH" 2>/dev/null || git -C "$repo_name" checkout -b "$BRANCH" "origin/$BRANCH"
    git -C "$repo_name" reset --hard "origin/$BRANCH"
  else
    warn "Clonando $repo_name..."
    rm -rf "$repo_name"
    git clone -b "$BRANCH" "$repo_url"
  fi
  log "$repo_name @ $(git -C "$repo_name" log --oneline -1)"
}
if [ "$SKIP_GIT" = "1" ]; then
  warn "SKIP_GIT=1: se usa el código ya copiado en $APP_DIR (sin git)."
else
  sync_repo "ms-pedidos360-bff"
  sync_repo "ms-productos360"
  sync_repo "ms-pedidos360-notify"
  sync_repo "frontend-pedidos360"
fi

INFRA="$APP_DIR/ms-pedidos360-bff/infra"
[ -f "$INFRA/mq/docker-compose.yml" ]       || err "No existe $INFRA/mq/docker-compose.yml"
[ -f "$INFRA/kafka/docker-compose.yml" ]    || err "No existe $INFRA/kafka/docker-compose.yml"
[ -f "$INFRA/kafka-ui/docker-compose.yml" ] || err "No existe $INFRA/kafka-ui/docker-compose.yml"

# ============================================================
# PASO 5A: Clúster RabbitMQ (2 nodos)
# ============================================================
warn "Iniciando Clúster RabbitMQ (2 nodos)..."
cd "$INFRA/mq"
dc down --remove-orphans || true
dc up -d

warn "Esperando que rabbitmq1 y rabbitmq2 respondan..."
# La imagen rabbitmq a veces falla en el primer arranque con
# "Error when reading .erlang.cookie: eacces"; reiniciar el contenedor lo resuelve.
for node in rabbitmq1 rabbitmq2; do
  restarts=0
  for i in $(seq 1 40); do
    sudo docker exec "$node" rabbitmq-diagnostics -q check_running &>/dev/null && { log "$node activo."; break; }
    if [ "$(sudo docker inspect -f '{{.State.Running}}' "$node" 2>/dev/null)" != "true" ] && [ "$restarts" -lt 3 ]; then
      restarts=$((restarts+1))
      warn "$node se detuvo al arrancar (intento de reinicio $restarts/3)..."
      sudo docker start "$node" >/dev/null
    fi
    sleep 3
    [ "$i" -eq 40 ] && err "$node no arrancó. Revisa: sudo docker logs $node"
  done
done
sleep 5
RUNNING=$(sudo docker exec rabbitmq1 rabbitmqctl cluster_status --formatter json 2>/dev/null | grep -o 'rabbit@rabbitmq[12]' | sort -u | wc -l)
sudo docker exec rabbitmq1 rabbitmqctl cluster_status | sed -n '/Running Nodes/,/^$/p' || true
if [ "$RUNNING" -lt 2 ]; then
  warn "rabbitmq2 no aparece en el clúster. Uniéndolo manualmente..."
  sudo docker exec rabbitmq2 rabbitmqctl stop_app
  sudo docker exec rabbitmq2 rabbitmqctl reset
  sudo docker exec rabbitmq2 rabbitmqctl join_cluster rabbit@rabbitmq1
  sudo docker exec rabbitmq2 rabbitmqctl start_app
fi
log "Clúster RabbitMQ operativo."

# ============================================================
# PASO 5B: Clúster Kafka (3 Zookeepers + 3 Brokers) + Kafka-UI
# ============================================================
warn "Iniciando Clúster Apache Kafka (3 Zookeepers + 3 Brokers)..."
# Kafka-UI usa la red externa del clúster: bajarlo primero
(cd "$INFRA/kafka-ui" && dc down --remove-orphans) || true
cd "$INFRA/kafka"
dc down --remove-orphans || true
dc up -d

warn "Esperando que los 3 brokers se registren en Zookeeper (máx. 3 min)..."
BROKERS=""
for i in $(seq 1 36); do
  BROKERS=$(sudo docker exec zookeeper1 zookeeper-shell localhost:2181 ls /brokers/ids 2>/dev/null | tail -1)
  echo "$BROKERS" | grep -q "1" && echo "$BROKERS" | grep -q "2" && echo "$BROKERS" | grep -q "3" && break
  sleep 5
  [ "$i" -eq 36 ] && err "No se registraron los 3 brokers (actual: $BROKERS). Revisa: sudo docker logs kafka1"
done
log "Brokers activos en Zookeeper: $BROKERS"

warn "Iniciando Kafka-UI en puerto 8090..."
cd "$INFRA/kafka-ui"
dc up -d
log "Kafka-UI iniciado."

# ============================================================
# PASO 6: Compilar y ejecutar microservicios Spring Boot
# ============================================================
export RABBITMQ_HOST=localhost
export RABBITMQ_PORT=5672
export RABBITMQ_USERNAME=admin
export RABBITMQ_PASSWORD=admin123
export SPRING_RABBITMQ_HOST=localhost
export SPRING_RABBITMQ_PORT=5672
export SPRING_RABBITMQ_USERNAME=admin
export SPRING_RABBITMQ_PASSWORD=admin123
export KAFKA_BOOTSTRAP_SERVERS=localhost:9092,localhost:9093,localhost:9094

start_service() {
  local name=$1 heap=$2 logfile=$3
  warn "Compilando $name..."
  cd "$APP_DIR/$name"
  mvn clean package -DskipTests -q || err "Falló la compilación de $name"
  local jar
  jar=$(ls target/${name}-*.jar 2>/dev/null | grep -v original | head -1)
  [ -n "$jar" ] || err "No se encontró el .jar de $name en target/"
  nohup java -Xms128m -Xmx"$heap" -jar "$jar" \
    --spring.config.location=src/main/resources/application.properties \
    > "$LOG_DIR/$logfile" 2>&1 &
  log "$name lanzado (PID $!) -> $LOG_DIR/$logfile"
}

# El BFF crea los tópicos (RF=3) al iniciar: va primero
start_service ms-pedidos360-bff    320m bff.log
start_service ms-productos360      256m productos.log
start_service ms-pedidos360-notify 256m notify.log

# ============================================================
# PASO 7: Health checks con reintentos (máx. 3 min por servicio)
# ============================================================
wait_health() {
  local name=$1 port=$2 logfile=$3
  for i in $(seq 1 36); do
    if curl -s "http://localhost:${port}/actuator/health" | grep -q '"UP"'; then
      log "$name ($port): UP"; return 0
    fi
    if ! pgrep -f "java .*${name}-.*\.jar" >/dev/null; then
      echo -e "${RED}[ERROR]${NC} $name se detuvo. Últimas líneas de $LOG_DIR/$logfile:"
      tail -n 25 "$LOG_DIR/$logfile"; return 1
    fi
    sleep 5
  done
  warn "$name ($port) no respondió UP en 3 min. Revisa: tail -f $LOG_DIR/$logfile"
  curl -s "http://localhost:${port}/actuator/health"; echo
  return 1
}

echo ""
echo "============================================"
echo "   ESTADO DE CONTENEDORES Y SERVICIOS"
echo "============================================"
sudo docker ps --format "table {{.Names}}\t{{.Status}}\t{{.Ports}}"
echo ""
FAIL=0
wait_health ms-pedidos360-bff    8080 bff.log       || FAIL=1
wait_health ms-productos360      8081 productos.log || FAIL=1
wait_health ms-pedidos360-notify 8082 notify.log    || FAIL=1

# ============================================================
# PASO 8: Frontend Angular (Docker multi-stage: build + nginx :80)
# ============================================================
if [ -f "$APP_DIR/frontend-pedidos360/docker-compose.yml" ]; then
  warn "Construyendo y levantando el frontend (nginx :80)..."
  (cd "$APP_DIR/frontend-pedidos360" && dc up -d --build) || { warn "Falló el build del frontend"; FAIL=1; }
  for i in $(seq 1 24); do
    curl -s -o /dev/null -w "%{http_code}" http://localhost:80/ | grep -q 200 && { log "Frontend (80): UP"; break; }
    sleep 5
    [ "$i" -eq 24 ] && { warn "Frontend no respondió en :80"; FAIL=1; }
  done
else
  warn "No existe frontend-pedidos360/docker-compose.yml: se omite el frontend."
fi

echo ""
warn "Tópicos Kafka creados:"
sudo docker exec kafka1 kafka-topics --bootstrap-server kafka1:29092 --list 2>/dev/null | grep -v '^__' || true

TOKEN=$(curl -s -X PUT "http://169.254.169.254/latest/api/token" -H "X-aws-ec2-metadata-token-ttl-seconds: 60" 2>/dev/null || true)
PUBLIC_IP=$(curl -s -H "X-aws-ec2-metadata-token: $TOKEN" http://169.254.169.254/latest/meta-data/public-ipv4 2>/dev/null || echo 'IP_EC2')
echo ""
echo "============================================"
echo "RabbitMQ Management UI: http://${PUBLIC_IP}:15672 (admin / admin123)"
echo "Kafka-UI:               http://${PUBLIC_IP}:8090"
echo "Frontend (nube, HTTPS): https://c77751dk3i.execute-api.us-east-1.amazonaws.com/"
echo "Frontend (directo):     http://${PUBLIC_IP}/"
echo "BFF:                    http://${PUBLIC_IP}:8080/actuator/health"
echo "Productos:              http://${PUBLIC_IP}:8081/actuator/health"
echo "Logs:                   $LOG_DIR"
echo "Security Group: abrir 80 (frontend), 8080, 8081 (API Gateway), 8090, 15672 (demo)"
echo "============================================"
[ "$FAIL" -eq 0 ] && log "Despliegue completo." || warn "Despliegue terminado con servicios con problemas (ver arriba)."
