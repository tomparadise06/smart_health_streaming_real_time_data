# Installation du Raspberry Pi 4 (Raspberry Pi OS Lite 64 bits, Debian 13)

Accès : `ssh <utilisateur>@health-pi.local` depuis le PC (même réseau Wi-Fi que l'ESP32).

## M2 – Mosquitto
```bash
sudo apt update
sudo apt install -y mosquitto mosquitto-clients
sudo mosquitto_passwd -c /etc/mosquitto/passwd esp32-01   # -c seulement pour le 1er compte
sudo mosquitto_passwd /etc/mosquitto/passwd esp32-02
sudo mosquitto_passwd /etc/mosquitto/passwd bridge
sudo cp infra/raspberry-pi/mosquitto/smarthealth.conf /etc/mosquitto/conf.d/
sudo chown mosquitto: /etc/mosquitto/passwd && sudo chmod 0700 /etc/mosquitto/passwd
sudo systemctl enable mosquitto && sudo systemctl restart mosquitto
```
Test : `mosquitto_sub -h localhost -u bridge -P "$MQTT_BRIDGE_PASSWORD" -t 'health/devices/+/vitals' -v`

## M3 – Kafka KRaft (3.9.1, Java 21)
```bash
sudo apt install -y openjdk-21-jre-headless
cd ~ && wget https://archive.apache.org/dist/kafka/3.9.1/kafka_2.13-3.9.1.tgz
tar xzf kafka_2.13-3.9.1.tgz && mv kafka_2.13-3.9.1 kafka && rm kafka_2.13-3.9.1.tgz
mkdir -p ~/kafka-data
sed -i 's#^log.dirs=.*#log.dirs=/home/admin/kafka-data#' ~/kafka/config/kraft/server.properties
cd ~/kafka && ID=$(bin/kafka-storage.sh random-uuid)
bin/kafka-storage.sh format -t $ID -c config/kraft/server.properties   # une seule fois
sudo cp infra/raspberry-pi/kafka/kafka.service /etc/systemd/system/
sudo systemctl daemon-reload && sudo systemctl enable --now kafka
sh infra/raspberry-pi/kafka/create_topics.sh
```

## Python (pont, nettoyage, simulateur)
```bash
sudo apt install -y python3-venv
python3 -m venv ~/venv
~/venv/bin/pip install confluent-kafka "paho-mqtt>=2"
```

## Secrets (M9)
Les mots de passe ne sont jamais dans le code : ils sont passés par variables d'environnement.
```bash
export MQTT_PASSWORD=...          # compte esp32-02 (simulateur)
export MQTT_BRIDGE_PASSWORD=...   # compte bridge (pont MQTT -> Kafka)
```
Côté ESP32 : `secrets.h` (copie de `secrets.example.h`), exclu par `.gitignore`.
