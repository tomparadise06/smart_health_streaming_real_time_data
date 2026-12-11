# Firmware ESP32-S3 – esp32-01 (M1)

Simule fréquence cardiaque, SpO2 et température toutes les 3 s, publie le JSON v1.0
en MQTT QoS 1 sur `health/devices/esp32-01/vitals` (reconnexion Wi-Fi/MQTT, horodatage UTC NTP,
anomalies étiquetées dans `label_anomaly`).

1. Copier `secrets.example.h` en `secrets.h` et le remplir (**jamais commité**, voir .gitignore).
2. Arduino IDE 2, paquet « esp32 by Espressif » 3.x, carte **ESP32S3 Dev Module**,
   **Tools > USB CDC On Boot : Enabled**, moniteur série 115200.
