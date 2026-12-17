// Copier ce fichier en secrets.h (même dossier) et le remplir.
// secrets.h est exclu de Git par .gitignore : ne jamais le versionner.
#pragma once
#define WIFI_SSID   "nom-du-reseau-2.4GHz"
#define WIFI_PASS   "mot-de-passe-wifi"
#define MQTT_URI    "mqtt://IP_DU_RASPBERRY:1883"   // IP donnée par : hostname -I
#define MQTT_PASS   "mot-de-passe-du-compte-esp32-01"
