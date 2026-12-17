/*
 * ==========================================================================
 *  Smart Health Streaming – ESP32 esp32-01 : COLLECTE D'ANOMALIES ÉTIQUETÉES (M5)
 * ==========================================================================
 *  Projet M2 Data Management & IA – tâche M1 (acquisition ESP32)
 *  Usage PÉDAGOGIQUE : données SIMULÉES, aucun capteur, aucun usage clinique.
 *
 *  Toutes les 0,1 s (mode collecte), cette carte :
 *    1. simule 3 mesures : fréquence cardiaque, SpO2, température
 *    2. construit un événement JSON (contrat v1.0 du sujet)
 *    3. l'envoie en MQTT QoS 1 au Raspberry Pi sur health/devices/esp32-01/vitals
 *
 *  MODE COLLECTE M5 (temporaire) :
 *    - ANOMALY_PROB = 1.0 : un épisode recommence dès que le précédent se termine,
 *      donc presque toutes les mesures sont anormales (tachycardie, désaturation, fièvre) ;
 *    - label_anomaly = ÉTIQUETTE CONNUE : type de l'épisode en cours, null sinon.
 *      Elle sert à ENTRAÎNER / ÉVALUER le modèle, jamais comme variable d'entrée ;
 *    - PERIOD_MS = 100 : collecte accélérée (la simulation avance par mesure, pas par seconde).
 *  Après la collecte : revenir au sketch esp32_smart_health (2 à 5 s, consigne M1).
 *
 *  Arduino IDE :
 *    - Carte : "ESP32S3 Dev Module"   (paquet "esp32 by Espressif" v3.x)
 *    - Tools > USB CDC On Boot : "Enabled"  (pour voir les messages en USB)
 *    - Moniteur série : 115200 bauds
 *  Montage : aucun, l'ESP32 seul alimenté en USB.
 * ==========================================================================
 */
#include <WiFi.h>
#include <time.h>
#include <sys/time.h>
#include <math.h>
#include "esp_random.h"
#include "mqtt_client.h"   // client MQTT d'Espressif (inclus dans le paquet ESP32), gère la QoS 1

// ===================== RÉSEAU =====================
// Les identifiants sont dans secrets.h (NON versionné, voir .gitignore).
// Copier secrets.example.h en secrets.h et le remplir avant de téléverser.
#include "secrets.h"   // WIFI_SSID, WIFI_PASS, MQTT_URI, MQTT_PASS

// ===================== IDENTITÉ DE LA CARTE =====================
#define DEVICE_ID   "esp32-01"
static const char *TOPIC = "health/devices/" DEVICE_ID "/vitals";

// ===================== PARAMÈTRES DE SIMULATION =====================
//                     valeur normale | variation lente | vitesse | bruit
#define HR_BASE    72.0   // bpm
#define HR_SLOW     4.0
#define HR_PERIOD  40.0
#define HR_NOISE    1.8

#define SPO2_BASE  97.5   // %
#define SPO2_SLOW   0.4
#define SPO2_PERIOD 55.0
#define SPO2_NOISE  0.35

#define TEMP_BASE  36.8   // °C
#define TEMP_SLOW   0.1
#define TEMP_PERIOD 200.0
#define TEMP_NOISE  0.04

#define PERIOD_MS      100      // collecte accélérée M5 (le sketch normal reste à 2-5 s)
#define ANOMALY_PROB   1.0      // collecte M5 : un épisode étiqueté en continu
#define MISSING_PROB   0.005    // ~1 mesure sur 200 absente -> null + quality_flag "missing"
#define LED_PIN        2
#define OUTBOX_MAX     60000    // octets gardés en mémoire pendant une coupure

// ===================== État =====================
static esp_mqtt_client_handle_t mqtt = nullptr;
static volatile bool mqttConnected = false;
static uint32_t seq = 0, dropped = 0;
static double phase = 0;
static unsigned long lastWifiTry = 0;

enum AnomalyKind { NONE, TACHY, DESAT, FEVER };   // pic cardiaque, désaturation, fièvre
static AnomalyKind epKind = NONE;
static int epLength = 0, epRemaining = 0;
static double epAmp = 0;

// ===================== Aléatoire =====================
static double uniform01() { return (esp_random() + 1.0) / 4294967297.0; }
static double gauss(double mean, double sd) {
  return mean + sd * sqrt(-2.0 * log(uniform01())) * cos(2.0 * M_PI * uniform01());
}
static double uniformRange(double a, double b) { return a + (b - a) * uniform01(); }

// ======================================================================
//  PARTIE A – GÉNÉRATION DES 3 MESURES
// ======================================================================
// Remplit hr, spo2, temp (NAN si absente) ; renvoie le nom de l'anomalie en cours ou nullptr
static const char *simulate(double &hr, double &spo2, double &temp, bool &missing) {
  double k = seq;

  // 1) valeur normale + variation lente + bruit
  hr   = HR_BASE   + HR_SLOW   * sin(k / HR_PERIOD   + phase) + gauss(0, HR_NOISE);
  spo2 = SPO2_BASE + SPO2_SLOW * sin(k / SPO2_PERIOD + phase) + gauss(0, SPO2_NOISE);
  temp = TEMP_BASE + TEMP_SLOW * sin(k / TEMP_PERIOD + phase) + gauss(0, TEMP_NOISE);

  // 2) démarrage aléatoire d'une anomalie (une des 3, tirée au hasard)
  if (epKind == NONE && uniform01() < ANOMALY_PROB) {
    int r = esp_random() % 3;
    epKind = r == 0 ? TACHY : (r == 1 ? DESAT : FEVER);
    epLength = epRemaining = 6 + esp_random() % 15;          // 6 à 20 mesures (18 à 60 s)
    epAmp = epKind == TACHY ? uniformRange(35, 60)          // +35 à +60 bpm
          : epKind == DESAT ? uniformRange(6, 12)           // -6 à -12 points de SpO2
          :                   uniformRange(1.5, 2.5);       // +1,5 à +2,5 °C
    Serial.printf("[SIM] anomalie injectée : %s pendant %d mesures\n",
                  epKind == TACHY ? "tachycardia_spike" : epKind == DESAT ? "desaturation" : "fever_drift", epLength);
  }

  // 3) application de l'anomalie en cours
  const char *label = nullptr;
  if (epKind != NONE) {
    double p = 1.0 - (double)epRemaining / epLength;         // avancement 0 -> 1
    double bell = sin(M_PI * (p + 0.5 / epLength));          // montée puis descente
    if (epKind == TACHY) { hr   += epAmp * bell;                   label = "tachycardia_spike"; }
    if (epKind == DESAT) { spo2 -= epAmp * bell;                   label = "desaturation"; }
    if (epKind == FEVER) { temp += epAmp * fmin(1.0, 2 * p + 0.2); label = "fever_drift"; }
    if (--epRemaining <= 0) epKind = NONE;
  }
  if (spo2 > 100.0) spo2 = 100.0;                            // une SpO2 ne dépasse pas 100 %

  // 4) perte de contact simulée sur une des 3 mesures -> null
  missing = uniform01() < MISSING_PROB;
  if (missing) {
    int w = esp_random() % 3;
    if (w == 0) hr = NAN; else if (w == 1) spo2 = NAN; else temp = NAN;
  }
  return label;
}

// ===================== Champs du contrat =====================
static bool utcTimestamp(char *out, size_t len) {            // timestamp_utc (ISO 8601)
  struct timeval tv;
  gettimeofday(&tv, nullptr);
  if (tv.tv_sec < 1700000000) { snprintf(out, len, "null"); return false; }   // pas encore d'heure NTP
  struct tm u;
  gmtime_r(&tv.tv_sec, &u);
  char base[24];
  strftime(base, sizeof base, "%Y-%m-%dT%H:%M:%S", &u);
  snprintf(out, len, "\"%s.%03ldZ\"", base, (long)(tv.tv_usec / 1000));
  return true;
}

static void uuid4(char *out) {                                // event_id (UUID v4)
  uint8_t b[16];
  for (int i = 0; i < 16; i += 4) { uint32_t r = esp_random(); memcpy(b + i, &r, 4); }
  b[6] = (b[6] & 0x0F) | 0x40;
  b[8] = (b[8] & 0x3F) | 0x80;
  sprintf(out, "%02x%02x%02x%02x-%02x%02x-%02x%02x-%02x%02x-%02x%02x%02x%02x%02x%02x",
          b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7], b[8], b[9], b[10], b[11], b[12], b[13], b[14], b[15]);
}

static void numOrNull(char *out, size_t len, double v, int decimals) {   // "nombre ou null"
  if (isnan(v)) snprintf(out, len, "null");
  else snprintf(out, len, "%.*f", decimals, v);
}

// ======================================================================
//  PARTIE B – RÉSEAU : Wi-Fi + MQTT
// ======================================================================
static void onWifiEvent(WiFiEvent_t event) {
  if (event == ARDUINO_EVENT_WIFI_STA_GOT_IP)
    Serial.printf("[WiFi] connecté, IP = %s\n", WiFi.localIP().toString().c_str());
  else if (event == ARDUINO_EVENT_WIFI_STA_DISCONNECTED)
    Serial.println("[WiFi] déconnecté");
}

static void wifiStart() {
  WiFi.mode(WIFI_STA);
  WiFi.onEvent(onWifiEvent);
  WiFi.setAutoReconnect(true);                 // reconnexion automatique
  WiFi.begin(WIFI_SSID, WIFI_PASS);
  Serial.printf("[WiFi] connexion à \"%s\"", WIFI_SSID);
  unsigned long t = millis();
  while (WiFi.status() != WL_CONNECTED && millis() - t < 20000) { delay(500); Serial.print("."); }
  Serial.println();
}

static void wifiWatchdog() {                   // relance toutes les 10 s si le Wi-Fi est perdu
  if (WiFi.status() != WL_CONNECTED && millis() - lastWifiTry > 10000) {
    lastWifiTry = millis();
    Serial.println("[WiFi] nouvelle tentative");
    WiFi.disconnect();
    WiFi.begin(WIFI_SSID, WIFI_PASS);
  }
}

static void onMqttEvent(void *args, esp_event_base_t base, int32_t id, void *data) {
  switch ((esp_mqtt_event_id_t)id) {
    case MQTT_EVENT_CONNECTED:    mqttConnected = true;  Serial.println("[MQTT] connecté au broker"); break;
    case MQTT_EVENT_DISCONNECTED: mqttConnected = false; Serial.println("[MQTT] déconnecté, reconnexion auto..."); break;
    case MQTT_EVENT_ERROR:        Serial.println("[MQTT] erreur : vérifier IP du Pi, mot de passe, réseau"); break;
    default: break;
  }
}

static void mqttStart() {
  esp_mqtt_client_config_t cfg = {};
  cfg.broker.address.uri = MQTT_URI;
  cfg.credentials.username = DEVICE_ID;        // compte MQTT = nom de la carte
  cfg.credentials.client_id = DEVICE_ID;
  cfg.credentials.authentication.password = MQTT_PASS;
  cfg.session.keepalive = 30;
  cfg.network.reconnect_timeout_ms = 3000;     // reconnexion automatique toutes les 3 s
  mqtt = esp_mqtt_client_init(&cfg);
  esp_mqtt_client_register_event(mqtt, MQTT_EVENT_ANY, onMqttEvent, nullptr);
  esp_mqtt_client_start(mqtt);
}

// ======================================================================
//  PROGRAMME PRINCIPAL
// ======================================================================
void setup() {
  Serial.begin(115200);
  delay(500);
  pinMode(LED_PIN, OUTPUT);
  Serial.println("\n=== Smart Health – " DEVICE_ID " – 3 mesures simulées ===");
  phase = 2 * M_PI * uniform01();
  wifiStart();
  configTime(0, 0, "pool.ntp.org", "time.google.com");   // heure UTC
  mqttStart();
}

void loop() {
  static unsigned long last = 0;
  wifiWatchdog();
  if (millis() - last < PERIOD_MS) { delay(10); return; }
  last = millis();

  // --- A : générer les 3 mesures ---
  double hr, spo2, temp;
  bool missing;
  const char *label = simulate(hr, spo2, temp, missing);

  // --- construire le JSON (contrat v1.0) ---
  char ts[40];
  bool hasTime = utcTimestamp(ts, sizeof ts);
  const char *quality = !hasTime ? "suspect" : missing ? "missing" : "ok";
  char id[37];
  uuid4(id);
  char sHr[16], sSpo[16], sTemp[16];
  numOrNull(sHr, sizeof sHr, hr, 1);
  numOrNull(sSpo, sizeof sSpo, spo2, 1);
  numOrNull(sTemp, sizeof sTemp, temp, 2);
  char lbl[32];
  if (label) snprintf(lbl, sizeof lbl, "\"%s\"", label); else strcpy(lbl, "null");

  char payload[448];
  snprintf(payload, sizeof payload,
           "{\"schema_version\":\"1.0\","
           "\"event_id\":\"%s\","
           "\"device_id\":\"" DEVICE_ID "\","
           "\"timestamp_utc\":%s,"
           "\"heart_rate_bpm\":%s,"
           "\"spo2_pct\":%s,"
           "\"temperature_c\":%s,"
           "\"source\":\"synthetic\","
           "\"quality_flag\":\"%s\","
           "\"seq\":%lu,"
           "\"label_anomaly\":%s}",
           id, ts, sHr, sSpo, sTemp, quality, (unsigned long)seq, lbl);
  seq++;

  // --- B : envoyer (QoS 1, gardé en mémoire si le broker est injoignable) ---
  if (esp_mqtt_client_get_outbox_size(mqtt) < OUTBOX_MAX) {
    esp_mqtt_client_enqueue(mqtt, TOPIC, payload, 0, 1, 0, true);
  } else {
    dropped++;
  }

  digitalWrite(LED_PIN, HIGH);
  Serial.printf("%s %s\n", mqttConnected ? "[envoyé]" : "[en attente]", payload);
  if (dropped) Serial.printf("[!] %lu messages abandonnés (mémoire pleine)\n", (unsigned long)dropped);
  delay(50);
  digitalWrite(LED_PIN, LOW);
}
