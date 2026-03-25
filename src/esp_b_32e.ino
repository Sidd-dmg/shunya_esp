
#include <esp_now.h>
#include <WiFi.h>
#include <PubSubClient.h>
#include <EEPROM.h>
#include <esp_wifi.h>
#include <WiFiProv.h>
#include <ArduinoJson.h>
#include <HTTPClient.h>
#include <Update.h>
#include <WiFiClientSecure.h>
#include <esp_ota_ops.h>
#include <SPIFFS.h>
#include <time.h>
#include <freertos/FreeRTOS.h>
#include <freertos/task.h>
#include <freertos/semphr.h>
#include <freertos/queue.h>

// ==================== FORWARD DECLARATIONS ====================
void setupWiFi();
void markFirmwareValid();
void saveManualModeConfig();
void printCurrentConfig();
void runHybridMode();
void sendFlags(uint8_t f1, uint8_t f2, uint8_t f3, uint8_t f4, uint8_t f5);

// ==================== MQTT CONFIGURATION ====================
const char* mqtt_server   = "82.112.230.108";
const int   mqtt_port     = 1883;
const char* mqtt_user     = "shunya";
const char* mqtt_password = "shunyaIOT";

// ==================== NTP PARAMS ====================
const char* ntpServer          = "pool.ntp.org";
const long  gmtOffset_sec      = 19800;   // IST = UTC + 5:30 hours = 19800 seconds
const int   daylightOffset_sec = 0;       // No daylight saving in India

bool          timeSync   = false;
unsigned long lastNTPSync = 0;
#define NTP_SYNC_INTERVAL 3600000  // Sync every hour

// ==================== OTA CONFIGURATION ====================
const char* OTA_URL         = "https://raw.githubusercontent.com/Sidd-dmg/yoobee-shunya/refs/heads/main/ota/32e/firmware.bin";
const char* VERSION_URL     = "https://raw.githubusercontent.com/Sidd-dmg/yoobee-shunya/refs/heads/main/ota/32e/version.txt";
const char* CURRENT_VERSION = "4.0.1";
#define OTA_CHECK_INTERVAL 3600000  // Check for updates every hour (in milliseconds)

// ==================== COMMUNICATION PROTOCOL ====================
#define START_BYTE   0xAA
#define END_BYTE     0x55
#define FLAGS_CMD    0x01
#define FLOATS_CMD   0x02
#define CONTROL_CMD  0x03

uint8_t wifi_flag              = 0;
uint8_t mqtt_flag              = 0;
uint8_t pair_mode              = 0;
uint8_t ota_available          = 0;
WiFiClientSecure secureClient;
uint8_t control_states[7]      = {0, 0, 0, 0, 0, 0, 0};

float temps[4];
float hums[4];

// ==================== HARDWARE CONFIGURATION ====================
#define BOOT_BUTTON_PIN  0
#define RELAY1_PIN       8   // i1
#define RELAY2_PIN       18  // i2
#define RELAY3_PIN       16  // i3
#define RELAY4_PIN       15  // i4
#define MAX_NODES        4
#define MAX_AUTO_RULES   16  // Allow up to 16 automation rules (4 relays x 4 nodes)
#define WIFI_CHANNEL     11

// ==================== EEPROM CONFIGURATION ====================
#define EEPROM_SIZE               4096
#define EEPROM_NODE_COUNT_ADDR    0
#define EEPROM_NODES_START_ADDR   1
#define EEPROM_MODE_ADDR          100
#define EEPROM_MANUAL_RELAYS_ADDR 101   // 4 bytes for relay states
#define EEPROM_AUTO_RULES_ADDR    110   // Expanded space
#define EEPROM_QUEUE_STATE_ADDR   290   // Queue running state (10 bytes)
#define EEPROM_QUEUE_CONFIG_ADDR  300   // Queue configuration
#define EEPROM_HYBRID_CONFIG_ADDR 450

// ==================== MESSAGE TYPES ====================
#define MSG_TYPE_PAIR_REQ 0x01
#define MSG_TYPE_PAIR_ACK 0x02
#define MSG_TYPE_DATA     0x03

// ==================== PAIRING CONFIGURATION ====================
#define PAIRING_MODE_DURATION 120000
#define BUTTON_HOLD_TIME      1000    // 1 second  - Enable pairing
#define RESET_WIFI_TIME       5000    // 5 seconds - Reset WiFi
#define RESET_NODES_TIME      10000   // 10 seconds - Reset paired nodes
#define FACTORY_RESET_TIME    20000

// ==================== OPERATION MODES ====================
#define MODE_MANUAL     0
#define MODE_AUTOMATION 1
#define MODE_QUEUE      2
#define MODE_HYBRID     3  // Combination of automation + queue

// ==================== EVENT LOG CONFIG ====================
#define EVENT_LOG_FILE        "/event_log.jsonl"
#define EVENT_LOG_MAX_ENTRIES 5000
#define EVENT_LOG_TOPIC_SUFFIX "/event_log"
#define EVENT_LOG_BATCH_SIZE  20   // Send 20 logs per batch to avoid MQTT overflow

String mqtt_event_log_topic = "";  // Will be set in setup() as deviceMAC + "/event_log"
bool   eventLogSendPending  = false;
// =============================================================

  bool automationOwns[4]  = {false, false, false, false};

// ==================== HYBRID MODE GLOBALS ====================
uint8_t hybridLogic          = 0;     // 0 = AND logic, 1 = OR logic
bool    automationActive     = false; // Tracks if automation wants relays ON
bool    queueActive          = false; // Tracks if queue wants relays ON
bool    hybridRelayStates[4] = {false, false, false, false};

// ==================== QUEUE CONFIGURATION ====================
#define MAX_QUEUE_STEPS 20

// ==================== STATUS PUBLISHING ====================
#define STATUS_PUBLISH_INTERVAL 10000

// ==================== BLE PROVISIONING ====================
#define SERVICE_NAME ("Shunya " + String(WiFi.macAddress())).c_str()
#define POP_PIN "abcd1234"

// ==================== STRUCTS ====================
typedef struct {
  uint8_t  relayId;
  bool     state;
  uint8_t  mode;
  char     timestamp[32];
  float    nodeTemps[4];
  float    nodeHums[4];
  uint8_t  triggerSource;   // 0=Manual, 1=Automation, 2=Queue, 3=Hybrid
} StatusQueueEntry;

typedef struct {
  uint8_t  msgType;
  uint8_t  nodeId;
  float    temperature;
  float    humidity;
  uint32_t timestamp;
} SensorMessage;

typedef struct {
  uint8_t       nodeId;
  uint8_t       macAddress[6];
  float         lastTemperature;
  float         lastHumidity;
  unsigned long lastSeen;
  bool          active;
} NodeInfo;

typedef struct {
  uint8_t       nodeId;
  uint8_t       relayId;
  float         tempMin;
  float         tempMax;
  float         humMin;
  float         humMax;
  bool          enabled;
  bool          lastState;
  bool          useTempControl;
  bool          useHumControl;
  bool          logicOR;
  unsigned long lastStateChange;
} AutomationRule;

typedef struct {
  uint8_t  relayMask;   // Bitmask: bit0=relay1, bit1=relay2, bit2=relay3, bit3=relay4
  uint32_t duration;
} QueueStep;

typedef struct {
  QueueStep steps[MAX_QUEUE_STEPS];
  uint8_t   stepCount;
  bool      loop;
  bool      autoStart;
} QueueConfig;

// ==================== FREERTOS QUEUE ITEM STRUCTS ====================
typedef struct {
  uint8_t       mac[6];
  SensorMessage msg;
} SensorQueueItem;

typedef struct {
  uint8_t buttonId;
  uint8_t requestedState;
} ControlRequest;

typedef struct {
  char topic[128];
  char payload[3072];
  bool retain;
} MqttPublishItem;

typedef struct {
  uint8_t relayId;      // 0-3 for single relay, 0xFF for all
  bool    state;
  uint8_t triggerSource;
} RelayCommand;

// ==================== FREERTOS HANDLES ====================
// Mutexes
SemaphoreHandle_t nodesMutex    = NULL;
SemaphoreHandle_t relayMutex    = NULL;
SemaphoreHandle_t mqttMutex     = NULL;
SemaphoreHandle_t spiffsMutex   = NULL;
SemaphoreHandle_t eepromMutex   = NULL;
SemaphoreHandle_t serial2Mutex  = NULL;
SemaphoreHandle_t stateMutex    = NULL;

// Binary Semaphores
SemaphoreHandle_t otaTriggerSemaphore = NULL;

// FreeRTOS Queues
QueueHandle_t sensorQueue      = NULL;  // espNowRecv -> mqttTask
QueueHandle_t controlQueue     = NULL;  // serialTask -> relayTask
QueueHandle_t mqttPublishQueue = NULL;  // any task   -> mqttTask
QueueHandle_t relayQueue       = NULL;  // modeTask   -> relayTask

// Task Handles
TaskHandle_t espNowTaskHandle  = NULL;
TaskHandle_t serialTaskHandle  = NULL;
TaskHandle_t wifiTaskHandle    = NULL;
TaskHandle_t mqttTaskHandle    = NULL;
TaskHandle_t modeTaskHandle    = NULL;
TaskHandle_t relayTaskHandle   = NULL;
TaskHandle_t otaTaskHandle     = NULL;

// ==================== GLOBAL VARIABLES ====================
WiFiClient   espClient;
PubSubClient mqttClient(espClient);

NodeInfo nodes[MAX_NODES];
uint8_t  nodeCount            = 0;
bool     pairingMode          = false;
unsigned long pairingModeStartTime = 0;
unsigned long buttonPressStartTime = 0;
bool     buttonPressed        = false;

bool    relayStates[4]        = {false, false, false, false};
uint8_t relayPins[4]          = {RELAY1_PIN, RELAY2_PIN, RELAY3_PIN, RELAY4_PIN};

uint8_t operationMode         = MODE_MANUAL;

AutomationRule autoRules[MAX_AUTO_RULES];
QueueConfig    queueConfig;

uint8_t       currentQueueStep   = 0;
unsigned long queueStepStartTime = 0;
bool          queueRunning       = false;
bool          queuePaused        = false;

unsigned long lastMqttReconnect  = 0;
unsigned long lastWiFiCheck      = 0;
unsigned long lastStatusPublish  = 0;
unsigned long lastOTACheck       = 0;
unsigned long lastFlagPost       = 0;

String deviceMAC          = "";
String mqtt_client_id     = "";
String mqtt_command_topic = "";
String mqtt_status_topic  = "";

bool otaInProgress = false;

// ==================== FUNCTION PROTOTYPES ====================
void reconnectMQTT();
void mqttCallback(char* topic, byte* payload, unsigned int length);
void loadNodesFromEEPROM();
void saveNodesToEEPROM();
void loadConfigFromEEPROM();
void saveConfigToEEPROM();
void checkButtonPress();
void enablePairingMode();
void disablePairingMode();
void resetWiFiCredentials();
void resetPairedNodes();
void handlePairingRequest(const uint8_t *mac_addr, const SensorMessage *msg);
void handleSensorData(const uint8_t *mac_addr, const SensorMessage *msg);
void publishSensorData(uint8_t nodeId, float temperature, float humidity, uint32_t nodeUptime);
void publishStatus();
void setRelay(uint8_t relayId, bool state);
void setAllRelays(bool state);
int8_t findNodeByMAC(const uint8_t *mac);
int8_t getNextAvailableNodeId();
void onDataReceived(const uint8_t *mac_addr, const uint8_t *data, int len);
void printNodeInfo();
void SysProvEvent(arduino_event_t *sys_event);
void handleModeCommand(JsonDocument& doc);
void handleManualCommand(JsonDocument& doc);
void handleAutomationConfig(JsonDocument& doc);
void handleQueueConfig(JsonDocument& doc);
void handleQueueControl(JsonDocument& doc);
void handleHybridConfig(JsonDocument& doc);
void runManualMode();
void runAutomationMode();
void runQueueMode();
void initializeAutomationRules();
void initializeQueueConfig();
void transitionToMode(uint8_t newMode, bool graceful);
void checkForOTAUpdate();
bool checkNewVersion(String &newVersion);
void performOTAUpdate();
void handleOTACommand(JsonDocument& doc);
void initSPIFFS();
void logRelayEvent(uint8_t relayId, bool state, uint8_t triggerSource);
void sendEventLogs();
void clearEventLogs();
uint32_t getEventLogCount();
void handleEventLogCommand(JsonDocument& doc);
void saveManualModeConfig();
void loadManualModeConfig();
void saveAutomationConfig();
void loadAutomationConfig();
void saveQueueConfig();
void loadQueueConfig();
void saveHybridConfig();
void loadHybridConfig();
void printCurrentConfig();
uint8_t calculateChecksum(uint8_t *data, uint8_t length);
void sendFlags(uint8_t f1, uint8_t f2, uint8_t f3, uint8_t f4, uint8_t f5);
void sendNode(uint8_t id, float val1, float val2);
void processSerialFromPico();
void processControlRequest(uint8_t buttonId, uint8_t requestedState);
void syncTimeWithNTP();
String getCurrentTimestamp();
void factoryReset();
void markFirmwareValid();



void publishStatus() {
  if (!mqttClient.connected()) return;
  
  JsonDocument doc;
  
  // Gateway info
  doc["mode"] = operationMode;
  doc["mode_name"] = (operationMode == MODE_MANUAL) ? "manual" : 
                     (operationMode == MODE_AUTOMATION) ? "automation" : 
                     (operationMode == MODE_QUEUE) ? "queue" : "hybrid";
  
  doc["timestamp"]  = getCurrentTimestamp();
  doc["uptime_ms"]  = millis();
  
  // WiFi info
  doc["wifi_connected"] = (WiFi.status() == WL_CONNECTED);
  doc["wifi_rssi"]      = WiFi.RSSI();
  doc["wifi_channel"]   = WiFi.channel();
  if (WiFi.status() == WL_CONNECTED) {
    doc["wifi_ssid"]   = WiFi.SSID();
    doc["ip_address"]  = WiFi.localIP().toString();
  }
  
  // MQTT info
  doc["mqtt_connected"] = mqttClient.connected();
  
  // Pairing info
  doc["pairing_mode"] = pairingMode;
  doc["paired_nodes"] = nodeCount;
  
  // Relay states
  JsonArray relays = doc["relays"].to<JsonArray>();
  for (int i = 0; i < 4; i++) {
    relays.add(relayStates[i]);
  }
  
  // Node information
  JsonArray nodesArray = doc["nodes"].to<JsonArray>();
  for (int i = 0; i < nodeCount; i++) {
    JsonObject node = nodesArray.add<JsonObject>();
    node["id"]           = nodes[i].nodeId;
    node["active"]       = nodes[i].active;
    node["temperature"]  = nodes[i].lastTemperature;
    node["humidity"]     = nodes[i].lastHumidity;
    node["last_seen_ms"] = millis() - nodes[i].lastSeen;
    
    char macStr[18];
    snprintf(macStr, sizeof(macStr), "%02X:%02X:%02X:%02X:%02X:%02X",
             nodes[i].macAddress[0], nodes[i].macAddress[1], nodes[i].macAddress[2],
             nodes[i].macAddress[3], nodes[i].macAddress[4], nodes[i].macAddress[5]);
    node["mac"] = macStr;
  }
  
  // Queue status (if in queue mode or hybrid mode)
  if (operationMode == MODE_QUEUE || operationMode == MODE_HYBRID) {
    JsonObject queue = doc["queue"].to<JsonObject>();
    queue["running"]      = queueRunning;
    queue["paused"]       = queuePaused;
    queue["loop_enabled"] = queueConfig.loop;
    queue["auto_start"]   = queueConfig.autoStart;
    queue["total_steps"]  = queueConfig.stepCount;
    queue["current_step"] = queueRunning ? (int)currentQueueStep + 1 : 0;

    // Current step runtime info
    if (queueRunning && !queuePaused && queueConfig.stepCount > 0) {
      unsigned long elapsed = (millis() - queueStepStartTime) / 1000;
      QueueStep& cs = queueConfig.steps[currentQueueStep];
      queue["step_elapsed_sec"]   = elapsed;
      queue["step_remaining_sec"] = (cs.duration > elapsed) ? (cs.duration - elapsed) : 0;
      queue["current_relay_mask"] = cs.relayMask;   // was cs.relayId
      queue["current_duration"]   = cs.duration;
    }

    // All configured queue steps
    JsonArray stepsArr = queue["steps"].to<JsonArray>();
    for (int i = 0; i < queueConfig.stepCount; i++) {
      JsonObject step = stepsArr.add<JsonObject>();
      step["step"]       = i + 1;
      step["relay_mask"] = queueConfig.steps[i].relayMask;   // was relay_id / relayId
      step["duration"]   = queueConfig.steps[i].duration;
      step["type"]       = (queueConfig.steps[i].relayMask == 0) ? "delay" : "relay";
      step["active"]     = (queueRunning && !queuePaused && (int)currentQueueStep == i);
    }
  }
  
  // Automation status (if in automation mode or hybrid mode)
  if (operationMode == MODE_AUTOMATION || operationMode == MODE_HYBRID) {
    int enabledCount = 0;
    JsonArray rules = doc["automation_rules"].to<JsonArray>();
    for (int i = 0; i < MAX_AUTO_RULES; i++) {
      if (autoRules[i].enabled) {
        enabledCount++;
        JsonObject rule = rules.add<JsonObject>();
        rule["rule_index"] = i + 1;
        rule["node_id"]    = autoRules[i].nodeId;
        rule["relay_id"]   = autoRules[i].relayId;
        rule["use_temp"]   = autoRules[i].useTempControl;
        rule["use_hum"]    = autoRules[i].useHumControl;
        rule["logic"]      = autoRules[i].logicOR ? "OR" : "AND";
        rule["last_state"] = autoRules[i].lastState ? "ON" : "OFF";

        if (autoRules[i].useTempControl) {
          JsonObject temp = rule["temp"].to<JsonObject>();
          temp["min"] = autoRules[i].tempMin;
          temp["max"] = autoRules[i].tempMax;
        }
        if (autoRules[i].useHumControl) {
          JsonObject hum = rule["humidity"].to<JsonObject>();
          hum["min"] = autoRules[i].humMin;
          hum["max"] = autoRules[i].humMax;
        }
      }
    }
    doc["automation_rule_count"] = enabledCount;
  }
  
  // Hybrid mode specific status
  if (operationMode == MODE_HYBRID) {
    JsonObject hybrid = doc["hybrid"].to<JsonObject>();
    hybrid["logic"]             = hybridLogic ? "OR" : "AND";
    hybrid["automation_active"] = automationActive;
    hybrid["queue_active"]      = queueActive;
  }
  
  // SPIFFS event log info (offline logs saved while MQTT was disconnected)
  {
    JsonObject eventLog = doc["event_log"].to<JsonObject>();
    uint32_t logCount          = getEventLogCount();
    eventLog["pending_count"]  = logCount;
    eventLog["max_entries"]    = EVENT_LOG_MAX_ENTRIES;
    eventLog["spiffs_used"]    = SPIFFS.usedBytes();
    eventLog["spiffs_total"]   = SPIFFS.totalBytes();
    eventLog["log_exists"]     = SPIFFS.exists(EVENT_LOG_FILE);
    eventLog["topic"]          = mqtt_event_log_topic;
  }
  
  // OTA info
  doc["ota_available"]    = ota_available;
  doc["firmware_version"] = CURRENT_VERSION;
  
  char buffer[3072];
  serializeJson(doc, buffer);
  
  mqttClient.publish(mqtt_status_topic.c_str(), buffer, true);
  
  Serial.println("\n=== Status Published ===");
  Serial.println(buffer);
  Serial.println("========================\n");
}

// ==================== RELAY FUNCTIONS ====================

void setRelay(uint8_t relayId, bool state) {
  if (relayId >= 4) return;
  
  relayStates[relayId] = state;
  digitalWrite(relayPins[relayId], state ? HIGH : LOW);
  
  Serial.printf("Relay %d -> %s\n", relayId + 1, state ? "ON" : "OFF");
  
  // Determine trigger source based on current mode
  uint8_t triggerSource = 0;
  switch (operationMode) {
    case MODE_MANUAL:     triggerSource = 0; break;
    case MODE_AUTOMATION: triggerSource = 1; break;
    case MODE_QUEUE:      triggerSource = 2; break;
    case MODE_HYBRID:     triggerSource = 3; break;
    default:              triggerSource = 0; break;
  }
  
  // Update control states for Pico display
  control_states[relayId] = state ? 1 : 0;
  
  // Log the relay event to SPIFFS (only when MQTT is disconnected)
  logRelayEvent(relayId, state, triggerSource);
}

void setAllRelays(bool state) {
  for (int i = 0; i < 4; i++) {
    setRelay(i, state);
  }
}

// ==================== UTILITY FUNCTIONS ====================

int8_t findNodeByMAC(const uint8_t *mac) {
  for (int i = 0; i < nodeCount; i++) {
    if (memcmp(nodes[i].macAddress, mac, 6) == 0) {
      return i;
    }
  }
  return -1;
}

int8_t getNextAvailableNodeId() {
  bool usedIds[MAX_NODES + 1] = {false};
  
  for (int i = 0; i < nodeCount; i++) {
    if (nodes[i].nodeId >= 1 && nodes[i].nodeId <= MAX_NODES) {
      usedIds[nodes[i].nodeId] = true;
    }
  }
  
  for (int id = 1; id <= MAX_NODES; id++) {
    if (!usedIds[id]) {
      return id;
    }
  }
  
  return -1;
}

void onDataReceived(const uint8_t *mac_addr, const uint8_t *data, int len) {
  if (len != sizeof(SensorMessage)) {
    Serial.printf("Received unexpected data length: %d (expected %d)\n", 
                  len, sizeof(SensorMessage));
    return;
  }
  
  SensorMessage *msg = (SensorMessage *)data;
  
  Serial.printf("\n[ESP-NOW] Received from %02X:%02X:%02X:%02X:%02X:%02X\n",
                mac_addr[0], mac_addr[1], mac_addr[2],
                mac_addr[3], mac_addr[4], mac_addr[5]);
  Serial.printf("  Type: %d, NodeID: %d, Temp: %.1f, Hum: %.1f\n",
                msg->msgType, msg->nodeId, msg->temperature, msg->humidity);
  
  switch (msg->msgType) {
    case MSG_TYPE_PAIR_REQ:
      handlePairingRequest(mac_addr, msg);
      break;
    case MSG_TYPE_DATA:
      handleSensorData(mac_addr, msg);
      break;
    default:
      Serial.printf("Unknown message type: %d\n", msg->msgType);
      break;
  }
}

void printNodeInfo() {
  Serial.println("\n=== Paired Nodes ===");
  Serial.printf("Total nodes: %d/%d\n", nodeCount, MAX_NODES);
  
  for (int i = 0; i < nodeCount; i++) {
    Serial.printf("Node %d: MAC=%02X:%02X:%02X:%02X:%02X:%02X, "
                  "Temp=%.1f°C, Hum=%.1f%%, Active=%s\n",
                  nodes[i].nodeId,
                  nodes[i].macAddress[0], nodes[i].macAddress[1],
                  nodes[i].macAddress[2], nodes[i].macAddress[3],
                  nodes[i].macAddress[4], nodes[i].macAddress[5],
                  nodes[i].lastTemperature,
                  nodes[i].lastHumidity,
                  nodes[i].active ? "Yes" : "No");
  }
  Serial.println("===================\n");
}

void printCurrentConfig() {
  Serial.println("\n=== Current Configuration ===");
  Serial.printf("Operation Mode: %d (%s)\n", operationMode,
                operationMode == MODE_MANUAL     ? "Manual"     :
                operationMode == MODE_AUTOMATION ? "Automation" :
                operationMode == MODE_QUEUE      ? "Queue"      : "Hybrid");
  
  Serial.println("Relay States:");
  for (int i = 0; i < 4; i++) {
    Serial.printf("  Relay %d: %s\n", i + 1, relayStates[i] ? "ON" : "OFF");
  }
  
  if (operationMode == MODE_AUTOMATION || operationMode == MODE_HYBRID) {
    Serial.println("Automation Rules:");
    int activeCount = 0;
    for (int i = 0; i < MAX_AUTO_RULES; i++) {
      if (!autoRules[i].enabled) continue;
      activeCount++;
      Serial.printf("  Rule %d: Node%d -> Relay%d | "
                    "Temp:[%.1f-%.1f] Hum:[%.1f-%.1f] Logic:%s\n",
                    i + 1,
                    autoRules[i].nodeId,
                    autoRules[i].relayId,
                    autoRules[i].tempMin, autoRules[i].tempMax,
                    autoRules[i].humMin,  autoRules[i].humMax,
                    autoRules[i].logicOR ? "OR" : "AND");
    }
    if (activeCount == 0) {
      Serial.println("  No active automation rules");
    }
  }
  
  
  if (operationMode == MODE_QUEUE || operationMode == MODE_HYBRID) {
    Serial.printf("Queue: %d steps, Loop:%s, AutoStart:%s, Running:%s\n",
                  queueConfig.stepCount,
                  queueConfig.loop      ? "Yes" : "No",
                  queueConfig.autoStart ? "Yes" : "No",
                  queueRunning          ? "Yes" : "No");
    for (int i = 0; i < queueConfig.stepCount; i++) {
      if (queueConfig.steps[i].relayMask == 0) {
        Serial.printf("  Step %d: Delay %d sec\n", i + 1, queueConfig.steps[i].duration);
      } else {
        // Print all relays in this step's bitmask
        Serial.printf("  Step %d: Relays [", i + 1);
        bool first = true;
        for (int r = 0; r < 4; r++) {
          if (queueConfig.steps[i].relayMask & (1 << r)) {
            if (!first) Serial.print(",");
            Serial.print(r + 1);
            first = false;
          }
        }
        Serial.printf("] ON for %d sec\n", queueConfig.steps[i].duration);
      }
    }
  }
  
  if (operationMode == MODE_HYBRID) {
    Serial.printf("Hybrid Logic: %s\n", hybridLogic ? "OR" : "AND");
  }
  
  Serial.println("=============================\n");
}

// ==================== FREERTOS TASK FUNCTIONS ====================

// Task: Handles all incoming ESP-NOW sensor data from the queue
void espNowTask(void *pvParameters) {
  SensorQueueItem item;
  
  for (;;) {
    if (xQueueReceive(sensorQueue, &item, portMAX_DELAY) == pdTRUE) {
      SensorMessage *msg = &item.msg;
      
      if (xSemaphoreTake(nodesMutex, pdMS_TO_TICKS(100)) == pdTRUE) {
        switch (msg->msgType) {
          case MSG_TYPE_PAIR_REQ:
            handlePairingRequest(item.mac, msg);
            break;
          case MSG_TYPE_DATA:
            handleSensorData(item.mac, msg);
            break;
          default:
            Serial.printf("[espNowTask] Unknown msgType: %d\n", msg->msgType);
            break;
        }
        xSemaphoreGive(nodesMutex);
      } else {
        Serial.println("[espNowTask] Could not acquire nodesMutex");
      }
    }
  }
}

// Task: Reads serial data from Pico and enqueues relay control requests
void serialTask(void *pvParameters) {
  static uint8_t rxBuffer[64];
  static int rxCount = 0;
  
  for (;;) {
    if (xSemaphoreTake(serial2Mutex, pdMS_TO_TICKS(10)) == pdTRUE) {
      while (Serial2.available() && rxCount < 64) {
        rxBuffer[rxCount++] = Serial2.read();
      }
      xSemaphoreGive(serial2Mutex);
    }
    
    int i = 0;
    while (i < rxCount) {
      if (rxBuffer[i] != START_BYTE) { i++; continue; }
      if (i + 3 > rxCount) break;
      
      uint8_t cmd    = rxBuffer[i + 1];
      uint8_t length = rxBuffer[i + 2];
      int packetSize = 3 + length + 2;
      
      if (i + packetSize > rxCount) break;
      if (rxBuffer[i + packetSize - 1] != END_BYTE) { i++; continue; }
      
      uint8_t receivedChecksum   = rxBuffer[i + packetSize - 2];
      uint8_t calculatedChecksum = calculateChecksum(&rxBuffer[i + 1], length + 2);
      
      if (receivedChecksum != calculatedChecksum) { i++; continue; }
      
      if (cmd == CONTROL_CMD && length == 2) {
        ControlRequest req;
        req.buttonId       = rxBuffer[i + 3];
        req.requestedState = rxBuffer[i + 4];
        xQueueSend(controlQueue, &req, pdMS_TO_TICKS(10));
      }
      
      i += packetSize;
    }
    
    if (i > 0) {
      memmove(rxBuffer, &rxBuffer[i], rxCount - i);
      rxCount -= i;
    }
    
    vTaskDelay(pdMS_TO_TICKS(10));
  }
}

// Task: Manages WiFi connection, MQTT connection, MQTT loop, and publishes queued messages
void mqttTask(void *pvParameters) {
  MqttPublishItem item;
  
  for (;;) {
    // ---- WiFi watchdog ----
    if (WiFi.status() != WL_CONNECTED) {
      if (xSemaphoreTake(stateMutex, pdMS_TO_TICKS(50)) == pdTRUE) {
        wifi_flag = 1;
        mqtt_flag = 0;
        xSemaphoreGive(stateMutex);
      }
      WiFi.reconnect();
      vTaskDelay(pdMS_TO_TICKS(5000));
      continue;
    }
    
    // ---- NTP sync ----
    unsigned long now = millis();
    if (!timeSync || (now - lastNTPSync >= NTP_SYNC_INTERVAL)) {
      syncTimeWithNTP();
    }
    
    // ---- MQTT reconnect ----
    if (xSemaphoreTake(mqttMutex, pdMS_TO_TICKS(100)) == pdTRUE) {
      if (!mqttClient.connected()) {
        mqtt_flag = 0;
        bool connected = false;
        if (strlen(mqtt_user) > 0) {
          connected = mqttClient.connect(
            mqtt_client_id.c_str(), mqtt_user, mqtt_password);
        } else {
          connected = mqttClient.connect(mqtt_client_id.c_str());
        }
        
        if (connected) {
          mqtt_flag = 1;
          Serial.println("[mqttTask] MQTT connected");
          mqttClient.subscribe(mqtt_command_topic.c_str());
          
          // Send any pending offline event logs
          if (getEventLogCount() > 0) {
            Serial.println("[mqttTask] MQTT reconnected - sending offline event logs");
            sendEventLogs();
          }
          
          publishStatus();
        } else {
          Serial.printf("[mqttTask] MQTT connect failed, rc=%d\n", mqttClient.state());
          xSemaphoreGive(mqttMutex);
          vTaskDelay(pdMS_TO_TICKS(5000));
          continue;
        }
      }
      
      // ---- MQTT loop (process incoming messages) ----
      mqttClient.loop();
      xSemaphoreGive(mqttMutex);
    }
    
    // ---- Drain publish queue ----
    while (xQueueReceive(mqttPublishQueue, &item, 0) == pdTRUE) {
      if (xSemaphoreTake(mqttMutex, pdMS_TO_TICKS(100)) == pdTRUE) {
        if (mqttClient.connected()) {
          mqttClient.publish(item.topic, item.payload, item.retain);
        }
        xSemaphoreGive(mqttMutex);
      }
    }
    
    // ---- Periodic status publish ----
    static unsigned long lastStatus = 0;
    if (millis() - lastStatus >= STATUS_PUBLISH_INTERVAL) {
      if (xSemaphoreTake(mqttMutex, pdMS_TO_TICKS(100)) == pdTRUE) {
        if (mqttClient.connected()) publishStatus();
        xSemaphoreGive(mqttMutex);
      }
      lastStatus = millis();
    }
    
    vTaskDelay(pdMS_TO_TICKS(20));
  }
}

// Task: Processes ControlRequests from serialTask and drives relay changes
void relayTask(void *pvParameters) {
  ControlRequest req;
  RelayCommand   cmd;
  
  for (;;) {
    // Process serial control requests from Pico
    while (xQueueReceive(controlQueue, &req, 0) == pdTRUE) {
      if (xSemaphoreTake(relayMutex, pdMS_TO_TICKS(100)) == pdTRUE) {
        processControlRequest(req.buttonId, req.requestedState);
        xSemaphoreGive(relayMutex);
      }
    }
    
    // Process relay commands from mode task
    while (xQueueReceive(relayQueue, &cmd, 0) == pdTRUE) {
      if (xSemaphoreTake(relayMutex, pdMS_TO_TICKS(100)) == pdTRUE) {
        if (cmd.relayId == 0xFF) {
          setAllRelays(cmd.state);
        } else {
          setRelay(cmd.relayId, cmd.state);
        }
        xSemaphoreGive(relayMutex);
      }
    }
    
    vTaskDelay(pdMS_TO_TICKS(10));
  }
}

// Task: Runs the active operation mode logic (automation / queue / hybrid)
void modeTask(void *pvParameters) {
  for (;;) {
    uint8_t currentMode;
    if (xSemaphoreTake(stateMutex, pdMS_TO_TICKS(50)) == pdTRUE) {
      currentMode = operationMode;
      xSemaphoreGive(stateMutex);
    } else {
      vTaskDelay(pdMS_TO_TICKS(50));
      continue;
    }
    
    switch (currentMode) {
      case MODE_MANUAL:
        runManualMode();
        break;
      case MODE_AUTOMATION:
        runAutomationMode();
        break;
      case MODE_QUEUE:
        runQueueMode();
        break;
      case MODE_HYBRID:
        runHybridMode();
        break;
    }
    
    // Periodic flag post to Pico
    static unsigned long lastFlagTime = 0;
    if (millis() - lastFlagTime >= 3000) {
      if (xSemaphoreTake(serial2Mutex, pdMS_TO_TICKS(50)) == pdTRUE) {
        sendFlags(pair_mode, wifi_flag, mqtt_flag, ota_available, nodeCount);
        xSemaphoreGive(serial2Mutex);
      }
      lastFlagTime = millis();
    }
    
    // Pairing mode timeout
    if (pairingMode) {
      if (millis() - pairingModeStartTime >= PAIRING_MODE_DURATION) {
        disablePairingMode();
      }
    }
    
    // Button press check
    checkButtonPress();
    
    vTaskDelay(pdMS_TO_TICKS(50));
  }
}

// Task: Checks for OTA updates periodically, performs update when semaphore given
void otaTask(void *pvParameters) {
  // Initial OTA check on boot
  if (WiFi.status() == WL_CONNECTED) {
    vTaskDelay(pdMS_TO_TICKS(5000));  // Wait 5s for system to stabilise
    checkForOTAUpdate();
    lastOTACheck = millis();
  }
  
  for (;;) {
    // Wait for either a trigger semaphore or periodic interval
    if (xSemaphoreTake(otaTriggerSemaphore, pdMS_TO_TICKS(10000)) == pdTRUE) {
      // Triggered by MQTT command
      Serial.println("[otaTask] OTA update triggered via MQTT");
      if (WiFi.status() == WL_CONNECTED) {
        performOTAUpdate();
      }
    }
    
    // Periodic check
    if (millis() - lastOTACheck >= OTA_CHECK_INTERVAL) {
      if (WiFi.status() == WL_CONNECTED) {
        Serial.println("[otaTask] Periodic OTA check...");
        checkForOTAUpdate();
        lastOTACheck = millis();
      }
    }
    
    vTaskDelay(pdMS_TO_TICKS(1000));
  }
}

// ==================== ESP-NOW RECEIVE CALLBACK ====================
// Runs in WiFi task context — must be ISR-safe, so push to queue only


// ==================== SETUP ====================
void setup() {
  Serial2.begin(115200, SERIAL_8N1, 44, 43);  // Flags and data port
  Serial.begin(115200);                         // Debug port
  delay(1000);
  
  Serial.println("\n=== ESP-B Gateway Starting (FreeRTOS) ===");
  Serial.print("Firmware Version: ");
  Serial.println(CURRENT_VERSION);
  Serial.printf("Running on core: %d\n", xPortGetCoreID());
  
  // ---- Hardware init ----
  pinMode(BOOT_BUTTON_PIN, INPUT_PULLUP);
  for (int i = 0; i < 4; i++) {
    pinMode(relayPins[i], OUTPUT);
    digitalWrite(relayPins[i], LOW);
  }
  
  // ---- MAC / MQTT topics ----
  WiFi.mode(WIFI_STA);
  deviceMAC = WiFi.macAddress();
  deviceMAC.replace(":", "");
  mqtt_client_id        = deviceMAC;
  mqtt_command_topic    = deviceMAC + "/command";
  mqtt_status_topic     = deviceMAC + "/status";
  mqtt_event_log_topic  = deviceMAC + "/event_log";
  
  Serial.print("MAC: ");         Serial.println(WiFi.macAddress());
  Serial.print("Command Topic: "); Serial.println(mqtt_command_topic);
  Serial.print("Status Topic: ");  Serial.println(mqtt_status_topic);
  
  // ---- Mark firmware valid (OTA rollback guard) ----
  
  // ---- EEPROM ----
  EEPROM.begin(EEPROM_SIZE);
  loadNodesFromEEPROM();
  initializeAutomationRules();
  initializeQueueConfig();
  loadConfigFromEEPROM();
  
  // ---- SPIFFS ----
  initSPIFFS();
  
  // ---- ESP-NOW ----
  if (esp_now_init() != ESP_OK) {
    Serial.println("Error initializing ESP-NOW. Restarting...");
    ESP.restart();
  }
  Serial.println("ESP-NOW initialized");
  esp_now_register_recv_cb(onDataReceived);
  
  // ---- WiFi ----
  setupWiFi();
  esp_wifi_set_channel(WIFI_CHANNEL, WIFI_SECOND_CHAN_NONE);
  if (WiFi.status() == WL_CONNECTED) {
    wifi_flag = 2;
    syncTimeWithNTP();
    Serial.printf("WiFi Channel: %d\n", WiFi.channel());
  }
  
  // ---- MQTT client config ----
  mqttClient.setServer(mqtt_server, mqtt_port);
  mqttClient.setCallback(mqttCallback);
  mqttClient.setKeepAlive(60);
  mqttClient.setSocketTimeout(30);
  mqttClient.setBufferSize(4096);
  
  // ---- Apply loaded mode config ----
  if (operationMode == MODE_MANUAL) {
    Serial.println("Manual mode: applying saved relay states");
    // Already applied inside loadManualModeConfig()
    
  } else if (operationMode == MODE_AUTOMATION) {
    Serial.println("Automation mode: all relays OFF initially");
    setAllRelays(false);
    
  } 
   else if (operationMode == MODE_QUEUE &&
             queueConfig.stepCount > 0 &&
             queueConfig.autoStart) {
    Serial.println("Queue mode: auto-starting queue");
    setAllRelays(false);
    delay(100);
    queueRunning       = true;
    queuePaused        = false;
    currentQueueStep   = 0;
    queueStepStartTime = millis();

    QueueStep& firstStep = queueConfig.steps[0];
    if (firstStep.relayMask != 0) {
      for (int i = 0; i < 4; i++) {
        if (firstStep.relayMask & (1 << i)) {
          setRelay(i, true);
          Serial.printf("Queue auto-started: Step 0 Relay %d ON for %d sec\n",
                        i + 1, firstStep.duration);
        }
      }
    } else {
      Serial.printf("Queue auto-started: Step 0 Delay for %d sec\n", firstStep.duration);

    }
  } else if (operationMode == MODE_QUEUE && queueConfig.stepCount > 0) {
    Serial.println("Queue loaded but auto-start disabled. "
                   "Send {\"queue_control\":\"restart\"} to start.");
  }
  
  // ---- Control states init ----
  control_states[0] = relayStates[0] ? 1 : 0;
  control_states[1] = relayStates[1] ? 1 : 0;
  control_states[2] = relayStates[2] ? 1 : 0;
  control_states[3] = relayStates[3] ? 1 : 0;
  control_states[4] = operationMode;
  control_states[5] = 0;
  control_states[6] = 0;
  
  // ---- Create FreeRTOS primitives ----
  nodesMutex          = xSemaphoreCreateMutex();
  relayMutex          = xSemaphoreCreateMutex();
  mqttMutex           = xSemaphoreCreateMutex();
  spiffsMutex         = xSemaphoreCreateMutex();
  eepromMutex         = xSemaphoreCreateMutex();
  serial2Mutex        = xSemaphoreCreateMutex();
  stateMutex          = xSemaphoreCreateMutex();
  otaTriggerSemaphore = xSemaphoreCreateBinary();
  
  sensorQueue      = xQueueCreate(20,  sizeof(SensorQueueItem));
  controlQueue     = xQueueCreate(10,  sizeof(ControlRequest));
  mqttPublishQueue = xQueueCreate(30,  sizeof(MqttPublishItem));
  relayQueue       = xQueueCreate(10,  sizeof(RelayCommand));
  
  // Verify all primitives created successfully
  if (!nodesMutex || !relayMutex || !mqttMutex || !spiffsMutex ||
      !eepromMutex || !serial2Mutex || !stateMutex ||
      !otaTriggerSemaphore || !sensorQueue || !controlQueue ||
      !mqttPublishQueue || !relayQueue) {
    Serial.println("FATAL: FreeRTOS primitive creation failed! Restarting...");
    ESP.restart();
  }
  
  // ---- Create FreeRTOS tasks ----
  // Core 0: Network tasks (WiFi, MQTT, OTA)
  // Core 1: Real-time tasks (serial, relay, mode logic)
  
  xTaskCreatePinnedToCore(
    mqttTask,           // Task function
    "mqttTask",         // Name
    12288,               // Stack size (bytes)
    NULL,               // Parameters
    3,                  // Priority
    &mqttTaskHandle,    // Handle
    0                   // Core 0
  );
  
  xTaskCreatePinnedToCore(
    otaTask,
    "otaTask",
    8192,
    NULL,
    1,
    &otaTaskHandle,
    0                   // Core 0
  );
  
  xTaskCreatePinnedToCore(
    espNowTask,
    "espNowTask",
    8192,
    NULL,
    4,                  // Highest priority — sensor data must not be dropped
    &espNowTaskHandle,
    1                   // Core 1
  );
  
  xTaskCreatePinnedToCore(
    serialTask,
    "serialTask",
    4096,
    NULL,
    3,
    &serialTaskHandle,
    1                   // Core 1
  );
  
  xTaskCreatePinnedToCore(
    relayTask,
    "relayTask",
    4096,
    NULL,
    4,                  // Same priority as espNowTask — relay changes are time-sensitive
    &relayTaskHandle,
    1                   // Core 1
  );
  
  xTaskCreatePinnedToCore(
    modeTask,
    "modeTask",
    6144,
    NULL,
    2,
    &modeTaskHandle,
    1                   // Core 1
  );
  
  Serial.println("\n=== All FreeRTOS Tasks Started ===");
  Serial.printf("Operation Mode: %d (0=Manual,1=Automation,2=Queue,3=Hybrid)\n",
                operationMode);
  printNodeInfo();
  printCurrentConfig();
  Serial.println("\nButton Functions:");
  Serial.println("  1 sec  : Enable pairing mode");
  Serial.println("  5 sec  : Reset WiFi credentials");
  Serial.println("  10 sec : Reset paired nodes");
  Serial.println("  20 sec : Factory reset");
  Serial.println("\nMQTT Command Examples:");
  Serial.println("  Mode    : {\"mode\": 0}");
  Serial.println("  Manual  : {\"relay1\": 1, \"relay2\": 0}");
  Serial.println("  All ON  : {\"all\": 1}");
  Serial.println("  OTA     : {\"ota_update\": true}");
  Serial.println("  OTA chk : {\"ota_check\": true}");
  Serial.println("=================================\n");
   markFirmwareValid();
}

// ==================== LOOP ====================
// With FreeRTOS all work is done in tasks.
// loop() runs as the idle task on Core 1 — keep it empty or minimal.
void loop() {
  vTaskDelay(pdMS_TO_TICKS(1000));
}

// ==================== OTA FUNCTIONS ====================

void checkForOTAUpdate() {
  if (WiFi.status() != WL_CONNECTED) {
    Serial.println("WiFi not connected. Cannot check for updates.");
    return;
  }

  String newVersion;
  if (checkNewVersion(newVersion)) {
    ota_available = 1;
    Serial.println("\n=== NEW FIRMWARE AVAILABLE ===");
    Serial.print("Current Version: ");
    Serial.println(CURRENT_VERSION);
    Serial.print("New Version: ");
    Serial.println(newVersion);
    Serial.println("Send MQTT command: {\"ota_update\": true}");
    Serial.println("==============================\n");

    if (mqttClient.connected()) {
      JsonDocument doc;
      doc["ota_available"]   = true;
      doc["current_version"] = CURRENT_VERSION;
      doc["new_version"]     = newVersion;
      char buffer[256];
      serializeJson(doc, buffer);
      mqttClient.publish((deviceMAC + "/ota/status").c_str(), buffer, true);
    }
  } else {
    ota_available = 0;
    Serial.println("Firmware is up to date.");
  }
}

bool checkNewVersion(String &newVersion) {
  HTTPClient http;

  Serial.print("Checking version at: ");
  Serial.println(VERSION_URL);

  secureClient.setInsecure();
  http.begin(secureClient, VERSION_URL);
  http.setTimeout(10000);
  int httpCode = http.GET();

  if (httpCode == HTTP_CODE_OK) {
    newVersion = http.getString();
    newVersion.trim();

    Serial.print("Server version: ");
    Serial.println(newVersion);
    Serial.print("Current version: ");
    Serial.println(CURRENT_VERSION);

    http.end();

    if (newVersion != CURRENT_VERSION && newVersion.length() > 0) {
      return true;
    }
  } else {
    Serial.print("HTTP GET failed, error: ");
    Serial.println(http.errorToString(httpCode));
    http.end();
  }

  return false;
}

void performOTAUpdate() {
  if (WiFi.status() != WL_CONNECTED) {
    Serial.println("WiFi not connected. Cannot perform OTA update.");
    return;
  }

  otaInProgress = true;

  Serial.println("Turning off all relays for safety...");
  setAllRelays(false);

  if (queueRunning) {
    queueRunning = false;
    queuePaused  = false;
  }

  Serial.println("\n=== Starting OTA Update with Rollback Support ===");
  Serial.print("Downloading firmware from: ");
  Serial.println(OTA_URL);

  HTTPClient http;
  secureClient.setInsecure();
  http.begin(secureClient, OTA_URL);
  http.setTimeout(30000);

  int httpCode = http.GET();

  if (httpCode != HTTP_CODE_OK) {
    Serial.print("HTTP GET failed, error: ");
    Serial.println(http.errorToString(httpCode));
    http.end();
    otaInProgress = false;
    return;
  }

  int contentLength = http.getSize();
  Serial.printf("Firmware size: %d bytes\n", contentLength);

  const esp_partition_t *update_partition = esp_ota_get_next_update_partition(NULL);
  if (update_partition == NULL) {
    Serial.println("No OTA partition found!");
    http.end();
    otaInProgress = false;
    return;
  }

  Serial.printf("Writing to partition: %s at offset 0x%x\n",
                update_partition->label, update_partition->address);

  esp_ota_handle_t ota_handle;
  esp_err_t err = esp_ota_begin(update_partition, contentLength, &ota_handle);
  if (err != ESP_OK) {
    Serial.printf("esp_ota_begin failed: %s\n", esp_err_to_name(err));
    http.end();
    otaInProgress = false;
    return;
  }

  WiFiClient *stream    = http.getStreamPtr();
  size_t      written   = 0;
  uint8_t     buff[512] = {0};
  int         lastPercent = 0;

  while (http.connected() && written < (size_t)contentLength) {
    size_t available = stream->available();
    if (available) {
      size_t toRead    = min(available, sizeof(buff));
      int    bytesRead = stream->readBytes(buff, toRead);

      err = esp_ota_write(ota_handle, buff, bytesRead);
      if (err != ESP_OK) {
        Serial.printf("esp_ota_write failed: %s\n", esp_err_to_name(err));
        esp_ota_abort(ota_handle);
        http.end();
        otaInProgress = false;
        return;
      }

      written += bytesRead;

      int percent = (written * 100) / contentLength;
      if (percent != lastPercent && percent % 10 == 0) {
        Serial.printf("Progress: %d%%\n", percent);
        lastPercent = percent;
      }
    }
    delay(1);
  }

  http.end();

  if (written != (size_t)contentLength) {
    Serial.printf("Size mismatch: written %d / expected %d\n", written, contentLength);
    esp_ota_abort(ota_handle);
    otaInProgress = false;
    return;
  }

  err = esp_ota_end(ota_handle);
  if (err != ESP_OK) {
    Serial.printf("esp_ota_end failed (corrupt image?): %s\n", esp_err_to_name(err));

    if (mqttClient.connected()) {
      JsonDocument doc;
      doc["ota_status"] = "failed";
      doc["error"]      = esp_err_to_name(err);
      doc["message"]    = "Image validation failed. Rollback safe.";
      char buffer[256];
      serializeJson(doc, buffer);
      mqttClient.publish((deviceMAC + "/ota/status").c_str(), buffer, true);
    }

    otaInProgress = false;
    return;
  }

  err = esp_ota_set_boot_partition(update_partition);
  if (err != ESP_OK) {
    Serial.printf("esp_ota_set_boot_partition failed: %s\n", esp_err_to_name(err));
    otaInProgress = false;
    return;
  }

  Serial.println("OTA successful! Rebooting into new firmware...");

  if (mqttClient.connected()) {
    JsonDocument doc;
    doc["ota_status"] = "success";
    doc["message"]    = "Rebooting. Will rollback if new firmware is invalid.";
    char buffer[256];
    serializeJson(doc, buffer);
    mqttClient.publish((deviceMAC + "/ota/status").c_str(), buffer, true);
    mqttClient.loop();
    delay(1000);
  }

  delay(2000);
  ESP.restart();
}

void markFirmwareValid() {
  esp_ota_img_states_t ota_state;
  const esp_partition_t *running = esp_ota_get_running_partition();

  if (esp_ota_get_state_partition(running, &ota_state) == ESP_OK) {
    if (ota_state == ESP_OTA_IMG_PENDING_VERIFY) {
      Serial.println("=== NEW FIRMWARE BOOTED SUCCESSFULLY ===");
      Serial.println("Marking firmware as valid. Rollback cancelled.");
      esp_ota_mark_app_valid_cancel_rollback();

      if (mqttClient.connected()) {
        JsonDocument doc;
        doc["ota_status"] = "verified";
        doc["message"]    = "New firmware marked as valid. Rollback cancelled.";
        doc["version"]    = CURRENT_VERSION;
        char buffer[256];
        serializeJson(doc, buffer);
        mqttClient.publish((deviceMAC + "/ota/status").c_str(), buffer, true);
      }
    }
  }
}

void handleOTACommand(JsonDocument& doc) {
  if (doc.containsKey("ota_update") && doc["ota_update"] == true) {
    Serial.println("\n=== OTA Update Requested via MQTT ===");

    if (mqttClient.connected()) {
      JsonDocument statusDoc;
      statusDoc["ota_status"] = "starting";
      statusDoc["message"]    = "OTA update initiated...";
      char buffer[256];
      serializeJson(statusDoc, buffer);
      mqttClient.publish((deviceMAC + "/ota/status").c_str(), buffer, true);
      mqttClient.loop();
      delay(500);
    }

    performOTAUpdate();
  }

  if (doc.containsKey("ota_check") && doc["ota_check"] == true) {
    Serial.println("\n=== OTA Version Check Requested ===");
    checkForOTAUpdate();
  }
}

// ==================== END OTA FUNCTIONS ====================

// ==================== WIFI & MQTT FUNCTIONS ====================

void setupWiFi() {
  if (WiFi.begin() == WL_CONNECT_FAILED) {
    Serial.println("No WiFi credentials found. Starting BLE provisioning...");

    esp_now_deinit();
    Serial.println("ESP-NOW deinitialized for BLE provisioning");

    WiFiProv.beginProvision(
      WIFI_PROV_SCHEME_BLE,
      WIFI_PROV_SCHEME_HANDLER_FREE_BTDM,
      WIFI_PROV_SECURITY_1,
      POP_PIN,
      SERVICE_NAME
    );

    Serial.println("\nBLE Provisioning Started");
    Serial.println("Service Name: " + String(SERVICE_NAME));
    Serial.println("POP: " + String(POP_PIN));
    Serial.println("Waiting for provisioning...");

    WiFi.onEvent(SysProvEvent);

  } else {
    Serial.print("Connecting to saved WiFi");

    int attempts = 0;

    while (WiFi.status() != WL_CONNECTED && attempts < 20) {
      delay(500);
      Serial.print(".");
      attempts++;
    }

    if (WiFi.status() == WL_CONNECTED) {
      Serial.println("\nWiFi connected");
      wifi_flag = 2;

    // ======================================================

      Serial.print("IP address: ");
      Serial.println(WiFi.localIP());
    } else {
      Serial.println("\nWiFi connection failed. Starting BLE provisioning...");

      esp_now_deinit();
      Serial.println("ESP-NOW deinitialized for BLE provisioning");

      WiFiProv.beginProvision(
        WIFI_PROV_SCHEME_BLE,
        WIFI_PROV_SCHEME_HANDLER_FREE_BTDM,
        WIFI_PROV_SECURITY_1,
        POP_PIN,
        SERVICE_NAME
      );

      Serial.println("\nBLE Provisioning Started");
      Serial.println("Service Name: " + String(SERVICE_NAME));
      Serial.println("POP: " + String(POP_PIN));

      WiFi.onEvent(SysProvEvent);
    }
  }
}

void SysProvEvent(arduino_event_t *sys_event) {
  switch (sys_event->event_id) {
    case ARDUINO_EVENT_WIFI_STA_GOT_IP:
      Serial.print("\nConnected to WiFi! IP Address: ");
      Serial.println(IPAddress(sys_event->event_info.got_ip.ip_info.ip.addr));
      wifi_flag = 2;
      control_states[6] = 0;

      if (esp_now_init() != ESP_OK) {
        Serial.println("Error re-initializing ESP-NOW after provisioning");
      } else {
        Serial.println("ESP-NOW re-initialized after provisioning");
        esp_now_register_recv_cb(onDataReceived);
        for (int i = 0; i < nodeCount; i++) {
          if (!esp_now_is_peer_exist(nodes[i].macAddress)) {
            esp_now_peer_info_t peerInfo = {};
            memcpy(peerInfo.peer_addr, nodes[i].macAddress, 6);
            peerInfo.channel = WIFI_CHANNEL;
            peerInfo.encrypt = false;
            esp_now_add_peer(&peerInfo);
          }
        }
      }

      delay(1000);
      syncTimeWithNTP();
      break;

    case ARDUINO_EVENT_WIFI_STA_DISCONNECTED:
      Serial.println("\nDisconnected from WiFi");
      wifi_flag = 1;
      break;

    case ARDUINO_EVENT_PROV_START:
      wifi_flag = 0;
      control_states[6] = 1;
      Serial.println("\nProvisioning started");
      break;

    case ARDUINO_EVENT_PROV_CRED_RECV:
      Serial.println("\nReceived WiFi credentials");
      break;

    case ARDUINO_EVENT_PROV_CRED_SUCCESS:
      Serial.println("\nProvisioning successful");
      break;

    case ARDUINO_EVENT_PROV_END:
      Serial.println("\nProvisioning ended");
      break;
  }
}

void reconnectMQTT() {
  if (WiFi.status() != WL_CONNECTED) return;

  Serial.print("Connecting to MQTT...");

  bool connected = false;
  if (strlen(mqtt_user) > 0) {
    connected = mqttClient.connect(mqtt_client_id.c_str(), mqtt_user, mqtt_password);
  } else {
    connected = mqttClient.connect(mqtt_client_id.c_str());
  }

  if (connected) {
    mqtt_flag = 1;
    Serial.println("connected");
    mqttClient.subscribe(mqtt_command_topic.c_str());
    Serial.print("Subscribed to: ");
    Serial.println(mqtt_command_topic);
    publishStatus();
  } else {
    Serial.print("failed, rc=");
    Serial.println(mqttClient.state());
  }
}

void mqttCallback(char* topic, byte* payload, unsigned int length) {
  Serial.print("Message arrived [");
  Serial.print(topic);
  Serial.print("] ");

  JsonDocument doc;
  DeserializationError error = deserializeJson(doc, payload, length);

  if (error) {
    Serial.print("JSON parse failed: ");
    Serial.println(error.c_str());
    return;
  }

  serializeJsonPretty(doc, Serial);
  Serial.println();

  if (doc.containsKey("event_log")) {
    handleEventLogCommand(doc);
    return;
  }

  if (doc.containsKey("ota_update") || doc.containsKey("ota_check")) {
    handleOTACommand(doc);
    return;
  }

  if (doc.containsKey("mode")) {
    handleModeCommand(doc);
    return;
  }

  if (doc.containsKey("queue_control")) {
    handleQueueControl(doc);
    return;
  }

  if (doc.containsKey("hybrid")) {
    handleHybridConfig(doc);
    return;
  }

  switch (operationMode) {
    case MODE_MANUAL:
      handleManualCommand(doc);
      break;
    case MODE_AUTOMATION:
      handleAutomationConfig(doc);
      break;
    case MODE_QUEUE:
      handleQueueConfig(doc);
      break;
    case MODE_HYBRID:
      if (doc.containsKey("automation")) handleAutomationConfig(doc);
      if (doc.containsKey("queue"))      handleQueueConfig(doc);
      break;
  }
}

// ==================== COMMAND HANDLERS ====================

void handleModeCommand(JsonDocument& doc) {
  uint8_t newMode = doc["mode"];

  if (newMode > MODE_HYBRID) {
    Serial.println("Invalid mode");
    return;
  }

  bool graceful = false;
  if (doc.containsKey("transition")) {
    String transition = doc["transition"].as<String>();
    graceful = (transition == "graceful");
  }

  transitionToMode(newMode, graceful);

  if (doc.containsKey("auto_save") && doc["auto_save"]) {
    EEPROM.write(EEPROM_MODE_ADDR, operationMode);
    EEPROM.commit();
    Serial.println("Mode saved to EEPROM");
  }

  publishStatus();
}

void transitionToMode(uint8_t newMode, bool graceful) {
  if (newMode == operationMode) {
    Serial.println("Already in requested mode");
    return;
  }

  Serial.printf("Switching to mode %d (%s transition)\n",
                newMode, graceful ? "graceful" : "immediate");

  if (graceful && operationMode == MODE_QUEUE && queueRunning) {
    Serial.println("Waiting for current queue cycle to complete...");
    queueConfig.loop = false;
    return;
  }

  if (operationMode == MODE_QUEUE || operationMode == MODE_HYBRID) {
    queueRunning = false;
    queuePaused  = false;
  }

  operationMode = newMode;

  if (operationMode != MODE_MANUAL) {
    Serial.println("Turning off all relays for clean state...");
    setAllRelays(false);
    delay(100);
  }

  
  if ((operationMode == MODE_QUEUE || operationMode == MODE_HYBRID) &&
      queueConfig.stepCount > 0) {
    queueRunning          = true;
    queuePaused           = false;
    queueConfig.autoStart = true;
    currentQueueStep      = 0;
    queueStepStartTime    = millis();

    QueueStep& firstStep = queueConfig.steps[0];
    if (firstStep.relayMask != 0) {
      for (int i = 0; i < 4; i++) {
        if (firstStep.relayMask & (1 << i)) {
          if (operationMode == MODE_QUEUE) {
            setRelay(i, true);
          } else {
            queueActive = true;
            hybridRelayStates[i] = true;
          }
          Serial.printf("Queue started - Step 0: Relay %d ON for %d seconds\n",
                        i + 1, firstStep.duration);
        }
      }
    } else {
      Serial.printf("Queue started - Step 0: Delay for %d seconds\n", firstStep.duration);
    }

    saveQueueConfig();
  }

  if (operationMode == MODE_MANUAL) {
    Serial.println("Manual mode active - relay states unchanged");
  }
  if (operationMode == MODE_AUTOMATION) {
    Serial.println("Automation mode active - waiting for sensor data...");
  }
  if (operationMode == MODE_HYBRID) {
    Serial.printf("Hybrid mode active (%s logic) - automation + queue\n",
                  hybridLogic ? "OR" : "AND");
  }

  control_states[4] = newMode;
}

void handleManualCommand(JsonDocument& doc) {
  bool changed = false;

  if (doc.containsKey("all")) {
    bool state = doc["all"];
    setAllRelays(state);
    changed = true;
  }

  for (int i = 0; i < 4; i++) {
    String relayKey = "relay" + String(i + 1);
    if (doc.containsKey(relayKey)) {
      bool state = doc[relayKey];
      setRelay(i, state);
      changed = true;
    }
  }

  if (changed) {
    saveManualModeConfig();
    publishStatus();
  }
}

void handleAutomationConfig(JsonDocument& doc) {
  bool configChanged = false;

  if (doc.containsKey("automation")) {
    JsonObject automation = doc["automation"];

    if (automation.containsKey("clear") && automation["clear"] == true) {
      Serial.println("Clearing all automation rules...");
      initializeAutomationRules();
      saveAutomationConfig();
      publishStatus();
      return;
    }

    if (automation.containsKey("rules")) {
      JsonArray rulesArray = automation["rules"];

      initializeAutomationRules();

      int ruleIndex = 0;
      for (JsonObject ruleObj : rulesArray) {
        if (ruleIndex >= MAX_AUTO_RULES) {
          Serial.println("Maximum automation rules reached!");
          break;
        }

        if (!ruleObj.containsKey("node") || !ruleObj.containsKey("relay")) {
          Serial.println("Invalid rule: missing node or relay");
          continue;
        }

        autoRules[ruleIndex].nodeId  = ruleObj["node"];
        autoRules[ruleIndex].relayId = ruleObj["relay"];
        autoRules[ruleIndex].enabled = true;

        bool hasTemp = ruleObj.containsKey("temp");
        bool hasHum  = ruleObj.containsKey("humidity");

        autoRules[ruleIndex].useTempControl = hasTemp;
        autoRules[ruleIndex].useHumControl  = hasHum;

        autoRules[ruleIndex].logicOR = true;
        if (ruleObj.containsKey("logic")) {
          String logic = ruleObj["logic"].as<String>();
          autoRules[ruleIndex].logicOR = (logic == "OR" || logic == "or");
        }

        if (hasTemp) {
          autoRules[ruleIndex].tempMin = ruleObj["temp"]["min"];
          autoRules[ruleIndex].tempMax = ruleObj["temp"]["max"];
        } else {
          autoRules[ruleIndex].tempMin = -999.0;
          autoRules[ruleIndex].tempMax =  999.0;
        }

        if (hasHum) {
          autoRules[ruleIndex].humMin = ruleObj["humidity"]["min"];
          autoRules[ruleIndex].humMax = ruleObj["humidity"]["max"];
        } else {
          autoRules[ruleIndex].humMin =   0.0;
          autoRules[ruleIndex].humMax = 100.0;
        }

        autoRules[ruleIndex].lastState       = false;
        autoRules[ruleIndex].lastStateChange = 0;

        Serial.printf("Rule %d: Node %d -> Relay %d (Temp:%s, Hum:%s, Logic:%s)\n",
                      ruleIndex + 1,
                      autoRules[ruleIndex].nodeId,
                      autoRules[ruleIndex].relayId,
                      hasTemp ? "Yes" : "No",
                      hasHum  ? "Yes" : "No",
                      autoRules[ruleIndex].logicOR ? "OR" : "AND");

        ruleIndex++;
        configChanged = true;
      }
    }
  }

  if (configChanged) {
    saveAutomationConfig();
    publishStatus();
  }
}


void handleQueueConfig(JsonDocument& doc) {
  if (!doc.containsKey("queue")) return;

  queueRunning = false;

  JsonObject queueObj = doc["queue"];

  queueConfig.loop      = queueObj.containsKey("loop")       ? queueObj["loop"].as<bool>()       : true;
  queueConfig.autoStart = queueObj.containsKey("auto_start") ? queueObj["auto_start"].as<bool>() : true;

  if (queueObj.containsKey("steps")) {
    JsonArray steps = queueObj["steps"];
    queueConfig.stepCount = 0;

    for (JsonObject step : steps) {
      if (queueConfig.stepCount >= MAX_QUEUE_STEPS) break;

      queueConfig.steps[queueConfig.stepCount].relayMask = 0;
      queueConfig.steps[queueConfig.stepCount].duration  = 0;

      if (step.containsKey("delay")) {
        // Pure delay step — no relays
        queueConfig.steps[queueConfig.stepCount].relayMask = 0;
        queueConfig.steps[queueConfig.stepCount].duration  = step["delay"];

      } else if (step.containsKey("relays")) {
        // Multiple relays: "relays": [1, 2]
        JsonArray relayArr = step["relays"];
        uint8_t mask = 0;
        for (uint8_t r : relayArr) {
          if (r >= 1 && r <= 4) {
            mask |= (1 << (r - 1));
          }
        }
        queueConfig.steps[queueConfig.stepCount].relayMask = mask;
        queueConfig.steps[queueConfig.stepCount].duration  = step["duration"];

      } else if (step.containsKey("relay")) {
        // Single relay (backward compatible): "relay": 1
        uint8_t r = step["relay"];
        if (r >= 1 && r <= 4) {
          queueConfig.steps[queueConfig.stepCount].relayMask = (1 << (r - 1));
        }
        queueConfig.steps[queueConfig.stepCount].duration = step["duration"];
      }

      queueConfig.stepCount++;
    }

    Serial.printf("Queue configured with %d steps (auto-start: %s)\n",
                  queueConfig.stepCount,
                  queueConfig.autoStart ? "enabled" : "disabled");
  }

  saveQueueConfig();

  if (queueConfig.stepCount > 0) {
    queueRunning       = true;
    queuePaused        = false;
    currentQueueStep   = 0;
    queueStepStartTime = millis();

    QueueStep& firstStep = queueConfig.steps[0];
    if (firstStep.relayMask != 0) {
      for (int i = 0; i < 4; i++) {
        if (firstStep.relayMask & (1 << i)) {
          setRelay(i, true);
          Serial.printf("Queue started - Step 0: Relay %d ON for %d seconds\n",
                        i + 1, firstStep.duration);
        }
      }
    } else {
      Serial.printf("Queue started - Step 0: Delay for %d seconds\n", firstStep.duration);
    }
  }

  publishStatus();
}

void handleQueueControl(JsonDocument& doc) {
  String control = doc["queue_control"].as<String>();

  if (control == "pause") {
    if (queueRunning && !queuePaused) {
      queuePaused = true;
      Serial.println("Queue paused");
      publishStatus();
    }
  } else if (control == "resume") {
    if (queueRunning && queuePaused) {
      queuePaused = false;
      Serial.println("Queue resumed");
      publishStatus();
    }
  } else if (control == "stop") {
    queueRunning          = false;
    queuePaused           = false;
    queueConfig.autoStart = false;
    saveQueueConfig();
    setAllRelays(false);
    Serial.println("Queue stopped (auto-start disabled)");
    publishStatus();
  
  } else if (control == "restart") {
    Serial.println("Turning off all relays before queue restart...");
    setAllRelays(false);
    delay(100);

    currentQueueStep      = 0;
    queueStepStartTime    = millis();
    queueRunning          = true;
    queuePaused           = false;
    queueConfig.autoStart = true;
    saveQueueConfig();

    QueueStep& firstStep = queueConfig.steps[0];
    if (firstStep.relayMask != 0) {
      for (int i = 0; i < 4; i++) {
        if (firstStep.relayMask & (1 << i)) {
          setRelay(i, true);
          Serial.printf("Queue restarted - Step 0: Relay %d ON for %d seconds\n",
                        i + 1, firstStep.duration);
        }
      }
    } else {
      Serial.printf("Queue restarted - Step 0: Delay for %d seconds\n", firstStep.duration);
    }

    publishStatus();
  } else if (control == "enable_autostart") {
    queueConfig.autoStart = true;
    saveQueueConfig();
    Serial.println("Queue auto-start enabled");
    publishStatus();
  } else if (control == "disable_autostart") {
    queueConfig.autoStart = false;
    saveQueueConfig();
    Serial.println("Queue auto-start disabled");
    publishStatus();
  }
}

void handleHybridConfig(JsonDocument& doc) {
  if (!doc.containsKey("hybrid")) return;

  JsonObject hybrid = doc["hybrid"];

  if (hybrid.containsKey("logic")) {
    String logic = hybrid["logic"].as<String>();
    hybridLogic = (logic == "OR" || logic == "or") ? 1 : 0;
    Serial.printf("Hybrid logic set to: %s\n", hybridLogic ? "OR" : "AND");
  }

  if (hybrid.containsKey("automation")) {
    JsonDocument autoDoc;
    autoDoc["automation"] = hybrid["automation"];
    handleAutomationConfig(autoDoc);
  }

  if (hybrid.containsKey("queue")) {
    JsonDocument queueDoc;
    queueDoc["queue"] = hybrid["queue"];
    handleQueueConfig(queueDoc);
  }

  saveHybridConfig();
  publishStatus();
}

// ==================== MODE EXECUTION ====================

void runManualMode() {
  // Manual mode is event-driven via MQTT
}

void runAutomationMode() {
  for (int i = 0; i < MAX_AUTO_RULES; i++) {
    if (!autoRules[i].enabled) continue;
    if (autoRules[i].relayId < 1 || autoRules[i].relayId > 4) continue;
    if (autoRules[i].nodeId < 1 || autoRules[i].nodeId > MAX_NODES) continue;

    int8_t nodeIndex = -1;
    for (int j = 0; j < nodeCount; j++) {
      if (nodes[j].nodeId == autoRules[i].nodeId) {
        nodeIndex = j;
        break;
      }
    }

    if (nodeIndex < 0 || !nodes[nodeIndex].active) continue;
    if (millis() - nodes[nodeIndex].lastSeen > 300000) continue;

    float temp = nodes[nodeIndex].lastTemperature;
    float hum  = nodes[nodeIndex].lastHumidity;

    bool tempShouldActivate = false;
    bool humShouldActivate  = false;

    if (autoRules[i].useTempControl) {
      if (temp > autoRules[i].tempMax) {
        tempShouldActivate = true;
      } else if (temp < autoRules[i].tempMin) {
        tempShouldActivate = false;
      } else {
        tempShouldActivate = autoRules[i].lastState;
      }
    }

    if (autoRules[i].useHumControl) {
      if (hum > autoRules[i].humMax) {
        humShouldActivate = true;
      } else if (hum < autoRules[i].humMin) {
        humShouldActivate = false;
      } else {
        humShouldActivate = autoRules[i].lastState;
      }
    }

    bool shouldActivate = false;

    if (autoRules[i].useTempControl && autoRules[i].useHumControl) {
      if (autoRules[i].logicOR) {
        shouldActivate = tempShouldActivate || humShouldActivate;
      } else {
        shouldActivate = tempShouldActivate && humShouldActivate;
      }
    } else if (autoRules[i].useTempControl) {
      shouldActivate = tempShouldActivate;
    } else if (autoRules[i].useHumControl) {
      shouldActivate = humShouldActivate;
    }

    if (shouldActivate != autoRules[i].lastState) {
      unsigned long currentMillis      = millis();
      unsigned long timeSinceLastChange = currentMillis - autoRules[i].lastStateChange;

      if (timeSinceLastChange >= 3000 || autoRules[i].lastStateChange == 0) {
        setRelay(autoRules[i].relayId - 1, shouldActivate);
        autoRules[i].lastState       = shouldActivate;
        autoRules[i].lastStateChange = currentMillis;

        Serial.printf("Rule %d: Relay %d turned %s (Node %d: T=%.1f°C, H=%.1f%%)\n",
                      i + 1,
                      autoRules[i].relayId,
                      shouldActivate ? "ON" : "OFF",
                      autoRules[i].nodeId,
                      temp,
                      hum);
      }
    }
  }
}


void runQueueMode() {
  if (!queueRunning || queueConfig.stepCount == 0 || queuePaused) return;

  unsigned long currentMillis = millis();
  unsigned long elapsed       = (currentMillis - queueStepStartTime) / 1000;

  QueueStep& currentStep = queueConfig.steps[currentQueueStep];

  if (elapsed >= currentStep.duration) {
    // Turn OFF all relays from current step
    for (int i = 0; i < 4; i++) {
      if (currentStep.relayMask & (1 << i)) {
        setRelay(i, false);
      }
    }

    currentQueueStep++;

    if (currentQueueStep >= queueConfig.stepCount) {
      if (queueConfig.loop) {
        currentQueueStep = 0;
        Serial.println("Queue restarting loop...");
      } else {
        queueRunning = false;
        Serial.println("Queue completed (no loop)");
        publishStatus();
        return;
      }
    }

    queueStepStartTime = currentMillis;

    QueueStep& newStep = queueConfig.steps[currentQueueStep];
    if (newStep.relayMask != 0) {
      for (int i = 0; i < 4; i++) {
        if (newStep.relayMask & (1 << i)) {
          setRelay(i, true);
          Serial.printf("Queue step %d/%d: Relay %d ON for %d seconds\n",
                        currentQueueStep + 1, queueConfig.stepCount,
                        i + 1, newStep.duration);
        }
      }
    } else {
      Serial.printf("Queue step %d/%d: Delay for %d seconds\n",
                    currentQueueStep + 1, queueConfig.stepCount, newStep.duration);
    }

    publishStatus();
  }
}




void runHybridMode() {
  // ---- Step 1: Evaluate all automation rules ----
  // Reset ownership each cycle
  for (int i = 0; i < 4; i++) {
    automationOwns[i] = false;
  }
  automationActive = false;

  for (int i = 0; i < MAX_AUTO_RULES; i++) {
    if (!autoRules[i].enabled) continue;
    if (autoRules[i].relayId < 1 || autoRules[i].relayId > 4) continue;
    if (autoRules[i].nodeId  < 1 || autoRules[i].nodeId  > MAX_NODES) continue;

    int8_t nodeIndex = -1;
    for (int j = 0; j < nodeCount; j++) {
      if (nodes[j].nodeId == autoRules[i].nodeId) { nodeIndex = j; break; }
    }
    if (nodeIndex < 0 || !nodes[nodeIndex].active) continue;
    if (millis() - nodes[nodeIndex].lastSeen > 60000) continue;

    float temp = nodes[nodeIndex].lastTemperature;
    float hum  = nodes[nodeIndex].lastHumidity;

    // Evaluate with hysteresis (same as automation mode)
    bool tempShouldActivate = false;
    bool humShouldActivate  = false;

    if (autoRules[i].useTempControl) {
      if      (temp > autoRules[i].tempMax) tempShouldActivate = true;
      else if (temp < autoRules[i].tempMin) tempShouldActivate = false;
      else                                  tempShouldActivate = autoRules[i].lastState;
    }

    if (autoRules[i].useHumControl) {
      if      (hum > autoRules[i].humMax) humShouldActivate = true;
      else if (hum < autoRules[i].humMin) humShouldActivate = false;
      else                                humShouldActivate = autoRules[i].lastState;
    }

    bool shouldActivate = false;
    if (autoRules[i].useTempControl && autoRules[i].useHumControl) {
      shouldActivate = autoRules[i].logicOR
                       ? (tempShouldActivate || humShouldActivate)
                       : (tempShouldActivate && humShouldActivate);
    } else if (autoRules[i].useTempControl) {
      shouldActivate = tempShouldActivate;
    } else if (autoRules[i].useHumControl) {
      shouldActivate = humShouldActivate;
    }

    // Debounce: only change state if stable for 3 seconds
    if (shouldActivate != autoRules[i].lastState) {
      if (millis() - autoRules[i].lastStateChange >= 3000 ||
          autoRules[i].lastStateChange == 0) {
        autoRules[i].lastState       = shouldActivate;
        autoRules[i].lastStateChange = millis();
        Serial.printf("[Hybrid] Auto Rule %d: Relay %d -> %s (Node %d T=%.1f H=%.1f)\n",
                      i + 1, autoRules[i].relayId,
                      shouldActivate ? "ON" : "OFF",
                      autoRules[i].nodeId, temp, hum);
      }
    }

    uint8_t relayIdx = autoRules[i].relayId - 1;

    // If automation rule is active (lastState=true), it owns this relay.
    // It stays owned until the rule fully deactivates (lastState=false).
    if (autoRules[i].lastState) {
      automationOwns[relayIdx] = true;
      automationActive         = true;
    }
  }

  // ---- Step 2: Apply automation relay states ----
  // Automation directly drives relays it owns
  for (int i = 0; i < MAX_AUTO_RULES; i++) {
    if (!autoRules[i].enabled) continue;
    uint8_t relayIdx = autoRules[i].relayId - 1;
    if (relayIdx >= 4) continue;

    if (automationOwns[relayIdx]) {
      // Automation owns this relay — set it ON and ensure queue doesn't interfere
      if (!relayStates[relayIdx]) {
        setRelay(relayIdx, true);
        hybridRelayStates[relayIdx] = true;
        Serial.printf("[Hybrid] Automation locked Relay %d ON\n", relayIdx + 1);
      }
    } else if (autoRules[i].lastState == false && hybridRelayStates[relayIdx]) {
      // Rule just deactivated — only turn OFF if queue doesn't want it
      // (queue pass below will handle turning it back ON if needed)
      // We mark it as released here; queue step below decides final state
      hybridRelayStates[relayIdx] = false;
    }
  }

  // ---- Step 3: Run queue, skipping automation-owned relays ----
  queueActive = false;

  if (queueRunning && queueConfig.stepCount > 0 && !queuePaused) {
    unsigned long elapsed = (millis() - queueStepStartTime) / 1000;
    QueueStep& currentStep = queueConfig.steps[currentQueueStep];

    if (elapsed >= currentStep.duration) {
      // ---- Step expired: turn OFF queue-controlled relays ----
      for (int i = 0; i < 4; i++) {
        if (currentStep.relayMask & (1 << i)) {
          if (!automationOwns[i]) {
            // Queue owns this relay — turn it OFF
            setRelay(i, false);
            hybridRelayStates[i] = false;
            Serial.printf("[Hybrid] Queue step expired: Relay %d OFF\n", i + 1);
          } else {
            Serial.printf("[Hybrid] Queue step expired: Relay %d skipped (automation owns it)\n", i + 1);
          }
        }
      }

      // ---- Advance to next step ----
      currentQueueStep++;
      if (currentQueueStep >= queueConfig.stepCount) {
        if (queueConfig.loop) {
          currentQueueStep = 0;
          Serial.println("[Hybrid] Queue loop restarting...");
        } else {
          queueRunning = false;
          Serial.println("[Hybrid] Queue completed (no loop)");
          publishStatus();
          return;
        }
      }

      queueStepStartTime = millis();
      QueueStep& newStep = queueConfig.steps[currentQueueStep];

      // ---- Activate new step relays (skip automation-owned) ----
      if (newStep.relayMask != 0) {
        for (int i = 0; i < 4; i++) {
          if (newStep.relayMask & (1 << i)) {
            if (!automationOwns[i]) {
              setRelay(i, true);
              hybridRelayStates[i] = true;
              queueActive = true;
              Serial.printf("[Hybrid] Queue step %d/%d: Relay %d ON for %d sec\n",
                            currentQueueStep + 1, queueConfig.stepCount,
                            i + 1, newStep.duration);
            } else {
              Serial.printf("[Hybrid] Queue step %d/%d: Relay %d skipped (automation owns it)\n",
                            currentQueueStep + 1, queueConfig.stepCount, i + 1);
            }
          }
        }
      } else {
        Serial.printf("[Hybrid] Queue step %d/%d: Delay for %d sec\n",
                      currentQueueStep + 1, queueConfig.stepCount, newStep.duration);
      }

      publishStatus();

    } else {
      // ---- Still in current step: maintain relay states ----
      // Ensure queue relays that are NOT automation-owned stay ON
      if (currentStep.relayMask != 0) {
        for (int i = 0; i < 4; i++) {
          if ((currentStep.relayMask & (1 << i)) && !automationOwns[i]) {
            if (!relayStates[i]) {
              // Relay was turned OFF externally (e.g., automation just released it)
              // Queue reclaims it
              setRelay(i, true);
              hybridRelayStates[i] = true;
              Serial.printf("[Hybrid] Queue reclaimed Relay %d (automation released)\n", i + 1);
            }
            queueActive = true;
          }
        }
      }
    }
  }

  // ---- Step 4: Release automation-owned relays when rule deactivates ----
  // If automation no longer owns a relay but it's still physically ON
  // and queue doesn't want it → turn it OFF
  for (int i = 0; i < 4; i++) {
    if (!automationOwns[i] && relayStates[i]) {
      // Check if queue currently wants this relay ON
      bool queueWantsIt = false;
      if (queueRunning && !queuePaused && queueConfig.stepCount > 0) {
        QueueStep& currentStep = queueConfig.steps[currentQueueStep];
        if (currentStep.relayMask & (1 << i)) {
          queueWantsIt = true;
        }
      }

      if (!queueWantsIt && hybridRelayStates[i]) {
        // Neither automation nor queue wants this relay ON
        setRelay(i, false);
        hybridRelayStates[i] = false;
        Serial.printf("[Hybrid] Relay %d released: automation deactivated, queue doesn't want it\n", i + 1);
      }
    }
  }
}
void initializeAutomationRules() {
  for (int i = 0; i < MAX_AUTO_RULES; i++) {
    autoRules[i].nodeId          = 0;
    autoRules[i].relayId         = 0;
    autoRules[i].tempMin         = 20.0;
    autoRules[i].tempMax         = 30.0;
    autoRules[i].humMin          = 30.0;
    autoRules[i].humMax          = 70.0;
    autoRules[i].enabled         = false;
    autoRules[i].lastState       = false;
    autoRules[i].useTempControl  = false;
    autoRules[i].useHumControl   = false;
    autoRules[i].logicOR         = true;
    autoRules[i].lastStateChange = 0;
  }
}

void initializeQueueConfig() {
  queueConfig.stepCount = 0;
  queueConfig.loop      = false;
  queueConfig.autoStart = false;
}

// ==================== EEPROM FUNCTIONS ====================

void loadNodesFromEEPROM() {
  nodeCount = EEPROM.read(EEPROM_NODE_COUNT_ADDR);

  if (nodeCount > MAX_NODES) {
    Serial.println("Invalid node count in EEPROM. Resetting...");
    nodeCount = 0;
    return;
  }

  Serial.print("Loading ");
  Serial.print(nodeCount);
  Serial.println(" nodes from EEPROM");

  for (int i = 0; i < nodeCount; i++) {
    int addr = EEPROM_NODES_START_ADDR + (i * 7);
    nodes[i].nodeId = EEPROM.read(addr);
    for (int j = 0; j < 6; j++) {
      nodes[i].macAddress[j] = EEPROM.read(addr + 1 + j);
    }
    nodes[i].active           = true;
    nodes[i].lastTemperature  = 0.0;
    nodes[i].lastHumidity     = 0.0;
    nodes[i].lastSeen         = 0;
  }
}

void saveNodesToEEPROM() {
  EEPROM.write(EEPROM_NODE_COUNT_ADDR, nodeCount);

  for (int i = 0; i < nodeCount; i++) {
    int addr = EEPROM_NODES_START_ADDR + (i * 7);
    EEPROM.write(addr, nodes[i].nodeId);
    for (int j = 0; j < 6; j++) {
      EEPROM.write(addr + 1 + j, nodes[i].macAddress[j]);
    }
  }

  EEPROM.commit();
  Serial.println("Nodes saved to EEPROM");
}

void loadConfigFromEEPROM() {
  operationMode = EEPROM.read(EEPROM_MODE_ADDR);
  if (operationMode > MODE_HYBRID) {
    operationMode = MODE_MANUAL;
  }

  Serial.printf("Loading configuration for mode: %d\n", operationMode);

  loadManualModeConfig();
  loadAutomationConfig();
  loadQueueConfig();
  loadHybridConfig();
  Serial.println("All configurations loaded from EEPROM");
}

void saveConfigToEEPROM() {
  EEPROM.write(EEPROM_MODE_ADDR, operationMode);

  saveManualModeConfig();
  saveAutomationConfig();
  saveQueueConfig();
  saveHybridConfig();
  EEPROM.commit();
  Serial.println("All configurations saved to EEPROM");
}

// ==================== ENHANCED EEPROM FUNCTIONS ====================

void saveManualModeConfig() {
  for (int i = 0; i < 4; i++) {
    EEPROM.write(EEPROM_MANUAL_RELAYS_ADDR + i, relayStates[i] ? 1 : 0);
  }
  EEPROM.commit();
  Serial.println("Manual mode config saved to EEPROM");
}

void loadManualModeConfig() {
  for (int i = 0; i < 4; i++) {
    uint8_t state = EEPROM.read(EEPROM_MANUAL_RELAYS_ADDR + i);
    if (state == 1) {
      relayStates[i] = true;
      digitalWrite(relayPins[i], HIGH);
    } else {
      relayStates[i] = false;
      digitalWrite(relayPins[i], LOW);
    }
  }
  Serial.println("Manual mode config loaded from EEPROM");
}

void saveAutomationConfig() {
  int addr = EEPROM_AUTO_RULES_ADDR;

  uint8_t activeRules = 0;
  for (int i = 0; i < MAX_AUTO_RULES; i++) {
    if (autoRules[i].enabled) activeRules++;
  }
  EEPROM.write(addr++, activeRules);

  for (int i = 0; i < MAX_AUTO_RULES; i++) {
    if (!autoRules[i].enabled) continue;

    EEPROM.write(addr++, autoRules[i].nodeId);
    EEPROM.write(addr++, autoRules[i].relayId);
    EEPROM.write(addr++, autoRules[i].enabled        ? 1 : 0);
    EEPROM.write(addr++, autoRules[i].useTempControl ? 1 : 0);
    EEPROM.write(addr++, autoRules[i].useHumControl  ? 1 : 0);
    EEPROM.write(addr++, autoRules[i].logicOR        ? 1 : 0);

    EEPROM.put(addr, autoRules[i].tempMin); addr += sizeof(float);
    EEPROM.put(addr, autoRules[i].tempMax); addr += sizeof(float);
    EEPROM.put(addr, autoRules[i].humMin);  addr += sizeof(float);
    EEPROM.put(addr, autoRules[i].humMax);  addr += sizeof(float);

    EEPROM.write(addr++, autoRules[i].lastState ? 1 : 0);
  }

  EEPROM.commit();
  Serial.printf("Automation config saved to EEPROM (%d active rules)\n", activeRules);
}

void loadAutomationConfig() {
  int addr = EEPROM_AUTO_RULES_ADDR;

  uint8_t activeRules = EEPROM.read(addr++);

  if (activeRules > MAX_AUTO_RULES) {
    Serial.println("Invalid automation rules count in EEPROM. Resetting...");
    initializeAutomationRules();
    return;
  }

  initializeAutomationRules();

  for (int i = 0; i < activeRules && i < MAX_AUTO_RULES; i++) {
    autoRules[i].nodeId         = EEPROM.read(addr++);
    autoRules[i].relayId        = EEPROM.read(addr++);
    autoRules[i].enabled        = EEPROM.read(addr++) == 1;
    autoRules[i].useTempControl = EEPROM.read(addr++) == 1;
    autoRules[i].useHumControl  = EEPROM.read(addr++) == 1;
    autoRules[i].logicOR        = EEPROM.read(addr++) == 1;

    EEPROM.get(addr, autoRules[i].tempMin); addr += sizeof(float);
    EEPROM.get(addr, autoRules[i].tempMax); addr += sizeof(float);
    EEPROM.get(addr, autoRules[i].humMin);  addr += sizeof(float);
    EEPROM.get(addr, autoRules[i].humMax);  addr += sizeof(float);

    autoRules[i].lastState = EEPROM.read(addr++) == 1;

    if (autoRules[i].nodeId > MAX_NODES ||
        autoRules[i].relayId > 4        ||
        autoRules[i].relayId == 0) {
      Serial.printf("Invalid rule %d, disabling\n", i);
      autoRules[i].enabled = false;
    }
  }

  Serial.printf("Automation config loaded from EEPROM (%d active rules)\n", activeRules);
}


void saveQueueConfig() {
  int addr = EEPROM_QUEUE_CONFIG_ADDR;

  EEPROM.write(addr++, queueConfig.stepCount);
  EEPROM.write(addr++, queueConfig.loop      ? 1 : 0);
  EEPROM.write(addr++, queueConfig.autoStart ? 1 : 0);

  for (int i = 0; i < MAX_QUEUE_STEPS; i++) {
    if (i < queueConfig.stepCount) {
      EEPROM.write(addr++, queueConfig.steps[i].relayMask);
      EEPROM.put(addr, queueConfig.steps[i].duration);
      addr += sizeof(uint32_t);
    } else {
      EEPROM.write(addr++, 0);
      uint32_t zero = 0;
      EEPROM.put(addr, zero);
      addr += sizeof(uint32_t);
    }
  }

  EEPROM.commit();
  Serial.println("Queue config saved to EEPROM");
}

void loadQueueConfig() {
  int addr = EEPROM_QUEUE_CONFIG_ADDR;

  queueConfig.stepCount = EEPROM.read(addr++);
  queueConfig.loop      = EEPROM.read(addr++) == 1;
  queueConfig.autoStart = EEPROM.read(addr++) == 1;

  if (queueConfig.stepCount > MAX_QUEUE_STEPS) {
    Serial.println("Invalid queue step count in EEPROM. Resetting...");
    queueConfig.stepCount = 0;
    queueConfig.loop      = false;
    queueConfig.autoStart = false;
    return;
  }

  for (int i = 0; i < MAX_QUEUE_STEPS; i++) {
    queueConfig.steps[i].relayMask = EEPROM.read(addr++);
    EEPROM.get(addr, queueConfig.steps[i].duration);
    addr += sizeof(uint32_t);

    // Validate bitmask — only bits 0-3 are valid
    queueConfig.steps[i].relayMask &= 0x0F;
  }

  Serial.println("Queue config loaded from EEPROM");
  if (queueConfig.stepCount > 0) {
    Serial.printf("Loaded queue: %d steps, loop:%s, auto-start:%s\n",
                  queueConfig.stepCount,
                  queueConfig.loop      ? "yes" : "no",
                  queueConfig.autoStart ? "yes" : "no");
  }
}

void saveHybridConfig() {
  int addr = EEPROM_HYBRID_CONFIG_ADDR;
  EEPROM.write(addr++, hybridLogic);
  EEPROM.commit();
  Serial.println("Hybrid config saved to EEPROM");
}

void loadHybridConfig() {
  int addr = EEPROM_HYBRID_CONFIG_ADDR;
  hybridLogic = EEPROM.read(addr++);
  if (hybridLogic > 1) hybridLogic = 0;
  Serial.printf("Hybrid config loaded: Logic = %s\n", hybridLogic ? "OR" : "AND");
}

// ==================== BUTTON FUNCTIONS ====================

void checkButtonPress() {
  bool currentButtonState = (digitalRead(BOOT_BUTTON_PIN) == LOW);

  if (currentButtonState && !buttonPressed) {
    buttonPressed        = true;
    buttonPressStartTime = millis();
    Serial.println("Button pressed...");
  } else if (!currentButtonState && buttonPressed) {
    unsigned long pressDuration = millis() - buttonPressStartTime;

    Serial.print("Button released after ");
    Serial.print(pressDuration);
    Serial.println(" ms");

    if (pressDuration >= FACTORY_RESET_TIME) {
      factoryReset();
    } else if (pressDuration >= RESET_NODES_TIME) {
      resetPairedNodes();
    } else if (pressDuration >= RESET_WIFI_TIME) {
      resetWiFiCredentials();
    } else if (pressDuration >= BUTTON_HOLD_TIME && !pairingMode) {
      enablePairingMode();
    }

    buttonPressed = false;
  } else if (currentButtonState && buttonPressed) {
    unsigned long pressDuration = millis() - buttonPressStartTime;

    if (pressDuration >= FACTORY_RESET_TIME && pressDuration < FACTORY_RESET_TIME + 100) {
      Serial.println(">>> Release now to FACTORY RESET (FLUSH ALL EEPROM) <<<");
    } else if (pressDuration >= RESET_NODES_TIME && pressDuration < RESET_NODES_TIME + 100) {
      Serial.println(">>> Release now to RESET PAIRED NODES <<<");
    } else if (pressDuration >= RESET_WIFI_TIME && pressDuration < RESET_WIFI_TIME + 100) {
      Serial.println(">>> Release now to RESET WiFi <<<");
    } else if (pressDuration >= BUTTON_HOLD_TIME && pressDuration < BUTTON_HOLD_TIME + 100 && !pairingMode) {
      Serial.println(">>> Release now to ENABLE PAIRING <<<");
    }
  }
}

void enablePairingMode() {
  Serial.println("\n====== ENABLE PAIRING DEBUG ======");
  Serial.print("Before - pairingMode: ");
  Serial.println(pairingMode ? "true" : "false");
  Serial.print("Before - pairingModeStartTime: ");
  Serial.println(pairingModeStartTime);
  Serial.print("Current millis(): ");
  Serial.println(millis());

  pair_mode            = 1;
  pairingMode          = true;
  pairingModeStartTime = millis();
  control_states[5]    = 1;

  Serial.print("After - pairingModeStartTime: ");
  Serial.println(pairingModeStartTime);
  Serial.print("PAIRING_MODE_DURATION: ");
  Serial.println(PAIRING_MODE_DURATION);
  Serial.println("===================================\n");

  sendFlags(pairingMode, wifi_flag, mqtt_flag, ota_available, nodeCount);
}

void disablePairingMode() {
  Serial.println("\n====== DISABLE PAIRING DEBUG ======");
  Serial.print("pairingMode: ");
  Serial.println(pairingMode ? "true" : "false");
  Serial.print("pairingModeStartTime: ");
  Serial.println(pairingModeStartTime);
  Serial.print("Current millis(): ");
  Serial.println(millis());
  Serial.print("Time elapsed: ");
  Serial.println(millis() - pairingModeStartTime);
  Serial.print("PAIRING_MODE_DURATION: ");
  Serial.println(PAIRING_MODE_DURATION);
  Serial.println("====================================\n");

  pairingMode       = false;
  pair_mode         = 0;
  control_states[5] = 0;
  sendFlags(pairingMode, wifi_flag, mqtt_flag, ota_available, nodeCount);
}

void resetWiFiCredentials() {
  Serial.println("\n=== Resetting WiFi Credentials ===");
  WiFi.disconnect(true, true);
  delay(1000);
  Serial.println("WiFi credentials cleared. Restarting...");
  delay(1000);
  ESP.restart();
}

void resetPairedNodes() {
  Serial.println("\n=== Resetting Paired Nodes ===");

  for (int i = 0; i < nodeCount; i++) {
    if (esp_now_is_peer_exist(nodes[i].macAddress)) {
      esp_now_del_peer(nodes[i].macAddress);
      Serial.print("Removed peer: ");
      for (int j = 0; j < 6; j++) {
        Serial.printf("%02X", nodes[i].macAddress[j]);
        if (j < 5) Serial.print(":");
      }
      Serial.println();
    }
  }

  nodeCount = 0;
  memset(nodes, 0, sizeof(nodes));
  saveNodesToEEPROM();

  Serial.println("All paired nodes have been removed.");
  Serial.println("Restarting...");
  delay(2000);
  ESP.restart();
}

void factoryReset() {
  Serial.println("\n");
  Serial.println("========================================");
  Serial.println("       FACTORY RESET INITIATED");
  Serial.println("========================================");
  Serial.println();

  Serial.println("Turning off all relays...");
  setAllRelays(false);
  delay(500);

  Serial.println("Flushing EEPROM...");
  for (int i = 0; i < EEPROM_SIZE; i++) {
    EEPROM.write(i, 0xFF);
    if (i % 64 == 0) Serial.print(".");
  }
  Serial.println();

  EEPROM.commit();
  Serial.println("EEPROM flushed successfully!");

  Serial.println("\nRemoving all ESP-NOW peers...");
  for (int i = 0; i < nodeCount; i++) {
    if (esp_now_is_peer_exist(nodes[i].macAddress)) {
      esp_now_del_peer(nodes[i].macAddress);
      Serial.print("Removed peer: ");
      for (int j = 0; j < 6; j++) {
        Serial.printf("%02X", nodes[i].macAddress[j]);
        if (j < 5) Serial.print(":");
      }
      Serial.println();
    }
  }

  Serial.println("\nClearing WiFi credentials...");
  WiFi.disconnect(true, true);
  delay(1000);

  Serial.println();
  Serial.println("========================================");
  Serial.println("     FACTORY RESET COMPLETED");
  Serial.println("========================================");
  Serial.println();
  Serial.println("Device will restart in 3 seconds...");

  delay(3000);
  ESP.restart();
}

// ==================== ESP-NOW FUNCTIONS ====================

void handlePairingRequest(const uint8_t *mac_addr, const SensorMessage *msg) {
  if (!pairingMode) {
    Serial.println("Pairing request received but pairing mode is disabled");
    return;
  }

  Serial.println("Pairing request received!");
  Serial.print("From MAC: ");
  for (int i = 0; i < 6; i++) {
    Serial.printf("%02X", mac_addr[i]);
    if (i < 5) Serial.print(":");
  }
  Serial.println();

  int8_t existingNode = findNodeByMAC(mac_addr);
  if (existingNode >= 0) {
    Serial.println("Node already paired. Sending acknowledgment...");

    if (!esp_now_is_peer_exist(mac_addr)) {
      esp_now_peer_info_t peerInfo = {};
      memcpy(peerInfo.peer_addr, mac_addr, 6);
      peerInfo.channel = WIFI_CHANNEL;
      peerInfo.encrypt = false;

      if (esp_now_add_peer(&peerInfo) == ESP_OK) {
        Serial.println("Re-added existing node as peer");
      }
    }

    SensorMessage ackMsg;
    ackMsg.msgType     = MSG_TYPE_PAIR_ACK;
    ackMsg.nodeId      = nodes[existingNode].nodeId;
    ackMsg.temperature = 0.0;
    ackMsg.humidity    = 0.0;
    ackMsg.timestamp   = millis();

    esp_now_send(mac_addr, (uint8_t *)&ackMsg, sizeof(ackMsg));
    return;
  }

  if (nodeCount >= MAX_NODES) {
    Serial.println("Maximum nodes reached. Cannot pair new device.");
    return;
  }

  int8_t newNodeId = getNextAvailableNodeId();
  if (newNodeId < 0) {
    Serial.println("No available node IDs");
    return;
  }

  esp_now_peer_info_t peerInfo = {};
  memcpy(peerInfo.peer_addr, mac_addr, 6);
  peerInfo.channel = WIFI_CHANNEL;
  peerInfo.encrypt = false;

  if (esp_now_add_peer(&peerInfo) != ESP_OK) {
    Serial.println("Failed to add peer");
    return;
  }

  nodes[nodeCount].nodeId          = newNodeId;
  memcpy(nodes[nodeCount].macAddress, mac_addr, 6);
  nodes[nodeCount].active          = true;
  nodes[nodeCount].lastTemperature = 0.0;
  nodes[nodeCount].lastHumidity    = 0.0;
  nodes[nodeCount].lastSeen        = millis();

  Serial.println("\n=== New Node Paired ===");
  Serial.print("Node ID: ");
  Serial.println(newNodeId);
  Serial.print("MAC Address: ");
  for (int i = 0; i < 6; i++) {
    Serial.printf("%02X", mac_addr[i]);
    if (i < 5) Serial.print(":");
  }
  Serial.println("\n");

  nodeCount++;
  saveNodesToEEPROM();

  SensorMessage ackMsg;
  ackMsg.msgType     = MSG_TYPE_PAIR_ACK;
  ackMsg.nodeId      = newNodeId;
  ackMsg.temperature = 0.0;
  ackMsg.humidity    = 0.0;
  ackMsg.timestamp   = millis();

  esp_now_send(mac_addr, (uint8_t *)&ackMsg, sizeof(ackMsg));
  printNodeInfo();
  publishStatus();
}


void handleSensorData(const uint8_t *mac_addr, const SensorMessage *msg) {
  int8_t nodeIndex = findNodeByMAC(mac_addr);

  if (nodeIndex < 0) {
    Serial.println("Data received from unknown node. Ignoring...");
    return;
  }

  nodes[nodeIndex].lastTemperature = msg->temperature;
  nodes[nodeIndex].lastHumidity    = msg->humidity;
  nodes[nodeIndex].lastSeen        = millis();
  nodes[nodeIndex].active          = true;

  temps[nodeIndex] = msg->temperature;
  hums[nodeIndex]  = msg->humidity;

  sendNode(nodes[nodeIndex].nodeId, msg->temperature, msg->humidity);

  Serial.printf("Node %d: T=%.1f°C, H=%.1f%%\n",
                nodes[nodeIndex].nodeId,
                msg->temperature,
                msg->humidity);

  publishSensorData(nodes[nodeIndex].nodeId, msg->temperature, msg->humidity, msg->timestamp);
}


void publishSensorData(uint8_t nodeId, float temperature, float humidity, uint32_t nodeUptime) {
  if (!mqttClient.connected()) return;

  JsonDocument doc;
  doc["node_id"]     = nodeId;
  doc["temperature"] = temperature;
  doc["humidity"]    = humidity;
  doc["timestamp"]   = getCurrentTimestamp();
  doc["uptime_ms"]   = nodeUptime;

  char buffer[256];
  serializeJson(doc, buffer);

  String topic = deviceMAC + "/node/" + String(nodeId) + "/data";
  mqttClient.publish(topic.c_str(), buffer);

  Serial.printf("Published sensor data for Node %d\n", nodeId);
}

void syncTimeWithNTP() {
  if (WiFi.status() != WL_CONNECTED) {
    Serial.println("WiFi not connected. Cannot sync time.");
    return;
  }
  
  Serial.println("Syncing time with NTP server...");
  configTime(gmtOffset_sec, daylightOffset_sec, ntpServer);
  
  int retry = 0;
  const int retry_count = 10;
  
  while (retry < retry_count) {
    struct tm timeinfo;
    if (getLocalTime(&timeinfo)) {
      timeSync = true;
      Serial.println("Time synced successfully!");
      Serial.printf("Current time: %04d-%02d-%02d %02d:%02d:%02d\n",
                    timeinfo.tm_year + 1900, timeinfo.tm_mon + 1, timeinfo.tm_mday,
                    timeinfo.tm_hour, timeinfo.tm_min, timeinfo.tm_sec);
      lastNTPSync = millis();
      return;
    }
    retry++;
    delay(1000);
    Serial.print(".");
  }
  
  Serial.println("\nFailed to sync time with NTP");
  timeSync = false;
}

String getCurrentTimestamp() {
  struct tm timeinfo;
  if (!getLocalTime(&timeinfo)) {
    return "N/A";
  }
  
  char timestamp[32];
  snprintf(timestamp, sizeof(timestamp), "%04d-%02d-%02d %02d:%02d:%02d",
           timeinfo.tm_year + 1900, timeinfo.tm_mon + 1, timeinfo.tm_mday,
           timeinfo.tm_hour, timeinfo.tm_min, timeinfo.tm_sec);
  
  return String(timestamp);
}

void processControlRequest(uint8_t buttonId, uint8_t requestedState) {
    Serial.print("Control Request: Button ");
    Serial.print(buttonId);
    Serial.print(" -> State ");
    Serial.println(requestedState);

    switch (buttonId) {
        case 5:
            transitionToMode(requestedState, false);
            break;
        case 6:
            Serial.print("Control 6: ");
            if (requestedState == 1) {
                enablePairingMode();
            } else if (requestedState == 0) {
                disablePairingMode();
            } else if (requestedState == 2) {
                resetPairedNodes();
            }
            control_states[buttonId - 1] = requestedState;
            break;
        case 7:
            if (requestedState == 1) {
                resetWiFiCredentials();
            }
            control_states[buttonId - 1] = requestedState;
            break;
    }

    if (operationMode == 0) {
        switch (buttonId) {
            case 1:
                Serial.println("done");
                setRelay(0, requestedState);
                break;
            case 2:
                setRelay(1, requestedState);
                break;
            case 3:
                setRelay(2, requestedState);
                break;
            case 4:
                setRelay(3, requestedState);
                break;
        }
        saveManualModeConfig();
    }
    sendFlags(pair_mode, wifi_flag, mqtt_flag, ota_available, nodeCount);
}

void processSerialFromPico() {
    static unsigned char rxBuffer[64];
    static int rxCount = 0;
    
    while (Serial2.available()) {
        rxBuffer[rxCount++] = Serial2.read();
        
        if (rxCount >= 64) {
            rxCount = 0;
            break;
        }
    }
    
    int i = 0;
    while (i < rxCount) {
        if (rxBuffer[i] != START_BYTE) {
            i++;
            continue;
        }
        
        if (i + 3 > rxCount) break;
        
        uint8_t cmd = rxBuffer[i + 1];
        uint8_t length = rxBuffer[i + 2];
        int packetSize = 3 + length + 2;
        
        if (i + packetSize > rxCount) break;
        if (rxBuffer[i + packetSize - 1] != END_BYTE) {
            i++;
            continue;
        }
        
        uint8_t receivedChecksum = rxBuffer[i + packetSize - 2];
        uint8_t calculatedChecksum = calculateChecksum(&rxBuffer[i + 1], length + 2);
        
        if (receivedChecksum != calculatedChecksum) {
            i++;
            continue;
        }
        
        if (cmd == CONTROL_CMD && length == 2) {
            uint8_t buttonId = rxBuffer[i + 3];
            uint8_t requestedState = rxBuffer[i + 4];
            processControlRequest(buttonId, requestedState);
        }
        
        i += packetSize;
    }
    
    if (i > 0) {
        memmove(rxBuffer, &rxBuffer[i], rxCount - i);
        rxCount -= i;
    }
}

uint8_t calculateChecksum(uint8_t *data, uint8_t length) {
    uint8_t checksum = 0;
    for (uint8_t i = 0; i < length; i++) {
        checksum ^= data[i];
    }
    return checksum;
}

void sendFlags(uint8_t f1, uint8_t f2, uint8_t f3, uint8_t f4, uint8_t f5) {
    uint8_t packet[24];
    
    packet[0] = START_BYTE;
    packet[1] = FLAGS_CMD;
    packet[2] = 18;
    
    packet[3] = f1;
    packet[4] = f2;
    packet[5] = f3;
    packet[6] = f4;
    packet[7] = f5;
    
    uint8_t mac[6];
    WiFi.macAddress(mac);
    for (int i = 0; i < 6; i++) {
        packet[8 + i] = mac[i];
    }
    
    for (int i = 0; i < 7; i++) {
        packet[14 + i] = control_states[i];
    }
    
    packet[21] = calculateChecksum(&packet[1], 20);
    packet[22] = END_BYTE;
    
    Serial2.write(packet, 23);
    delay(10);
    sendNode(1, temps[0], hums[0]);
    sendNode(2, temps[1], hums[1]);
}

void sendNode(uint8_t id, float val1, float val2) {
    uint8_t packet[14];
    
    packet[0] = START_BYTE;
    packet[1] = FLOATS_CMD;
    packet[2] = 9;
    packet[3] = id;
    
    memcpy(&packet[4], &val1, 4);
    memcpy(&packet[8], &val2, 4);
    
    packet[12] = calculateChecksum(&packet[1], 11);
    packet[13] = END_BYTE;
    
    Serial2.write(packet, 14);
}

void initSPIFFS() {
  if (!SPIFFS.begin(true)) {
    Serial.println("SPIFFS mount failed! Formatting...");
    SPIFFS.format();
    if (!SPIFFS.begin(true)) {
      Serial.println("SPIFFS mount failed after format!");
      return;
    }
  }
  Serial.println("SPIFFS mounted successfully");
  Serial.printf("SPIFFS Total: %d bytes, Used: %d bytes\n",
                SPIFFS.totalBytes(), SPIFFS.usedBytes());

  if (SPIFFS.exists("/evt_tmp.jsonl")) {
    SPIFFS.remove("/evt_tmp.jsonl");
    Serial.println("Cleaned up leftover log rotation temp file.");
  }

  uint32_t count = getEventLogCount();
  Serial.printf("Event log entries on disk: %d\n", count);
}

uint32_t getEventLogCount() {
  if (!SPIFFS.exists(EVENT_LOG_FILE)) return 0;

  File f = SPIFFS.open(EVENT_LOG_FILE, "r");
  if (!f) return 0;

  uint32_t count = 0;
  while (f.available()) {
    String line = f.readStringUntil('\n');
    line.trim();
    if (line.length() > 0) count++;
  }
  f.close();
  return count;
}

void logRelayEvent(uint8_t relayId, bool state, uint8_t triggerSource) {
  if (mqttClient.connected()) return;

  uint32_t count = getEventLogCount();

  if (count >= EVENT_LOG_MAX_ENTRIES) {
    Serial.printf("Event log full (%d entries). Dropping oldest entry...\n", count);

    const char* tmpFile = "/evt_tmp.jsonl";

    File fRead = SPIFFS.open(EVENT_LOG_FILE, "r");
    File fWrite = SPIFFS.open(tmpFile, "w");

    if (!fRead || !fWrite) {
      Serial.println("Failed to open files for log rotation!");
      if (fRead)  fRead.close();
      if (fWrite) fWrite.close();
      return;
    }

    bool firstLine = true;
    while (fRead.available()) {
      String line = fRead.readStringUntil('\n');
      line.trim();
      if (line.length() == 0) continue;
      if (firstLine) {
        firstLine = false;
        continue;
      }
      fWrite.println(line);
    }

    fRead.close();
    fWrite.close();

    SPIFFS.remove(EVENT_LOG_FILE);
    SPIFFS.rename(tmpFile, EVENT_LOG_FILE);

    Serial.println("Log rotation complete.");
  }

  const char* modeNames[]   = {"manual", "automation", "queue", "hybrid"};
  const char* sourceNames[] = {"manual", "automation", "queue", "hybrid"};

  JsonDocument doc;
  doc["relay_id"]  = relayId + 1;
  doc["state"]     = state ? "ON" : "OFF";
  doc["mode"]      = modeNames[operationMode];
  doc["trigger"]   = sourceNames[triggerSource];
  doc["timestamp"] = getCurrentTimestamp();
  doc["uptime_ms"] = millis();

  JsonArray nodesArr = doc["nodes"].to<JsonArray>();
  for (int i = 0; i < nodeCount; i++) {
    if (nodes[i].active) {
      JsonObject n = nodesArr.add<JsonObject>();
      n["id"]   = nodes[i].nodeId;
      n["temp"] = nodes[i].lastTemperature;
      n["hum"]  = nodes[i].lastHumidity;
    }
  }

  char buffer[512];
  serializeJson(doc, buffer);

  File f = SPIFFS.open(EVENT_LOG_FILE, "a");
  if (!f) {
    Serial.println("Failed to open event log for writing!");
    return;
  }
  f.println(buffer);
  f.close();

  Serial.printf("Event logged [%d/%d]: Relay %d -> %s (%s)\n",
                count + 1, EVENT_LOG_MAX_ENTRIES,
                relayId + 1,
                state ? "ON" : "OFF",
                modeNames[operationMode]);
}

void sendEventLogs() {
  if (!mqttClient.connected()) {
    Serial.println("Cannot send event logs: MQTT not connected");
    return;
  }

  if (!SPIFFS.exists(EVENT_LOG_FILE)) {
    Serial.println("No event log file found");

    JsonDocument doc;
    doc["status"]  = "no_logs";
    doc["message"] = "No offline event logs found";
    char buffer[128];
    serializeJson(doc, buffer);
    mqttClient.publish(mqtt_event_log_topic.c_str(), buffer, false);
    return;
  }

  uint32_t totalCount = getEventLogCount();
  if (totalCount == 0) {
    Serial.println("Event log is empty");

    JsonDocument doc;
    doc["status"]  = "empty";
    doc["message"] = "Event log is empty";
    char buffer[128];
    serializeJson(doc, buffer);
    mqttClient.publish(mqtt_event_log_topic.c_str(), buffer, false);
    return;
  }

  Serial.printf("Sending %d event log entries...\n", totalCount);

  {
    JsonDocument doc;
    doc["status"]      = "sending";
    doc["total_count"] = totalCount;
    doc["batch_size"]  = EVENT_LOG_BATCH_SIZE;
    char buffer[128];
    serializeJson(doc, buffer);
    mqttClient.publish(mqtt_event_log_topic.c_str(), buffer, false);
    mqttClient.loop();
    delay(200);
  }

  File f = SPIFFS.open(EVENT_LOG_FILE, "r");
  if (!f) {
    Serial.println("Failed to open event log for reading!");
    return;
  }

  uint32_t sentCount  = 0;
  uint32_t batchCount = 0;
  JsonDocument batchDoc;
  JsonArray batchArr = batchDoc["logs"].to<JsonArray>();
  batchDoc["batch_index"] = 0;
  batchDoc["total"]       = totalCount;
  int batchIndex = 0;

  while (f.available()) {
    String line = f.readStringUntil('\n');
    line.trim();
    if (line.length() == 0) continue;

    JsonDocument entryDoc;
    DeserializationError err = deserializeJson(entryDoc, line);
    if (err) {
      Serial.printf("Skipping corrupt log entry: %s\n", err.c_str());
      continue;
    }

    batchArr.add(entryDoc.as<JsonObject>());
    batchCount++;
    sentCount++;

    if (batchCount >= EVENT_LOG_BATCH_SIZE) {
      batchDoc["batch_index"] = batchIndex++;
      batchDoc["batch_count"] = batchCount;

      char buffer[4096];
      serializeJson(batchDoc, buffer);
      mqttClient.publish(mqtt_event_log_topic.c_str(), buffer, false);
      mqttClient.loop();
      delay(100);

      Serial.printf("Sent batch %d (%d entries, %d/%d total)\n",
                    batchIndex, batchCount, sentCount, totalCount);

      batchDoc.clear();
      batchArr = batchDoc["logs"].to<JsonArray>();
      batchDoc["total"] = totalCount;
      batchCount = 0;
    }
  }
  f.close();

  if (batchCount > 0) {
    batchDoc["batch_index"] = batchIndex++;
    batchDoc["batch_count"] = batchCount;

    char buffer[4096];
    serializeJson(batchDoc, buffer);
    mqttClient.publish(mqtt_event_log_topic.c_str(), buffer, false);
    mqttClient.loop();
    delay(100);

    Serial.printf("Sent final batch %d (%d entries)\n", batchIndex, batchCount);
  }

  {
    JsonDocument doc;
    doc["status"]     = "complete";
    doc["sent_count"] = sentCount;
    doc["message"]    = "All event logs sent";
    char buffer[128];
    serializeJson(doc, buffer);
    mqttClient.publish(mqtt_event_log_topic.c_str(), buffer, false);
  }

  Serial.printf("Event log send complete. %d entries sent.\n", sentCount);
  eventLogSendPending = false;
}

void clearEventLogs() {
  if (SPIFFS.exists(EVENT_LOG_FILE)) {
    SPIFFS.remove(EVENT_LOG_FILE);
    Serial.println("Event log cleared");
  }

  JsonDocument doc;
  doc["status"]  = "cleared";
  doc["message"] = "Event log cleared";
  char buffer[128];
  serializeJson(doc, buffer);
  if (mqttClient.connected()) {
    mqttClient.publish(mqtt_event_log_topic.c_str(), buffer, false);
  }
}

void handleEventLogCommand(JsonDocument& doc) {
  if (doc.containsKey("event_log")) {
    String cmd = doc["event_log"].as<String>();

    if (cmd == "send") {
      Serial.println("Event log send command received");
      if (mqttClient.connected()) {
        sendEventLogs();
      } else {
        Serial.println("MQTT not connected, cannot send logs");
      }
    } else if (cmd == "clear") {
      Serial.println("Event log clear command received");
      clearEventLogs();
    } else if (cmd == "count") {
      uint32_t count = getEventLogCount();
      Serial.printf("Event log count: %d\n", count);

      JsonDocument resp;
      resp["status"]       = "count";
      resp["count"]        = count;
      resp["max"]          = EVENT_LOG_MAX_ENTRIES;
      resp["spiffs_used"]  = SPIFFS.usedBytes();
      resp["spiffs_total"] = SPIFFS.totalBytes();
      char buffer[256];
      serializeJson(resp, buffer);
      if (mqttClient.connected()) {
        mqttClient.publish(mqtt_event_log_topic.c_str(), buffer, false);
      }
    } else if (cmd == "send_and_clear") {
      Serial.println("Event log send+clear command received");
      if (mqttClient.connected()) {
        sendEventLogs();
        delay(500);
        clearEventLogs();
      }
    }
  }
}