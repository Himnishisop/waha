#include <WiFi.h>
#include <WiFiClientSecure.h>
#include <HTTPClient.h>
#include <ArduinoJson.h>
#include <PubSubClient.h>
#include <BLEDevice.h>
#include <BLEUtils.h>
#include <BLEServer.h>
#include <BLEClient.h>
#include <BLEAdvertisedDevice.h>
#include "time.h"

// Wi-Fi Credentials (trailing space in SSID preserved)
const char* WIFI_SSID = "RAJIV RAJ ";
const char* WIFI_PASS = "Kishore&4321";

// Drake AI Server Endpoint & Auth
const char* DRAKE_ESP32_URL = "https://drakewaha.onrender.com/esp32";
const char* ESP32_API_KEY   = "1234";
const char* DEVICE_ID       = "esp32-desk";

// MQTT Broker Settings
const char* MQTT_SERVER = "broker.hivemq.com";
const int   MQTT_PORT   = 1883;

const char* TOPIC_ALL     = "bombeat/lights/all";
const char* TOPIC_CLK     = "bombeat/lights/clk";
const char* TOPIC_CLK_RGB = "bombeat/lights/clk/rgb";
const char* TOPIC_GATT    = "bombeat/lights/gatt";
const char* TOPIC_STATUS  = "bombeat/lights/status";

// Target BLE Peripheral MAC Addresses (client-only targets)
const char* CLK_MAC  = "be:27:50:00:24:d7";
const char* GATT_MAC = "80:ac:c8:22:5c:09";

// Shared BLE Service & Characteristic UUIDs
static BLEUUID serviceUUID("0000fff0-0000-1000-8000-00805f9b34fb");
static BLEUUID charUUID("0000fff3-0000-1000-8000-00805f9b34fb");

// CLK-BLEDDM Power Packets (Command Family 0x04)
uint8_t clkOnPacket[]  = {0x7E, 0x04, 0x04, 0xF0, 0x00, 0x01, 0xFF, 0x00, 0xEF};
uint8_t clkOffPacket[] = {0x7E, 0x04, 0x04, 0x00, 0x00, 0x00, 0xFF, 0x00, 0xEF};

// GATT--DEMO Power Packets
uint8_t gattOnPacket[]  = {0xBC, 0x01, 0x01, 0x01, 0x55};
uint8_t gattOffPacket[] = {0xBC, 0x01, 0x01, 0x00, 0x55};

// Network & State Flags
WiFiClient wifiClient;
PubSubClient mqttClient(wifiClient);

BLEServer* pServer = nullptr;
uint16_t activeConnId = 0;
bool hasActiveServerClient = false;

bool phoneConnected = false;
bool lightsCurrentlyOn = false;
bool presenceReportedActive = false;

volatile bool isSwitchingRadio = false;
volatile bool mqttBusy = false;

unsigned long phoneConnectTime = 0;
bool pendingPresenceCheck = false;

unsigned long phoneDisconnectTime = 0;
bool waitingForAbsenceCheck = false;

unsigned long lastMqttRetry = 0;

volatile bool mqttAllPending = false;
bool mqttAllTargetOn = false;

volatile bool mqttClkPending = false;
bool mqttClkTargetOn = false;

volatile bool mqttGattPending = false;
bool mqttGattTargetOn = false;

volatile bool mqttRgbPending = false;
uint8_t pendingRgbPacket[9] = {0x7E, 0x00, 0x05, 0x03, 0xFF, 0xFF, 0xFF, 0x00, 0xEF};
size_t pendingRgbLen = 9;

volatile bool drakePresencePending = false;
bool drakePresenceDetected = false;
unsigned long drakeEventMillis = 0;

bool macMatches(const esp_bd_addr_t bda, const char* macStr) {
    uint8_t target[6];
    int values[6];
    if (sscanf(macStr, "%x:%x:%x:%x:%x:%x",
               &values[0], &values[1], &values[2],
               &values[3], &values[4], &values[5]) != 6) {
        return false;
    }
    for (int i = 0; i < 6; i++) target[i] = (uint8_t)values[i];
    return memcmp(bda, target, 6) == 0;
}

void syncTimeIfNeeded() {
    struct tm timeinfo;
    if (getLocalTime(&timeinfo, 100)) return;
    configTime(19800, 0, "pool.ntp.org", "time.nist.gov");
    delay(300);
}

void getFormattedTimestamp(char* outBuf, size_t bufSize, unsigned long eventMillis) {
    struct tm timeinfo;
    if (getLocalTime(&timeinfo, 100)) {
        strftime(outBuf, bufSize, "%Y-%m-%d %H:%M:%S IST", &timeinfo);
    } else {
        unsigned long uptimeSec = eventMillis / 1000UL;
        unsigned long hrs = (uptimeSec / 3600UL) % 24UL;
        unsigned long mins = (uptimeSec % 3600UL) / 60UL;
        unsigned long secs = uptimeSec % 60UL;
        snprintf(outBuf, bufSize, "uptime+%02lu:%02lu:%02lu (%lums)", hrs, mins, secs, eventMillis);
    }
}

void publishStatus(const char* stateMsg) {
    if (mqttClient.connected()) {
        mqttClient.publish(TOPIC_STATUS, stateMsg, true);
    }
}

bool sendPresenceToDrake(bool present, unsigned long eventMillis) {
    if (WiFi.status() != WL_CONNECTED) {
        Serial.println("⚠️ Drake notify skipped: Wi-Fi not connected.");
        return false;
    }

    Serial.printf("Free heap before Drake POST: %u bytes\n", ESP.getFreeHeap());

    isSwitchingRadio = true;
    BLEDevice::stopAdvertising();
    delay(200);

    WiFiClientSecure client;
    client.setInsecure();
    client.setHandshakeTimeout(15);

    HTTPClient https;
    https.setTimeout(20000);
    https.setReuse(false);

    bool ok = false;
    if (!https.begin(client, DRAKE_ESP32_URL)) {
        Serial.println("❌ Drake HTTPS begin failed");
    } else {
        https.addHeader("Content-Type", "application/json");
        https.addHeader("x-api-key", ESP32_API_KEY);

        char tsBuf[64];
        getFormattedTimestamp(tsBuf, sizeof(tsBuf), eventMillis);

        JsonDocument reqDoc;
        reqDoc["device_id"] = DEVICE_ID;
        reqDoc["mode"] = "presence";
        reqDoc["event"] = present ? "presence_detected" : "presence_undetected";
        reqDoc["present"] = present;
        reqDoc["timestamp_ms"] = eventMillis;
        reqDoc["timestamp"] = tsBuf;
        reqDoc["message"] = present
            ? String("Presence detected at ") + tsBuf
            : String("Presence undetected at ") + tsBuf;

        String body;
        serializeJson(reqDoc, body);

        Serial.printf("🤖 Notifying Drake (%s @ %s)...\n", present ? "PRESENT" : "NOT PRESENT", tsBuf);
        int httpCode = https.POST(body);

        if (httpCode > 0) {
            String payload = https.getString();
            Serial.printf("🤖 Drake HTTP %d: %s\n", httpCode, payload.c_str());
            ok = (httpCode >= 200 && httpCode < 300);
        } else {
            Serial.printf("❌ Drake POST error: %s\n", https.errorToString(httpCode).c_str());
        }

        https.end();
    }

    client.stop();
    delay(150);
    BLEDevice::startAdvertising();
    delay(100);
    isSwitchingRadio = false;
    return ok;
}

void dropPhoneLinkForRadioOp() {
    isSwitchingRadio = true;
    BLEDevice::stopAdvertising();
    if (hasActiveServerClient) {
        pServer->disconnect(activeConnId);
        hasActiveServerClient = false;
        delay(150);
    }
}

void restorePhoneAdvertisingAfterRadioOp() {
    BLEDevice::startAdvertising();
    delay(100);
    isSwitchingRadio = false;
}

bool sendPacketToDevice(const char* mac, uint8_t* packet, size_t length) {
    BLEAddress address(mac);
    BLEClient* pClient = BLEDevice::createClient();

    Serial.printf("Connecting to peripheral: %s...\n", mac);
    if (!pClient->connect(address)) {
        Serial.println("❌ Connection failed (check if powered on and in range).");
        delete pClient;
        delay(200);
        return false;
    }

    BLERemoteService* pRemoteService = pClient->getService(serviceUUID);
    if (pRemoteService == nullptr) {
        Serial.println("❌ Service UUID not found.");
        pClient->disconnect();
        delete pClient;
        delay(150);
        return false;
    }

    BLERemoteCharacteristic* pRemoteChar = pRemoteService->getCharacteristic(charUUID);
    if (pRemoteChar == nullptr) {
        Serial.println("❌ Characteristic UUID not found.");
        pClient->disconnect();
        delete pClient;
        delay(150);
        return false;
    }

    pRemoteChar->writeValue(packet, length, false);
    Serial.println("✅ Packet sent successfully.");

    delay(100);
    pClient->disconnect();
    delete pClient;
    delay(150);
    return true;
}

void runMqttSingleDevice(bool isClk, bool turnOn) {
    mqttBusy = true;
    dropPhoneLinkForRadioOp();

    bool ok = false;
    if (isClk) {
        ok = sendPacketToDevice(CLK_MAC, turnOn ? clkOnPacket : clkOffPacket, sizeof(clkOnPacket));
    } else {
        ok = sendPacketToDevice(GATT_MAC, turnOn ? gattOnPacket : gattOffPacket, sizeof(gattOnPacket));
    }

    if (ok) {
        lightsCurrentlyOn = turnOn;
    }

    restorePhoneAdvertisingAfterRadioOp();
    mqttBusy = false;

    if (mqttClient.connected()) {
        mqttClient.loop();
    }
    publishStatus(lightsCurrentlyOn ? "LIGHTS_ON" : "LIGHTS_OFF");
}

void runMqttRgbPacket(uint8_t* packet, size_t length) {
    mqttBusy = true;

    Serial.print("🎨 [MQTT RGB] Sending packet to CLK: ");
    for (size_t i = 0; i < length; i++) {
        Serial.printf("%02X ", packet[i]);
    }
    Serial.println();

    dropPhoneLinkForRadioOp();
    bool ok = sendPacketToDevice(CLK_MAC, packet, length);
    if (ok) {
        lightsCurrentlyOn = true;
    }
    restorePhoneAdvertisingAfterRadioOp();
    mqttBusy = false;

    if (mqttClient.connected()) {
        mqttClient.loop();
    }
    if (ok) {
        publishStatus("LIGHTS_ON");
    }
}

void runMqttAllSequence(bool turnOn) {
    mqttBusy = true;

    Serial.println(turnOn ? "☁️ [MQTT] Turning ON lights..." : "☁️ [MQTT] Turning OFF lights...");
    dropPhoneLinkForRadioOp();

    bool clkOk = sendPacketToDevice(CLK_MAC, turnOn ? clkOnPacket : clkOffPacket, sizeof(clkOnPacket));

    unsigned long waitStart = millis();
    while (millis() - waitStart < 2000) {
        if (mqttClient.connected()) {
            mqttClient.loop();
        }
        delay(50);
    }

    bool gattOk = sendPacketToDevice(GATT_MAC, turnOn ? gattOnPacket : gattOffPacket, sizeof(gattOnPacket));

    if (clkOk || gattOk) {
        lightsCurrentlyOn = turnOn;
    }

    restorePhoneAdvertisingAfterRadioOp();
    mqttBusy = false;

    if (mqttClient.connected()) {
        mqttClient.loop();
    }
    publishStatus(lightsCurrentlyOn ? "LIGHTS_ON" : "LIGHTS_OFF");
    Serial.println("📡 MQTT action done.");
}

bool parseRgbPayload(byte* payload, unsigned int length, uint8_t* outBuf, size_t& outLen) {
    if (length == 9 && payload[0] == 0x7E && payload[8] == 0xEF) {
        memcpy(outBuf, payload, 9);
        outLen = 9;
        return true;
    }

    String text;
    for (unsigned int i = 0; i < length; i++) {
        text += (char)payload[i];
    }
    text.trim();

    int b[9];
    if (sscanf(text.c_str(), "%x %x %x %x %x %x %x %x %x",
               &b[0], &b[1], &b[2], &b[3], &b[4], &b[5], &b[6], &b[7], &b[8]) == 9) {
        for (int i = 0; i < 9; i++) outBuf[i] = (uint8_t)b[i];
        outLen = 9;
        return true;
    }

    int r, g, bl;
    if (sscanf(text.c_str(), "%d,%d,%d", &r, &g, &bl) == 3) {
        outBuf[0] = 0x7E;
        outBuf[1] = 0x00;
        outBuf[2] = 0x05;
        outBuf[3] = 0x03;
        outBuf[4] = (uint8_t)constrain(r, 0, 255);
        outBuf[5] = (uint8_t)constrain(g, 0, 255);
        outBuf[6] = (uint8_t)constrain(bl, 0, 255);
        outBuf[7] = 0x00;
        outBuf[8] = 0xEF;
        outLen = 9;
        return true;
    }

    return false;
}

void mqttCallback(char* topic, byte* payload, unsigned int length) {
    String t = String(topic);

    if (t == TOPIC_CLK_RGB) {
        uint8_t parsed[9];
        size_t parsedLen = 0;
        if (parseRgbPayload(payload, length, parsed, parsedLen) && !mqttRgbPending) {
            memcpy(pendingRgbPacket, parsed, parsedLen);
            pendingRgbLen = parsedLen;
            mqttRgbPending = true;
        }
        return;
    }

    String msg;
    for (unsigned int i = 0; i < length; i++) {
        msg += (char)payload[i];
    }
    msg.trim();
    msg.toUpperCase();

    bool turnOn = (msg == "ON" || msg == "1" || msg == "TRUE");
    bool turnOff = (msg == "OFF" || msg == "0" || msg == "FALSE");
    if (!turnOn && !turnOff) return;

    Serial.printf("📩 MQTT [%s]: %s\n", topic, msg.c_str());

    if (t == TOPIC_ALL) {
        mqttAllTargetOn = turnOn;
        mqttAllPending = true;
    } else if (t == TOPIC_CLK) {
        mqttClkTargetOn = turnOn;
        mqttClkPending = true;
    } else if (t == TOPIC_GATT) {
        mqttGattTargetOn = turnOn;
        mqttGattPending = true;
    }
}

void ensureWiFiAndMQTT() {
    if (WiFi.status() != WL_CONNECTED) {
        if (millis() - lastMqttRetry > 5000 || lastMqttRetry == 0) {
            lastMqttRetry = millis();
            Serial.printf("📶 Connecting to Wi-Fi: \"%s\"...\n", WIFI_SSID);
            WiFi.begin(WIFI_SSID, WIFI_PASS);
        }
        return;
    }

    syncTimeIfNeeded();

    if (!mqttClient.connected() && (millis() - lastMqttRetry > 3000 || lastMqttRetry == 0)) {
        lastMqttRetry = millis();
        String clientId = "BOMBEAT-ESP32-" + String((uint32_t)ESP.getEfuseMac(), HEX);
        if (mqttClient.connect(clientId.c_str())) {
            Serial.println("☁️ MQTT connected!");
            mqttClient.subscribe(TOPIC_ALL);
            mqttClient.subscribe(TOPIC_CLK);
            mqttClient.subscribe(TOPIC_CLK_RGB);
            mqttClient.subscribe(TOPIC_GATT);
            publishStatus("ONLINE");
        }
    }
}

class ServerCallbacks : public BLEServerCallbacks {
    void onConnect(BLEServer* pServer, esp_ble_gatts_cb_param_t* param) override {
        if (isSwitchingRadio || mqttBusy ||
            macMatches(param->connect.remote_bda, CLK_MAC) ||
            macMatches(param->connect.remote_bda, GATT_MAC)) {
            Serial.println("🛡️ Ignored BLE connect during radio switch / MQTT / light MAC.");
            return;
        }

        hasActiveServerClient = true;
        activeConnId = param->connect.conn_id;
        phoneConnected = true;
        waitingForAbsenceCheck = false;

        if (!presenceReportedActive) {
            phoneConnectTime = millis();
            pendingPresenceCheck = true;
            Serial.println("📱 BLE Client Connected! Starting 5s window before reporting presence...");
        } else {
            Serial.println("📱 BLE Client Reconnected (presence already reported).");
        }
    }

    void onDisconnect(BLEServer* pServer, esp_ble_gatts_cb_param_t* param) override {
        if (isSwitchingRadio || mqttBusy) {
            return;
        }

        hasActiveServerClient = false;
        phoneConnected = false;
        pendingPresenceCheck = false;
        phoneDisconnectTime = millis();
        waitingForAbsenceCheck = true;
        Serial.println("⚠️ BLE Client disconnected. Starting 10s absence grace period...");
        pServer->startAdvertising();
    }
};

void setup() {
    Serial.begin(115200);
    delay(1000);
    Serial.println("\n--- Initializing BOMBEAT Drake + MQTT + Presence Hub ---");

    WiFi.mode(WIFI_STA);
    mqttClient.setServer(MQTT_SERVER, MQTT_PORT);
    mqttClient.setCallback(mqttCallback);
    ensureWiFiAndMQTT();

    BLEDevice::init("BOMBEAT-Hub");
    pServer = BLEDevice::createServer();
    pServer->setCallbacks(new ServerCallbacks());

    BLEAdvertising* pAdvertising = BLEDevice::getAdvertising();
    pAdvertising->setScanResponse(true);
    pAdvertising->setMinPreferred(0x06);
    pAdvertising->setMaxPreferred(0x12);

    BLEDevice::startAdvertising();
    Serial.println("📡 BLE Server active. Waiting for phone or MQTT commands...");
}

void loop() {
    ensureWiFiAndMQTT();
    if (mqttClient.connected()) {
        mqttClient.loop();
    }

    unsigned long now = millis();

    if (mqttAllPending) {
        mqttAllPending = false;
        runMqttAllSequence(mqttAllTargetOn);
    }
    if (mqttClkPending) {
        mqttClkPending = false;
        runMqttSingleDevice(true, mqttClkTargetOn);
    }
    if (mqttGattPending) {
        mqttGattPending = false;
        runMqttSingleDevice(false, mqttGattTargetOn);
    }
    if (mqttRgbPending) {
        uint8_t localPacket[9];
        size_t localLen = pendingRgbLen;
        memcpy(localPacket, pendingRgbPacket, localLen);
        mqttRgbPending = false;
        runMqttRgbPacket(localPacket, localLen);
    }

    if (!mqttBusy && !isSwitchingRadio && pendingPresenceCheck && phoneConnected && !presenceReportedActive) {
        if (now - phoneConnectTime >= 5000) {
            pendingPresenceCheck = false;
            presenceReportedActive = true;
            drakePresenceDetected = true;
            drakeEventMillis = now;
            drakePresencePending = true;
            Serial.println("⏱️ 5s reached. Queuing PRESENT timestamp report to Drake...");
        }
    }

    if (!mqttBusy && !isSwitchingRadio && waitingForAbsenceCheck && !phoneConnected) {
        if (now - phoneDisconnectTime >= 10000) {
            waitingForAbsenceCheck = false;
            presenceReportedActive = false;
            drakePresenceDetected = false;
            drakeEventMillis = now;
            drakePresencePending = true;
            Serial.println("⏱️ 10s disconnect grace period expired. Queuing NOT PRESENT timestamp report to Drake...");
        }
    }

    if (!mqttBusy && !isSwitchingRadio && drakePresencePending) {
        drakePresencePending = false;
        mqttBusy = true;
        sendPresenceToDrake(drakePresenceDetected, drakeEventMillis);
        mqttBusy = false;
        if (mqttClient.connected()) {
            mqttClient.loop();
        }
    }

    delay(50);
}
