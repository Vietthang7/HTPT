#include <WiFi.h>
#include <esp_now.h>
#include <esp_wifi.h>

// forward declarations
void blinkMessageLed(int count);

// =====================
// CONFIG
// =====================

#define NODE_ID 1

#define GREEN_LED 21
#define RED_LED 18
#define YELLOW_LED 19
#define BUTTON_PIN 5       // send message button
#define FAIL_BUTTON_PIN 15 // toggle node alive/dead

#define HEARTBEAT_INTERVAL 1000
#define NODE_TIMEOUT 5000
#define TOKEN_TIMEOUT 8000
#define TOKEN_HOLD_TIME 3000

// Time after revival before token creation is allowed
// Must be > NODE_TIMEOUT so dead-node detection is reliable
#define REVIVE_GRACE (NODE_TIMEOUT + TOKEN_TIMEOUT) // 13000ms

// =====================
// MAC ADDRESS
// =====================

// Node2 ESP8266
uint8_t node2Address[] = {0xE0, 0x98, 0x06, 0x92, 0xE7, 0xFA};

// Node3 ESP8266
uint8_t node3Address[] = {0x44, 0x17, 0x93, 0x38, 0x04, 0xA4};

// Broadcast
uint8_t broadcastAddress[] = {0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF};

// =====================
// PACKET
// =====================

typedef struct Packet {
  int type;
  int sender;
  int receiver;
  int value;
} Packet;

// packet type
#define HEARTBEAT 0
#define TOKEN 1
#define MESSAGE 2

// =====================
// GLOBAL
// =====================

bool alive = true;
bool hasToken = false;

unsigned long lastHeartbeatSent = 0;
unsigned long lastTokenSeen = 0;
unsigned long tokenReceivedTime = 0;

unsigned long lastSeen[4];

bool nodeAlive[4] = {false, true, true, true};

bool lastButtonState = HIGH;
bool lastFailButtonState = HIGH;

unsigned long reviveTime = 0; // tracks last revival time

// Pending blink (set in callback, handled in loop)
// Do NOT call delay() inside ESP-NOW callback on ESP32!
bool pendingBlink = false;
int blinkCount = 0;

// =====================
// SIMPLE QUEUE
// =====================

struct Message {
  int receiver;
  int value;
};

Message messageQueue[10];

int queueFront = 0;
int queueRear = 0;

// =====================
// QUEUE FUNCTIONS
// =====================

bool isQueueEmpty() { return queueFront == queueRear; }

void enqueueMessage(int receiver, int value) {

  if ((queueRear + 1) % 10 == queueFront) {
    Serial.println("Queue Full");
    return;
  }

  messageQueue[queueRear].receiver = receiver;
  messageQueue[queueRear].value = value;

  queueRear = (queueRear + 1) % 10;

  Serial.println("Message Enqueued");
}

Message dequeueMessage() {

  Message msg = {-1, -1};

  if (isQueueEmpty()) {
    return msg;
  }

  msg = messageQueue[queueFront];

  queueFront = (queueFront + 1) % 10;

  return msg;
}

// =====================
// ESP NOW CALLBACK
// =====================

void onDataReceive(const uint8_t *mac_addr, const uint8_t *incomingData,
                   int data_len) {

  Packet packet;

  memcpy(&packet, incomingData, sizeof(packet));

  lastSeen[packet.sender] = millis();
  nodeAlive[packet.sender] = true;

  switch (packet.type) {

  case HEARTBEAT:
    Serial.printf("Heartbeat from %d\n", packet.sender);
    break;

  case TOKEN:

    // All nodes update lastTokenSeen to know token is circulating
    lastTokenSeen = millis();

    // Only the intended receiver grabs the token
    if (packet.receiver == NODE_ID && alive) {

      hasToken = true;

      tokenReceivedTime = millis();

      digitalWrite(RED_LED, HIGH);

      Serial.println("TOKEN RECEIVED");
    }

    break;

  case MESSAGE:

    Serial.printf("MESSAGE FROM %d VALUE=%d\n", packet.sender, packet.value);

    // Do NOT call delay() inside callback!
    // Set flag, handle in loop()
    pendingBlink = true;
    blinkCount = packet.value;

    break;
  }
}

// =====================
// SEND PACKET
// =====================

void sendPacket(uint8_t *address, Packet packet) {

  esp_now_send(address, (uint8_t *)&packet, sizeof(packet));
}

// =====================
// HEARTBEAT
// =====================

void sendHeartbeat() {

  Packet packet;

  packet.type = HEARTBEAT;
  packet.sender = NODE_ID;
  packet.receiver = 0;
  packet.value = 0;

  sendPacket(node2Address, packet);
  sendPacket(node3Address, packet);
}

// =====================
// TOKEN
// =====================

// Ring order: 1 -> 2 -> 3 -> 1
int findNextAliveNode() {

  // Node1's next in ring is Node2, then Node3
  if (nodeAlive[2])
    return 2;
  if (nodeAlive[3])
    return 3;

  // No other node alive, keep token
  return NODE_ID;
}

void sendToken(int nextNode) {

  Packet packet;

  packet.type = TOKEN;
  packet.sender = NODE_ID;
  packet.receiver = nextNode;
  packet.value = 0;

  // Broadcast so ALL nodes update lastTokenSeen
  sendPacket(broadcastAddress, packet);

  hasToken = false;

  digitalWrite(RED_LED, LOW);

  Serial.printf("TOKEN SENT TO %d\n", nextNode);
}

void createToken() {

  hasToken = true;

  lastTokenSeen = millis();
  tokenReceivedTime = millis();

  digitalWrite(RED_LED, HIGH);

  Serial.println("NEW TOKEN CREATED");
}

// =====================
// NODE CHECK
// =====================

void checkDeadNodes() {

  for (int i = 1; i <= 3; i++) {

    if (i == NODE_ID)
      continue;

    if (nodeAlive[i] && millis() - lastSeen[i] > NODE_TIMEOUT) {

      nodeAlive[i] = false;

      Serial.printf("NODE %d DEAD\n", i);
    }
  }
}

// =====================
// TOKEN RECOVERY
// =====================

void checkTokenTimeout() {

  if (hasToken)
    return;

  // Grace period: don't create token right after revival.
  // Wait for ring to stabilize and token to arrive naturally.
  if (millis() - reviveTime < REVIVE_GRACE)
    return;

  if (millis() - lastTokenSeen > TOKEN_TIMEOUT) {

    // Only the alive node with the smallest ID regenerates the token
    // Node1 is always the smallest ID, so it always regenerates
    Serial.println("TOKEN LOST -> REGENERATE");

    createToken();
  }
}

// =====================
// BUTTON
// =====================

void handleButton() {

  bool currentState = digitalRead(BUTTON_PIN);

  if (lastButtonState == HIGH && currentState == LOW) {

    Serial.println("BUTTON PRESSED");

    enqueueMessage(2, 3);
  }

  lastButtonState = currentState;
}

// =====================
// PROCESS QUEUE
// =====================

void processQueue() {

  if (!hasToken)
    return;

  if (isQueueEmpty())
    return;

  Message msg = dequeueMessage();

  Packet packet;

  packet.type = MESSAGE;
  packet.sender = NODE_ID;
  packet.receiver = msg.receiver;
  packet.value = msg.value;

  if (msg.receiver == 2) {
    sendPacket(node2Address, packet);
  }

  if (msg.receiver == 3) {
    sendPacket(node3Address, packet);
  }

  Serial.println("MESSAGE SENT");
}

// =====================
// MESSAGE LED
// =====================

void blinkMessageLed(int count) {

  for (int i = 0; i < count; i++) {

    digitalWrite(YELLOW_LED, HIGH);
    delay(300);

    digitalWrite(YELLOW_LED, LOW);
    delay(300);
  }
}

// =====================
// FAILURE / REVIVE
// =====================

void simulateFailure() {

  alive = false;
  hasToken = false;

  digitalWrite(GREEN_LED, LOW);
  digitalWrite(RED_LED, LOW);
  digitalWrite(YELLOW_LED, LOW);

  Serial.println("NODE FAILED");
}

void reviveNode() {

  alive = true;

  // Record revival time for grace period
  reviveTime = millis();

  // Reset ring state
  hasToken = false;
  lastTokenSeen = millis();
  lastHeartbeatSent = millis();

  for (int i = 1; i <= 3; i++) {
    lastSeen[i] = millis();
    nodeAlive[i] = true;
  }
  nodeAlive[NODE_ID] = false;

  queueFront = 0;
  queueRear = 0;

  digitalWrite(GREEN_LED, HIGH);

  Serial.println("NODE REVIVED");
}

void handleFailButton() {

  bool cur = digitalRead(FAIL_BUTTON_PIN);

  if (lastFailButtonState == HIGH && cur == LOW) {

    if (alive) {
      simulateFailure();
    } else {
      reviveNode();
    }
  }

  lastFailButtonState = cur;
}

// =====================
// SETUP
// =====================

void setup() {

  Serial.begin(115200);

  pinMode(GREEN_LED, OUTPUT);
  pinMode(RED_LED, OUTPUT);
  pinMode(YELLOW_LED, OUTPUT);

  pinMode(BUTTON_PIN, INPUT_PULLUP);
  pinMode(FAIL_BUTTON_PIN, INPUT_PULLUP);

  digitalWrite(GREEN_LED, HIGH);

  WiFi.mode(WIFI_STA);

  // Force channel 1 so ESP32 and ESP8266 can communicate
  esp_wifi_set_channel(1, WIFI_SECOND_CHAN_NONE);

  if (esp_now_init() != ESP_OK) {

    Serial.println("ESP NOW INIT FAILED");
    return;
  }

  esp_now_register_recv_cb(onDataReceive);

  esp_now_peer_info_t peerInfo;
  memset(&peerInfo, 0, sizeof(peerInfo));
  peerInfo.channel = 0;
  peerInfo.encrypt = false;

  memcpy(peerInfo.peer_addr, node2Address, 6);
  esp_now_add_peer(&peerInfo);

  memcpy(peerInfo.peer_addr, node3Address, 6);
  esp_now_add_peer(&peerInfo);

  // Add broadcast peer for token broadcast
  memcpy(peerInfo.peer_addr, broadcastAddress, 6);
  esp_now_add_peer(&peerInfo);

  // Initialize lastSeen so nodes aren't immediately marked dead
  for (int i = 1; i <= 3; i++) {
    lastSeen[i] = millis();
  }

  createToken();
}

// =====================
// LOOP
// =====================

void loop() {

  // Always check fail button, even when dead
  handleFailButton();

  if (!alive) {
    delay(50);
    return;
  }

  // heartbeat
  if (millis() - lastHeartbeatSent > HEARTBEAT_INTERVAL) {

    sendHeartbeat();

    lastHeartbeatSent = millis();
  }

  checkDeadNodes();

  checkTokenTimeout();

  handleButton();

  processQueue();

  // Handle pending LED blink from MESSAGE receive
  // (must be done outside callback to allow delay() and
  //  allow TOKEN callbacks to fire during blink)
  if (pendingBlink) {
    pendingBlink = false;
    blinkMessageLed(blinkCount);
  }

  // hold token
  if (hasToken && millis() - tokenReceivedTime > TOKEN_HOLD_TIME) {

    int nextNode = findNextAliveNode();

    if (nextNode != NODE_ID) {
      sendToken(nextNode);
    }
  }

  delay(50);
}

