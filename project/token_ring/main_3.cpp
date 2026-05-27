#include <ESP8266WiFi.h>
#include <espnow.h>

// =====================
// FORWARD DECLARATION
// =====================

void blinkMessageLed(int count);

// =====================
// CONFIG
// =====================

#define NODE_ID 2

#define GREEN_LED D7
#define RED_LED D8
#define YELLOW_LED D6
#define BUTTON_PIN D5      // send message button
#define FAIL_BUTTON_PIN D3 // toggle node alive/dead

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

// Node1 ESP32
uint8_t node1Address[] = {0x88, 0x57, 0x21, 0xB2, 0xC6, 0x8C};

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
bool pendingBlink = false;
int blinkCount = 0;

// =====================
// QUEUE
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

    Serial.println("QUEUE FULL");
    return;
  }

  messageQueue[queueRear].receiver = receiver;

  messageQueue[queueRear].value = value;

  queueRear = (queueRear + 1) % 10;

  Serial.println("MESSAGE ENQUEUED");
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
// SEND PACKET
// =====================

void sendPacket(uint8_t *address, Packet packet) {

  esp_now_send(address, (uint8_t *)&packet, sizeof(packet));
}

// =====================
// RECEIVE CALLBACK
// =====================

void onDataReceive(uint8_t *mac, uint8_t *incomingData, uint8_t len) {

  if (!alive)
    return;

  Packet packet;

  memcpy(&packet, incomingData, sizeof(packet));

  lastSeen[packet.sender] = millis();

  nodeAlive[packet.sender] = true;

  switch (packet.type) {

  case HEARTBEAT:

    Serial.printf("HEARTBEAT FROM %d\n", packet.sender);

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
// HEARTBEAT
// =====================

void sendHeartbeat() {

  Packet packet;

  packet.type = HEARTBEAT;
  packet.sender = NODE_ID;
  packet.receiver = 0;
  packet.value = 0;

  sendPacket(node1Address, packet);
  sendPacket(node3Address, packet);
}

// =====================
// DEAD NODE CHECK
// =====================

void checkDeadNodes() {

  for (int i = 1; i <= 3; i++) {

    if (i == NODE_ID)
      continue;

    if (nodeAlive[i] && millis() - lastSeen[i] > NODE_TIMEOUT) {

      nodeAlive[i] = false; // ❌ Đánh dấu dead ngay lập tức
      Serial.printf("NODE %d DEAD\n", i);
    }
  }
}

// =====================
// NEXT ALIVE NODE
// =====================

// Ring order: 1 -> 2 -> 3 -> 1
// Node2's next in ring: 3, then back to 1
int findNextAliveNode() {

  if (nodeAlive[3]) {
    return 3;
  }

  if (nodeAlive[1]) {
    return 1;
  }

  // No other node alive, keep token
  return NODE_ID;
}

// =====================
// SEND TOKEN
// =====================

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

// =====================
// TOKEN RECOVERY
// =====================

void createToken() {

  hasToken = true;

  lastTokenSeen = millis();

  tokenReceivedTime = millis();

  digitalWrite(RED_LED, HIGH);

  Serial.println("NEW TOKEN CREATED");
}

void checkTokenTimeout() {

  if (hasToken)
    return;

  // Grace period: don't create token right after revival.
  // Wait for ring to stabilize and token to arrive naturally.
  if (millis() - reviveTime < REVIVE_GRACE)
    return;

  if (millis() - lastTokenSeen > TOKEN_TIMEOUT) {

    // Node2 regenerates token only if it is
    // the alive node with the smallest ID.
    // Node1 is smallest, so Node2 regenerates
    // only when Node1 is dead.

    if (!nodeAlive[1]) {

      Serial.println("TOKEN LOST -> REGENERATE");

      createToken();
    } else {

      // Node1 is still alive, it will regenerate.
      // Reset timer to avoid spam.
      Serial.println("TOKEN LOST - WAITING FOR NODE1");

      lastTokenSeen = millis();
    }
  }
}

// =====================
// BUTTON
// =====================

void handleButton() {

  bool currentState = digitalRead(BUTTON_PIN);

  if (lastButtonState == HIGH && currentState == LOW) {

    Serial.println("BUTTON PRESSED");

    // gửi tới node3

    enqueueMessage(3, 3);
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

  if (msg.receiver == 1) {
    sendPacket(node1Address, packet);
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

  pendingBlink = false;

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

  // Force channel 1 to match ESP32 node
  WiFi.channel(1);

  if (esp_now_init() != 0) {

    Serial.println("ESP NOW INIT FAILED");

    return;
  }

  esp_now_set_self_role(ESP_NOW_ROLE_COMBO);

  esp_now_register_recv_cb(onDataReceive);

  esp_now_add_peer(node1Address, ESP_NOW_ROLE_COMBO, 1, NULL, 0);

  esp_now_add_peer(node3Address, ESP_NOW_ROLE_COMBO, 1, NULL, 0);

  // Add broadcast peer for token broadcast
  esp_now_add_peer(broadcastAddress, ESP_NOW_ROLE_COMBO, 1, NULL, 0);

  lastTokenSeen = millis();

  // Initialize lastSeen so nodes aren't immediately marked dead
  for (int i = 1; i <= 3; i++) {
    lastSeen[i] = millis();
  }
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

  // handle pending LED blink from MESSAGE receive
  // (must be done outside callback to allow delay())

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