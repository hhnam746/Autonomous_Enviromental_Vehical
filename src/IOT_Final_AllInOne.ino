#include <Arduino.h>

#include <Wire.h>
#include <WiFi.h>
#include <Adafruit_MQTT.h>
#include <Adafruit_MQTT_Client.h>
#include <DHT.h>
#include <LiquidCrystal_I2C.h>
#include <ESP32Servo.h>

#include <freertos/FreeRTOS.h>
#include <freertos/semphr.h>

#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <cstdint>
#include <type_traits>

// =========================================================
// KHỐI 1: KHAI BÁO THƯ VIỆN
// - Gom toàn bộ thư viện cần cho ESP32, FreeRTOS, MQTT,
//   DHT11, LCD I2C, servo và các hàm C/C++ cơ bản.
// =========================================================

// =========================================================
// KHỐI 2: CẤU HÌNH WIFI VÀ ADAFRUIT IO
// - Điền trực tiếp SSID, password, username và key ở đây.
// - Theo yêu cầu hiện tại, không dùng secrets.h nữa.
// =========================================================
static constexpr const char* WIFI_SSID = "YOUR_WIFI_SSID";
static constexpr const char* WIFI_PASS = "YOUR_WIFI_PASSWORD";
static constexpr const char* AIO_USERNAME = "YOUR_ADAFRUIT_IO_USERNAME";
static constexpr const char* AIO_KEY = "YOUR_ADAFRUIT_IO_KEY";

// =========================================================
// KHỐI 3: CẤU HÌNH MQTT / FEED ADAFRUIT IO
// - Khai báo host, port và tên các feed publish/subscribe.
// =========================================================
static constexpr const char* MQTT_HOST = "io.adafruit.com";
static constexpr uint16_t MQTT_PORT = 1883;
static constexpr uint16_t MQTT_KEEPALIVE_SEC = 60;
static constexpr uint32_t WIFI_RETRY_MS = 5000;
static constexpr uint32_t MQTT_RETRY_MS = 5000;
static constexpr uint32_t MQTT_PING_MS = 30000;

static constexpr const char* FEED_BOT_CONTROL = "bot-control";
static constexpr const char* FEED_TEMP = "temp";
static constexpr const char* FEED_HUM = "hum";
static constexpr const char* FEED_SAFETY = "safetyindex";
static constexpr const char* FEED_STATE = "state";

// =========================================================
// KHỐI 4: ÁNH XẠ CHÂN PHẦN CỨNG
// - Chứa toàn bộ pin mapping của motor, servo, SRF05,
//   DHT11 và LCD I2C.
// =========================================================
static constexpr int PIN_MOTOR_ENA = 19;
static constexpr int PIN_MOTOR_IN1 = 18;
static constexpr int PIN_MOTOR_IN2 = 27;
static constexpr int PIN_MOTOR_IN3 = 26;
static constexpr int PIN_MOTOR_IN4 = 25;
static constexpr int PIN_MOTOR_ENB = 33;

static constexpr int PIN_SERVO = 13;
static constexpr int PIN_SONAR_TRIG = 32;
static constexpr int PIN_SONAR_ECHO = 35;
static constexpr int PIN_DHT = 23;
static constexpr int PIN_I2C_SDA = 21;
static constexpr int PIN_I2C_SCL = 22;
static constexpr uint8_t LCD_I2C_ADDR = 0x27;

// =========================================================
// KHỐI 5: THAM SỐ ĐIỀU KHIỂN
// - Gom timeout deadman, ngưỡng tránh vật cản và các mốc
//   thời gian cho chuỗi stop-and-scan trong AUTO.
// =========================================================
static constexpr uint32_t DEADMAN_TIMEOUT_MS = 1500;

static constexpr int AUTO_ALLOW_DISTANCE_CM = 40;
static constexpr uint32_t AUTO_STOP_MS = 50;
static constexpr uint32_t AUTO_BACK_MS = 300;
static constexpr uint32_t AUTO_SCAN_SETTLE_MS = 400;
static constexpr uint32_t AUTO_CENTER_SETTLE_MS = 200;
static constexpr uint32_t AUTO_TURN_MS = 800;

// =========================================================
// KHỐI 6: PROFILE TỐC ĐỘ
// - Quy đổi tốc độ dạng phần trăm sang duty PWM 8-bit.
// - Tách riêng tốc độ AUTO, MANUAL và REVERSE.
// =========================================================
static constexpr uint8_t PWM_AUTO_FWD_PCT = 90;
static constexpr uint8_t PWM_AUTO_TURN_PCT = 95;
static constexpr uint8_t PWM_MANUAL_FWD_PCT = 80;
static constexpr uint8_t PWM_MANUAL_TURN_PCT = 85;
static constexpr uint8_t PWM_REVERSE_PCT = 70;

constexpr uint8_t pwmPctToDuty(uint8_t pct) {
  return static_cast<uint8_t>((static_cast<uint16_t>(pct) * 255u) / 100u);
}

static constexpr uint8_t SPEED_AUTO_FWD = pwmPctToDuty(PWM_AUTO_FWD_PCT);
static constexpr uint8_t SPEED_AUTO_TURN = pwmPctToDuty(PWM_AUTO_TURN_PCT);
static constexpr uint8_t SPEED_MANUAL_FWD = pwmPctToDuty(PWM_MANUAL_FWD_PCT);
static constexpr uint8_t SPEED_MANUAL_TURN = pwmPctToDuty(PWM_MANUAL_TURN_PCT);
static constexpr uint8_t SPEED_REVERSE = pwmPctToDuty(PWM_REVERSE_PCT);

static constexpr uint32_t SONAR_PULSE_TIMEOUT_US = 25000;

// =========================================================
// KHỐI 7: DỮ LIỆU DÙNG CHUNG GIỮA CÁC TASK
// - SharedData là "bộ nhớ trung gian" giữa MQTT, sensor
//   và FSM động cơ.
// - gSharedMutex bảo vệ dữ liệu khi nhiều task cùng truy cập.
// =========================================================
enum class Mode : uint8_t { AUTO = 0, MANUAL = 1 };
enum class Command : uint8_t { STOP = 0, FORWARD, BACKWARD, LEFT, RIGHT };

struct SharedData {
  Mode mode;
  Command command;
  uint32_t lastCommandRxMs;

  float tempC;
  float humPct;
  int distanceCm;
  int safetyIndex;

  char state[24];
};

SemaphoreHandle_t gSharedMutex = nullptr;
SharedData gShared{};

void setStateLocked(const char* s);
int clampInt(int v, int lo, int hi);
int tempScore(float tempC);
int humScore(float humPct);
int distScore(int distanceCm);
void onMqttMessage(const char* topic, const uint8_t* payload, unsigned int length);
void initMqttTransport();
void ensureWifiConnected();
bool ensureMqttConnected();
void serviceMqttSubscriptions();
void serviceMqttKeepAlive();
void publishTelemetryIfDue();
void taskMQTT(void* param);
void taskSensors(void* param);
void applyManualCommand(Command cmd);
void taskMotorFSM(void* param);
void startRtosTasks();

// Khởi tạo giá trị mặc định cho bộ dữ liệu dùng chung.
void sharedInitDefaults() {
  gShared.mode = Mode::AUTO;
  gShared.command = Command::STOP;
  gShared.lastCommandRxMs = 0;
  gShared.tempC = NAN;
  gShared.humPct = NAN;
  gShared.distanceCm = 0;
  gShared.safetyIndex = 0;
  strlcpy(gShared.state, "BOOT", sizeof(gShared.state));
}

// Hàm tiện ích để khóa mutex trước khi đọc/ghi gShared.
template <typename Fn>
auto withSharedLock(Fn&& fn) -> decltype(fn(gShared)) {
  xSemaphoreTake(gSharedMutex, portMAX_DELAY);
  using Result = decltype(fn(gShared));
  if constexpr (std::is_void_v<Result>) {
    fn(gShared);
    xSemaphoreGive(gSharedMutex);
    return;
  } else {
    auto result = fn(gShared);
    xSemaphoreGive(gSharedMutex);
    return result;
  }
}

// =========================================================
// KHỐI 8: DRIVER ĐIỀU KHIỂN ĐỘNG CƠ L298N
// - Quản lý hướng quay và PWM cho 2 bánh xe.
// - Vẫn giữ LEDC channel 4/5 để tránh xung đột với servo.
// =========================================================
class MotorDriver {
 public:
  struct Pins {
    int ena;
    int in1;
    int in2;
    int in3;
    int in4;
    int enb;
  };

  explicit MotorDriver(Pins pins) : pins_(pins) {}

  void begin() {
    pinMode(pins_.in1, OUTPUT);
    pinMode(pins_.in2, OUTPUT);
    pinMode(pins_.in3, OUTPUT);
    pinMode(pins_.in4, OUTPUT);

    ledcSetup(pwmChannelA_, pwmFreqHz_, pwmResolutionBits_);
    ledcSetup(pwmChannelB_, pwmFreqHz_, pwmResolutionBits_);
    ledcAttachPin(pins_.ena, pwmChannelA_);
    ledcAttachPin(pins_.enb, pwmChannelB_);

    stop();
  }

  void stop() {
    setDir(false, false, false, false);
    setPwm(0, 0);
  }

  void forward(uint8_t speed) {
    setDir(true, false, true, false);
    setPwm(speed, speed);
  }

  void backward(uint8_t speed) {
    setDir(false, true, false, true);
    setPwm(speed, speed);
  }

  void turnLeftInPlace(uint8_t speed) {
    setDir(false, true, true, false);
    setPwm(speed, speed);
  }

  void turnRightInPlace(uint8_t speed) {
    setDir(true, false, false, true);
    setPwm(speed, speed);
  }

 private:
  void setPwm(uint8_t speedA, uint8_t speedB) {
    ledcWrite(pwmChannelA_, speedA);
    ledcWrite(pwmChannelB_, speedB);
  }

  void setDir(bool in1, bool in2, bool in3, bool in4) {
    digitalWrite(pins_.in1, in1 ? HIGH : LOW);
    digitalWrite(pins_.in2, in2 ? HIGH : LOW);
    digitalWrite(pins_.in3, in3 ? HIGH : LOW);
    digitalWrite(pins_.in4, in4 ? HIGH : LOW);
  }

  Pins pins_;
  int pwmChannelA_ = 4;
  int pwmChannelB_ = 5;
  uint32_t pwmFreqHz_ = 1000;
  uint8_t pwmResolutionBits_ = 8;
};

// =========================================================
// KHỐI 9: DRIVER CẢM BIẾN SIÊU ÂM SRF05
// - Phát xung trigger, đo echo và quy đổi sang cm.
// =========================================================
class UltrasonicSRF05 {
 public:
  UltrasonicSRF05(int trigPin, int echoPin) : trigPin_(trigPin), echoPin_(echoPin) {}

  void begin() {
    pinMode(trigPin_, OUTPUT);
    pinMode(echoPin_, INPUT);
    digitalWrite(trigPin_, LOW);
  }

  int readDistanceCm(uint32_t timeoutUs) {
    digitalWrite(trigPin_, LOW);
    delayMicroseconds(2);
    digitalWrite(trigPin_, HIGH);
    delayMicroseconds(10);
    digitalWrite(trigPin_, LOW);

    const uint32_t duration = pulseIn(echoPin_, HIGH, timeoutUs);
    if (duration == 0) return 0;
    return static_cast<int>(duration / 58);
  }

 private:
  int trigPin_;
  int echoPin_;
};

// =========================================================
// KHỐI 10: DRIVER SERVO QUÉT GÓC
// - Điều khiển servo để xoay cảm biến sang trái/phải/trung tâm.
// =========================================================
class ServoScanner {
 public:
  explicit ServoScanner(int pin) : pin_(pin) {}

  void begin() {
    servo_.setPeriodHertz(50);
    servo_.attach(pin_, 500, 2400);
    moveTo(90);
  }

  void moveTo(uint8_t angle) { servo_.write(angle); }

 private:
  int pin_;
  Servo servo_;
};

// =========================================================
// KHỐI 11: DRIVER DHT11
// - Đọc nhiệt độ và độ ẩm, trả về false nếu đọc lỗi.
// =========================================================
class DhtSensor {
 public:
  explicit DhtSensor(int pin) : pin_(pin), dht_(pin_, DHT11) {}

  void begin() { dht_.begin(); }

  bool read(float& outTempC, float& outHumPct) {
    const float hum = dht_.readHumidity();
    const float temp = dht_.readTemperature();
    if (isnan(hum) || isnan(temp)) return false;
    outTempC = temp;
    outHumPct = hum;
    return true;
  }

 private:
  int pin_;
  DHT dht_;
};

// =========================================================
// KHỐI 12: DRIVER LCD I2C
// - Hiển thị nhiệt độ, độ ẩm, khoảng cách, safety index và state.
// =========================================================
class LcdDisplay {
 public:
  LcdDisplay(uint8_t addr, uint8_t cols, uint8_t rows) : lcd_(addr, cols, rows), cols_(cols), rows_(rows) {}

  void begin() {
    lcd_.init();
    lcd_.backlight();
    lcd_.clear();
    lcd_.setCursor(0, 0);
    lcd_.print("4WD Avoid Bot");
    lcd_.setCursor(0, 1);
    lcd_.print("Starting...");
  }

  void showStatus(float tempC, float humPct, int distanceCm, int safetyIndex, const char* state) {
    lcd_.clear();
    lcd_.setCursor(0, 0);
    if (!isnan(tempC) && !isnan(humPct)) {
      lcd_.print("T:");
      lcd_.print(tempC, 0);
      lcd_.print("C H:");
      lcd_.print(humPct, 0);
      lcd_.print("%");
    } else {
      lcd_.print("T/H: --");
    }

    lcd_.setCursor(0, 1);
    lcd_.print("D:");
    lcd_.print(distanceCm);
    lcd_.print(" S:");
    lcd_.print(safetyIndex);
    lcd_.print(" ");
    lcd_.print(state);
  }

 private:
  LiquidCrystal_I2C lcd_;
  uint8_t cols_;
  uint8_t rows_;
};

// =========================================================
// KHỐI 13: ADAFRUIT MQTT GỐC
// - Dùng trực tiếp Adafruit_MQTT_Client thay cho wrapper tự viết.
// - Các feed publish/subscribe được tạo theo chuẩn:
//   AIO_USERNAME/feeds/<feed_name>
// =========================================================
static WiFiClient gAioTcpClient;
static Adafruit_MQTT_Client* gMqtt = nullptr;
static Adafruit_MQTT_Subscribe* gFeedControl = nullptr;
static Adafruit_MQTT_Publish* gFeedTemp = nullptr;
static Adafruit_MQTT_Publish* gFeedHum = nullptr;
static Adafruit_MQTT_Publish* gFeedSafety = nullptr;
static Adafruit_MQTT_Publish* gFeedState = nullptr;

static char gMqttClientId[48] = {0};
static char gTopicControl[96] = {0};
static char gTopicTemp[96] = {0};
static char gTopicHum[96] = {0};
static char gTopicSafety[96] = {0};
static char gTopicState[96] = {0};

static uint32_t gLastWifiBeginMs = 0;
static uint32_t gLastMqttConnectMs = 0;
static uint32_t gLastMqttPingMs = 0;
static uint32_t gLastPublishMs = 0;

// =========================================================
// KHỐI 14: ĐỐI TƯỢNG PHẦN CỨNG/MẠNG TOÀN CỤC
// - Tạo 1 instance cho từng thành phần để các task dùng chung.
// =========================================================
static MotorDriver motor(
    {PIN_MOTOR_ENA, PIN_MOTOR_IN1, PIN_MOTOR_IN2, PIN_MOTOR_IN3, PIN_MOTOR_IN4, PIN_MOTOR_ENB});
static UltrasonicSRF05 sonar(PIN_SONAR_TRIG, PIN_SONAR_ECHO);
static ServoScanner scanner(PIN_SERVO);
static DhtSensor dht(PIN_DHT);
static LcdDisplay lcd(LCD_I2C_ADDR, 16, 2);

// =========================================================
// KHỐI 15: HÀM TIỆN ÍCH NỘI BỘ
// - Tính điểm an toàn, cập nhật state và ràng buộc giá trị.
// =========================================================
void setStateLocked(const char* s) { strlcpy(gShared.state, s, sizeof(gShared.state)); }

int clampInt(int v, int lo, int hi) { return (v < lo) ? lo : (v > hi) ? hi : v; }

int tempScore(float tempC) {
  if (isnan(tempC)) return 0;
  const float diff = fabsf(tempC - 25.0f);
  const int score = 100 - static_cast<int>(diff * 4.0f);
  return clampInt(score, 0, 100);
}

int humScore(float humPct) {
  if (isnan(humPct)) return 0;
  const float diff = fabsf(humPct - 50.0f);
  const int score = 100 - static_cast<int>(diff * 2.0f);
  return clampInt(score, 0, 100);
}

int distScore(int distanceCm) {
  if (distanceCm <= 0) return 0;
  return clampInt(distanceCm, 0, 100);
}

// Tạo client ID và toàn bộ feed theo đúng format của Adafruit IO.
void initMqttTransport() {
  if (gMqtt) return;

  const uint64_t mac = ESP.getEfuseMac();
  snprintf(gMqttClientId, sizeof(gMqttClientId), "esp32-4wd-%08X%08X", static_cast<uint32_t>(mac >> 32),
           static_cast<uint32_t>(mac & 0xFFFFFFFFu));

  snprintf(gTopicControl, sizeof(gTopicControl), "%s/feeds/%s", AIO_USERNAME, FEED_BOT_CONTROL);
  snprintf(gTopicTemp, sizeof(gTopicTemp), "%s/feeds/%s", AIO_USERNAME, FEED_TEMP);
  snprintf(gTopicHum, sizeof(gTopicHum), "%s/feeds/%s", AIO_USERNAME, FEED_HUM);
  snprintf(gTopicSafety, sizeof(gTopicSafety), "%s/feeds/%s", AIO_USERNAME, FEED_SAFETY);
  snprintf(gTopicState, sizeof(gTopicState), "%s/feeds/%s", AIO_USERNAME, FEED_STATE);

  gMqtt = new Adafruit_MQTT_Client(&gAioTcpClient, MQTT_HOST, MQTT_PORT, gMqttClientId, AIO_USERNAME, AIO_KEY);
  gMqtt->setKeepAliveInterval(MQTT_KEEPALIVE_SEC);

  gFeedControl = new Adafruit_MQTT_Subscribe(gMqtt, gTopicControl);
  gFeedTemp = new Adafruit_MQTT_Publish(gMqtt, gTopicTemp);
  gFeedHum = new Adafruit_MQTT_Publish(gMqtt, gTopicHum);
  gFeedSafety = new Adafruit_MQTT_Publish(gMqtt, gTopicSafety);
  gFeedState = new Adafruit_MQTT_Publish(gMqtt, gTopicState);

  gMqtt->subscribe(gFeedControl);
}

// Giữ WiFi ở trạng thái non-blocking: chỉ thử begin lại theo chu kỳ.
void ensureWifiConnected() {
  if (WiFi.status() == WL_CONNECTED) return;

  const uint32_t now = millis();
  if (gLastWifiBeginMs == 0 || (now - gLastWifiBeginMs) >= WIFI_RETRY_MS) {
    WiFi.begin(WIFI_SSID, WIFI_PASS);
    gLastWifiBeginMs = now;
  }
}

// Dùng Adafruit MQTT connect() theo kiểu retry ngắn, không có delay loop dài.
bool ensureMqttConnected() {
  if (!gMqtt) return false;
  if (WiFi.status() != WL_CONNECTED) return false;
  if (gMqtt->connected()) return true;

  const uint32_t now = millis();
  if (gLastMqttConnectMs != 0 && (now - gLastMqttConnectMs) < MQTT_RETRY_MS) {
    return false;
  }

  gLastMqttConnectMs = now;
  const int8_t rc = gMqtt->connect();
  if (rc == 0) {
    gLastMqttPingMs = now;
    return true;
  }

  Serial.print(F("MQTT connect failed: "));
  Serial.println(gMqtt->connectErrorString(rc));
  gMqtt->disconnect();
  return false;
}

// Đọc toàn bộ message đang chờ từ feed điều khiển bằng readSubscription().
void serviceMqttSubscriptions() {
  if (!gMqtt || !gMqtt->connected() || !gFeedControl) return;

  Adafruit_MQTT_Subscribe* subscription = nullptr;
  while ((subscription = gMqtt->readSubscription(0))) {
    if (subscription == gFeedControl) {
      onMqttMessage(gFeedControl->topic, gFeedControl->lastread, gFeedControl->datalen);
    }
  }
}

// Ping định kỳ để giữ session MQTT sống, nếu fail thì để vòng sau reconnect.
void serviceMqttKeepAlive() {
  if (!gMqtt || !gMqtt->connected()) return;

  const uint32_t now = millis();
  if ((now - gLastMqttPingMs) < MQTT_PING_MS) return;

  if (gMqtt->ping()) {
    gLastMqttPingMs = now;
  } else {
    gMqtt->disconnect();
  }
}

// Publish telemetry qua Adafruit_MQTT_Publish theo chu kỳ 5 giây.
void publishTelemetryIfDue() {
  if (!gMqtt || !gMqtt->connected()) return;

  const uint32_t now = millis();
  if ((now - gLastPublishMs) < 5000) return;

  float tempC = NAN;
  float humPct = NAN;
  int distanceCm = 0;
  int safetyIndex = 0;
  char state[24] = {0};

  withSharedLock([&](SharedData& sh) {
    tempC = sh.tempC;
    humPct = sh.humPct;
    distanceCm = sh.distanceCm;
    strlcpy(state, sh.state, sizeof(state));

    const int s = static_cast<int>(floorf(
        0.6f * distScore(distanceCm) + 0.3f * tempScore(tempC) + 0.1f * humScore(humPct)));
    sh.safetyIndex = clampInt(s, 0, 100);
    safetyIndex = sh.safetyIndex;
  });

  if (!isnan(tempC) && gFeedTemp) {
    gFeedTemp->publish(static_cast<double>(tempC), 1);
  }
  if (!isnan(humPct) && gFeedHum) {
    gFeedHum->publish(static_cast<double>(humPct), 1);
  }
  if (gFeedSafety) {
    gFeedSafety->publish(static_cast<int32_t>(safetyIndex));
  }
  if (gFeedState) {
    gFeedState->publish(state);
  }

  gLastPublishMs = now;
}

// =========================================================
// KHỐI 16: XỬ LÝ LỆNH TỪ MQTT
// - Nhận các lệnh mode: M/A
// - Nhận lệnh điều khiển: F/B/L/R/S
// - Nhận thêm mã số: 5/13/8/10
// =========================================================
void onMqttMessage(const char* /*topic*/, const uint8_t* payload, unsigned int length) {
  if (!payload || length == 0) return;
  const uint32_t now = millis();

  int numericCmd = -1;
  {
    char buf[16];
    const unsigned int n = (length >= (sizeof(buf) - 1)) ? (sizeof(buf) - 1) : length;
    memcpy(buf, payload, n);
    buf[n] = '\0';

    char* p = buf;
    while (*p == ' ' || *p == '\t' || *p == '\r' || *p == '\n') ++p;
    if (*p >= '0' && *p <= '9') {
      numericCmd = static_cast<int>(strtol(p, nullptr, 10));
    }
  }

  const char c = static_cast<char>(payload[0]);
  withSharedLock([&](SharedData& sh) {
    switch (c) {
      case 'M':
        sh.mode = Mode::MANUAL;
        sh.command = Command::STOP;
        sh.lastCommandRxMs = now;
        setStateLocked("MANUAL");
        break;
      case 'A':
        sh.mode = Mode::AUTO;
        sh.command = Command::STOP;
        sh.lastCommandRxMs = now;
        setStateLocked("AUTO");
        break;
      case 'F':
        sh.command = Command::FORWARD;
        sh.lastCommandRxMs = now;
        break;
      case 'B':
        sh.command = Command::BACKWARD;
        sh.lastCommandRxMs = now;
        break;
      case 'L':
        sh.command = Command::LEFT;
        sh.lastCommandRxMs = now;
        break;
      case 'R':
        sh.command = Command::RIGHT;
        sh.lastCommandRxMs = now;
        break;
      case 'S':
        sh.command = Command::STOP;
        sh.lastCommandRxMs = now;
        break;
      default:
        switch (numericCmd) {
          case 5:
            sh.command = Command::FORWARD;
            sh.lastCommandRxMs = now;
            break;
          case 13:
            sh.command = Command::BACKWARD;
            sh.lastCommandRxMs = now;
            break;
          case 8:
            sh.command = Command::LEFT;
            sh.lastCommandRxMs = now;
            break;
          case 10:
            sh.command = Command::RIGHT;
            sh.lastCommandRxMs = now;
            break;
          default:
            break;
        }
        break;
    }
  });
}

// =========================================================
// KHỐI 17: TASK MQTT (CORE 0)
// - Dùng Adafruit_MQTT_Client trên task riêng
// - Non-blocking reconnect cho WiFi/MQTT
// - readSubscription() để nhận lệnh
// - feed.publish(...) để đẩy telemetry lên Adafruit IO
// =========================================================
void taskMQTT(void* /*param*/) {
  initMqttTransport();

  for (;;) {
    ensureWifiConnected();

    if (ensureMqttConnected()) {
      serviceMqttSubscriptions();
      publishTelemetryIfDue();
      serviceMqttKeepAlive();
    }

    vTaskDelay(pdMS_TO_TICKS(20));
  }
}

// =========================================================
// KHỐI 18: TASK SENSOR + LCD (CORE 1)
// - Đọc DHT định kỳ
// - Hiển thị thông tin lên LCD
// =========================================================
void taskSensors(void* /*param*/) {
  Wire.begin(PIN_I2C_SDA, PIN_I2C_SCL);

  dht.begin();
  lcd.begin();

  uint32_t lastDhtMs = 0;
  uint32_t lastLcdMs = 0;

  for (;;) {
    const uint32_t now = millis();

    if (now - lastDhtMs >= 2000) {
      float t = NAN;
      float h = NAN;
      if (dht.read(t, h)) {
        withSharedLock([&](SharedData& sh) {
          sh.tempC = t;
          sh.humPct = h;
        });
      }
      lastDhtMs = now;
    }

    if (now - lastLcdMs >= 1000) {
      float t = NAN;
      float h = NAN;
      int d = 0;
      int s = 0;
      char st[24] = {0};

      withSharedLock([&](SharedData& sh) {
        t = sh.tempC;
        h = sh.humPct;
        d = sh.distanceCm;
        s = sh.safetyIndex;
        strlcpy(st, sh.state, sizeof(st));
      });

      lcd.showStatus(t, h, d, s, st);
      lastLcdMs = now;
    }

    vTaskDelay(pdMS_TO_TICKS(50));
  }
}

// =========================================================
// KHỐI 19: ÁP LỆNH MANUAL XUỐNG MOTOR
// - Chuyển Command thành hành động motor thực tế.
// =========================================================
void applyManualCommand(Command cmd) {
  switch (cmd) {
    case Command::STOP:
      motor.stop();
      break;
    case Command::FORWARD:
      motor.forward(SPEED_MANUAL_FWD);
      break;
    case Command::BACKWARD:
      motor.backward(SPEED_REVERSE);
      break;
    case Command::LEFT:
      motor.turnLeftInPlace(SPEED_MANUAL_TURN);
      break;
    case Command::RIGHT:
      motor.turnRightInPlace(SPEED_MANUAL_TURN);
      break;
  }
}

// =========================================================
// KHỐI 20: TASK FSM ĐIỀU KHIỂN XE (CORE 1)
// - MANUAL: chạy theo lệnh MQTT + deadman 1500ms
// - AUTO: chạy stop-and-scan tránh vật cản
// =========================================================
void taskMotorFSM(void* /*param*/) {
  motor.begin();
  sonar.begin();
  scanner.begin();

  for (;;) {
    Mode mode = Mode::AUTO;
    Command cmd = Command::STOP;
    uint32_t lastCmdMs = 0;

    withSharedLock([&](SharedData& sh) {
      mode = sh.mode;
      cmd = sh.command;
      lastCmdMs = sh.lastCommandRxMs;
    });

    // Nhánh MANUAL: ưu tiên lệnh từ người dùng, nếu mất lệnh thì tự dừng.
    if (mode == Mode::MANUAL) {
      const uint32_t now = millis();
      if (lastCmdMs == 0 || (now - lastCmdMs) > DEADMAN_TIMEOUT_MS) {
        motor.stop();
        withSharedLock([&](SharedData& sh) {
          (void)sh;
          setStateLocked("MANUAL_STOP");
        });
      } else {
        applyManualCommand(cmd);
        withSharedLock([&](SharedData& sh) {
          (void)sh;
          switch (cmd) {
            case Command::STOP:
              setStateLocked("MANUAL_STOP");
              break;
            case Command::FORWARD:
              setStateLocked("MANUAL_FWD");
              break;
            case Command::BACKWARD:
              setStateLocked("MANUAL_BACK");
              break;
            case Command::LEFT:
              setStateLocked("MANUAL_LEFT");
              break;
            case Command::RIGHT:
              setStateLocked("MANUAL_RIGHT");
              break;
          }
        });
      }
      vTaskDelay(pdMS_TO_TICKS(30));
      continue;
    }

    // Nhánh AUTO bước 1: đưa servo về giữa và đo khoảng cách phía trước.
    scanner.moveTo(90);
    vTaskDelay(pdMS_TO_TICKS(60));
    const int front = sonar.readDistanceCm(SONAR_PULSE_TIMEOUT_US);

    withSharedLock([&](SharedData& sh) {
      sh.distanceCm = front;
      setStateLocked("AUTO_SCAN");
    });

    // Nhánh AUTO bước 2: nếu đủ thoáng thì đi thẳng.
    if (front > AUTO_ALLOW_DISTANCE_CM) {
      motor.forward(SPEED_AUTO_FWD);
      withSharedLock([&](SharedData& sh) {
        (void)sh;
        setStateLocked("AUTO_FWD");
      });
      vTaskDelay(pdMS_TO_TICKS(80));
      continue;
    }

    // Nhánh AUTO bước 3: gặp vật cản -> dừng -> lùi -> dừng.
    motor.stop();
    withSharedLock([&](SharedData& sh) {
      (void)sh;
      setStateLocked("AUTO_STOP");
    });
    vTaskDelay(pdMS_TO_TICKS(AUTO_STOP_MS));

    motor.backward(SPEED_REVERSE);
    withSharedLock([&](SharedData& sh) {
      (void)sh;
      setStateLocked("AUTO_BACK");
    });
    vTaskDelay(pdMS_TO_TICKS(AUTO_BACK_MS));

    motor.stop();
    withSharedLock([&](SharedData& sh) {
      (void)sh;
      setStateLocked("AUTO_STOP");
    });
    vTaskDelay(pdMS_TO_TICKS(AUTO_STOP_MS));

    // Nhánh AUTO bước 4: quét trái/phải để tìm hướng thông hơn.
    scanner.moveTo(180);
    vTaskDelay(pdMS_TO_TICKS(AUTO_SCAN_SETTLE_MS));
    const int left = sonar.readDistanceCm(SONAR_PULSE_TIMEOUT_US);

    scanner.moveTo(0);
    vTaskDelay(pdMS_TO_TICKS(AUTO_SCAN_SETTLE_MS));
    const int right = sonar.readDistanceCm(SONAR_PULSE_TIMEOUT_US);

    scanner.moveTo(90);
    vTaskDelay(pdMS_TO_TICKS(AUTO_CENTER_SETTLE_MS));

    // Nhánh AUTO bước 5: rẽ theo phía có khoảng cách lớn hơn.
    if (left >= right) {
      motor.turnLeftInPlace(SPEED_AUTO_TURN);
      withSharedLock([&](SharedData& sh) {
        (void)sh;
        setStateLocked("AUTO_LEFT");
      });
      vTaskDelay(pdMS_TO_TICKS(AUTO_TURN_MS));
    } else {
      motor.turnRightInPlace(SPEED_AUTO_TURN);
      withSharedLock([&](SharedData& sh) {
        (void)sh;
        setStateLocked("AUTO_RIGHT");
      });
      vTaskDelay(pdMS_TO_TICKS(AUTO_TURN_MS));
    }

    motor.stop();
    withSharedLock([&](SharedData& sh) {
      (void)sh;
      setStateLocked("AUTO_STOP");
    });
    vTaskDelay(pdMS_TO_TICKS(AUTO_STOP_MS));
  }
}

// =========================================================
// KHỐI 21: TẠO CÁC TASK FREE RTOS
// - Core 0: MQTT
// - Core 1: Sensor + Motor FSM
// =========================================================
void startRtosTasks() {
  if (!gSharedMutex) {
    gSharedMutex = xSemaphoreCreateMutex();
  }
  withSharedLock([&](SharedData& sh) { (void)sh; });

  xTaskCreatePinnedToCore(taskMQTT, "taskMQTT", 6144, nullptr, 2, nullptr, 0);
  xTaskCreatePinnedToCore(taskSensors, "taskSensors", 4096, nullptr, 1, nullptr, 1);
  xTaskCreatePinnedToCore(taskMotorFSM, "taskMotorFSM", 4096, nullptr, 2, nullptr, 1);
}

// =========================================================
// KHỐI 22: SETUP
// - Khởi động Serial
// - Tạo mutex
// - Đặt giá trị mặc định
// - Tạo các task FreeRTOS
// =========================================================
void setup() {
  Serial.begin(115200);
  vTaskDelay(pdMS_TO_TICKS(200));

  gSharedMutex = xSemaphoreCreateMutex();
  sharedInitDefaults();

  startRtosTasks();
}

// =========================================================
// KHỐI 23: LOOP RỖNG
// - Toàn bộ công việc đã được tách sang các task FreeRTOS.
// =========================================================
void loop() {
  vTaskDelay(pdMS_TO_TICKS(1000));
}
