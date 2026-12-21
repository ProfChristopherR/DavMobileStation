#include <Wire.h>
#include <math.h>

// =============================================================================
// TEST BRUJULA — MPU-9250 / MPU-92.65 (sin librerias externas)
// Pines: SDA = GPIO 16 | SCL = GPIO 17 | VCC = 5V (placa con regulador 4B2K)
//        AD0 = GND (0x68) | NCS = 3.3V (modo I2C)
//
// 1) Reset completo del MPU + secuencia de bypass igual a hideakitai/SparkFun.
// 2) Busca el AK8963 por Bypass (100 kHz y 400 kHz) y por I2C Master interno.
// 3) Si no hay AK8963, busca un magnetometro externo QMC5883L (0x0D) o
//    HMC5883L (0x1E) en el mismo bus, por si se agrega despues.
// 4) Brujula con compensacion de inclinacion + calibracion por Serial ('c').
// =============================================================================

#define MPU_SDA   16
#define MPU_SCL   17
#define MPU_ADDR  0x68
#define AK_ADDR   0x0C
#define QMC_ADDR  0x0D
#define HMC_ADDR  0x1E

float DECLINACION = 0.0;   // Declinacion magnetica local (grados). Chile central ~ -1 a -3

enum TipoMag { MAG_NINGUNO, MAG_AK8963_BYPASS, MAG_AK8963_MASTER, MAG_QMC5883L, MAG_HMC5883L };
TipoMag tipoMag = MAG_NINGUNO;

float asaX = 1, asaY = 1, asaZ = 1;            // Ajuste de sensibilidad de fabrica (AK8963)
float offX = 0, offY = 0, offZ = 0;            // Hard-iron (calibracion)
float escX = 1, escY = 1, escZ = 1;            // Soft-iron simple (calibracion)

// ---------------- Utilidades I2C (siempre con STOP: en ESP32 el
// endTransmission(false) no transmite y da falsos positivos) ----------------
bool existe(uint8_t addr) {
  Wire.beginTransmission(addr);
  return Wire.endTransmission(true) == 0;
}

void escribir(uint8_t addr, uint8_t reg, uint8_t val) {
  Wire.beginTransmission(addr);
  Wire.write(reg);
  Wire.write(val);
  Wire.endTransmission(true);
}

uint8_t leer(uint8_t addr, uint8_t reg) {
  Wire.beginTransmission(addr);
  Wire.write(reg);
  if (Wire.endTransmission(true) != 0) return 0xFF;
  if (Wire.requestFrom(addr, (uint8_t)1) != 1) return 0xFF;
  return Wire.read();
}

bool leerBloque(uint8_t addr, uint8_t reg, uint8_t* buf, uint8_t n) {
  Wire.beginTransmission(addr);
  Wire.write(reg);
  if (Wire.endTransmission(true) != 0) return false;
  if (Wire.requestFrom(addr, n) != n) return false;
  for (uint8_t i = 0; i < n; i++) buf[i] = Wire.read();
  return true;
}

void escanear(const char* titulo) {
  Serial.printf("[%s] I2C: ", titulo);
  int n = 0;
  for (uint8_t a = 1; a < 127; a++) if (existe(a)) { Serial.printf("0x%02X ", a); n++; }
  if (n == 0) Serial.print("NINGUNO");
  Serial.println();
}

// ---------------- MPU: reset + configuracion estilo hideakitai ----------------
void iniciarMPU() {
  escribir(MPU_ADDR, 0x6B, 0x80);  // PWR_MGMT_1: reset completo
  delay(100);
  escribir(MPU_ADDR, 0x6B, 0x01);  // Reloj PLL
  delay(50);
  escribir(MPU_ADDR, 0x6C, 0x00);  // PWR_MGMT_2: todos los ejes activos
  escribir(MPU_ADDR, 0x1A, 0x03);  // CONFIG: DLPF 41 Hz
  escribir(MPU_ADDR, 0x1C, 0x00);  // ACCEL_CONFIG: +-2g
  delay(10);
}

void activarBypass() {
  escribir(MPU_ADDR, 0x6A, 0x00);  // USER_CTRL: I2C Master OFF
  delay(10);
  escribir(MPU_ADDR, 0x37, 0x22);  // INT_PIN_CFG: LATCH_INT_EN + BYPASS_EN
  escribir(MPU_ADDR, 0x38, 0x01);  // INT_ENABLE
  delay(20);
}

// ---------------- AK8963 ----------------
bool iniciarAK8963Bypass() {
  if (leer(AK_ADDR, 0x00) != 0x48) return false;
  escribir(AK_ADDR, 0x0A, 0x00); delay(10);           // Power down
  escribir(AK_ADDR, 0x0A, 0x0F); delay(10);           // Fuse ROM
  uint8_t asa[3];
  if (leerBloque(AK_ADDR, 0x10, asa, 3)) {
    asaX = (asa[0] - 128) / 256.0 + 1.0;
    asaY = (asa[1] - 128) / 256.0 + 1.0;
    asaZ = (asa[2] - 128) / 256.0 + 1.0;
  }
  escribir(AK_ADDR, 0x0A, 0x00); delay(10);
  escribir(AK_ADDR, 0x0A, 0x16); delay(10);           // Continuo 100 Hz, 16 bits
  return true;
}

bool probarAK8963Master() {
  // El MPU lee al AK8963 por su bus auxiliar y lo copia en EXT_SENS_DATA
  escribir(MPU_ADDR, 0x37, 0x00);                     // Bypass OFF
  escribir(MPU_ADDR, 0x6A, 0x20);                     // I2C_MST_EN
  escribir(MPU_ADDR, 0x24, 0x0D);                     // 400 kHz
  delay(10);
  escribir(MPU_ADDR, 0x25, 0x80 | AK_ADDR);           // SLV0 lectura
  escribir(MPU_ADDR, 0x26, 0x00);                     // Reg WIA
  escribir(MPU_ADDR, 0x27, 0x81);                     // Enable, 1 byte
  delay(100);
  uint8_t wia = leer(MPU_ADDR, 0x49);
  Serial.printf("  I2C Master interno: WIA = 0x%02X\n", wia);
  if (wia != 0x48) {
    escribir(MPU_ADDR, 0x27, 0x00);
    escribir(MPU_ADDR, 0x6A, 0x00);
    return false;
  }
  // Poner el AK8963 en modo continuo 16 bits via SLV0 (escritura)
  escribir(MPU_ADDR, 0x25, AK_ADDR);                  // SLV0 escritura
  escribir(MPU_ADDR, 0x26, 0x0A);                     // CNTL1
  escribir(MPU_ADDR, 0x63, 0x16);                     // I2C_SLV0_DO
  escribir(MPU_ADDR, 0x27, 0x81);
  delay(50);
  // Dejar SLV0 leyendo 7 bytes desde HXL (0x03) continuamente
  escribir(MPU_ADDR, 0x25, 0x80 | AK_ADDR);
  escribir(MPU_ADDR, 0x26, 0x03);
  escribir(MPU_ADDR, 0x27, 0x87);
  delay(50);
  return true;
}

// ---------------- Magnetometros externos ----------------
bool iniciarQMC() {
  if (!existe(QMC_ADDR)) return false;
  escribir(QMC_ADDR, 0x0B, 0x01);   // SET/RESET period
  escribir(QMC_ADDR, 0x09, 0x1D);   // Continuo, 200 Hz, 8 G, OSR 512
  return true;
}

bool iniciarHMC() {
  if (!existe(HMC_ADDR)) return false;
  escribir(HMC_ADDR, 0x00, 0x70);   // 8 muestras, 15 Hz
  escribir(HMC_ADDR, 0x01, 0x20);   // Ganancia 1.3 Ga
  escribir(HMC_ADDR, 0x02, 0x00);   // Continuo
  return true;
}

// Devuelve el campo magnetico en ejes del ACELEROMETRO (X, Y, Z)
bool leerMag(float& mx, float& my, float& mz) {
  uint8_t b[7];
  int16_t x, y, z;
  switch (tipoMag) {
    case MAG_AK8963_BYPASS:
      if (!(leer(AK_ADDR, 0x02) & 0x01)) return false;          // DRDY
      if (!leerBloque(AK_ADDR, 0x03, b, 7)) return false;
      if (b[6] & 0x08) return false;                             // Overflow
      x = (int16_t)(b[1] << 8 | b[0]); y = (int16_t)(b[3] << 8 | b[2]); z = (int16_t)(b[5] << 8 | b[4]);
      // AK8963 -> ejes MPU: X_mpu = Y_ak, Y_mpu = X_ak, Z_mpu = -Z_ak
      mx = y * asaY; my = x * asaX; mz = -z * asaZ;
      return true;
    case MAG_AK8963_MASTER:
      if (!leerBloque(MPU_ADDR, 0x49, b, 7)) return false;
      if (b[6] & 0x08) return false;
      x = (int16_t)(b[1] << 8 | b[0]); y = (int16_t)(b[3] << 8 | b[2]); z = (int16_t)(b[5] << 8 | b[4]);
      mx = y; my = x; mz = -z;
      return true;
    case MAG_QMC5883L:
      if (!leerBloque(QMC_ADDR, 0x00, b, 6)) return false;
      x = (int16_t)(b[1] << 8 | b[0]); y = (int16_t)(b[3] << 8 | b[2]); z = (int16_t)(b[5] << 8 | b[4]);
      mx = x; my = y; mz = z;   // Ajustar si el modulo se monta rotado
      return true;
    case MAG_HMC5883L:
      if (!leerBloque(HMC_ADDR, 0x03, b, 6)) return false;      // Orden X, Z, Y (MSB primero)
      x = (int16_t)(b[0] << 8 | b[1]); z = (int16_t)(b[2] << 8 | b[3]); y = (int16_t)(b[4] << 8 | b[5]);
      mx = x; my = y; mz = z;
      return true;
    default:
      return false;
  }
}

bool leerAcel(float& ax, float& ay, float& az) {
  uint8_t b[6];
  if (!leerBloque(MPU_ADDR, 0x3B, b, 6)) return false;
  ax = (int16_t)(b[0] << 8 | b[1]);
  ay = (int16_t)(b[2] << 8 | b[3]);
  az = (int16_t)(b[4] << 8 | b[5]);
  return true;
}

// ---------------- Calibracion: girar el sensor en todas direcciones 20 s ----------------
void calibrar() {
  Serial.println("\n[CAL] Gira el sensor lentamente en TODAS las direcciones (20 s)...");
  float mnX = 1e9, mnY = 1e9, mnZ = 1e9, mxX = -1e9, mxY = -1e9, mxZ = -1e9;
  unsigned long t0 = millis();
  while (millis() - t0 < 20000) {
    float x, y, z;
    if (leerMag(x, y, z)) {
      mnX = min(mnX, x); mxX = max(mxX, x);
      mnY = min(mnY, y); mxY = max(mxY, y);
      mnZ = min(mnZ, z); mxZ = max(mxZ, z);
    }
    delay(20);
  }
  offX = (mxX + mnX) / 2; offY = (mxY + mnY) / 2; offZ = (mxZ + mnZ) / 2;
  float rX = (mxX - mnX) / 2, rY = (mxY - mnY) / 2, rZ = (mxZ - mnZ) / 2;
  float rProm = (rX + rY + rZ) / 3;
  escX = rX > 0 ? rProm / rX : 1; escY = rY > 0 ? rProm / rY : 1; escZ = rZ > 0 ? rProm / rZ : 1;
  Serial.printf("[CAL] Offsets: X=%.1f Y=%.1f Z=%.1f | Escalas: X=%.3f Y=%.3f Z=%.3f\n",
                offX, offY, offZ, escX, escY, escZ);
  Serial.println("[CAL] Copia estos valores para dejarlos fijos en dav_mobile_v5.\n");
}

const char* cardinal(float g) {
  const char* n[] = {"N", "NE", "E", "SE", "S", "SO", "O", "NO"};
  return n[(int)((g + 22.5) / 45.0) % 8];
}

void setup() {
  Serial.begin(115200);
  delay(600);
  Serial.println("\n=== TEST BRUJULA MPU-9250 / MPU-92.65 (SDA 16 / SCL 17) ===");

  Wire.begin(MPU_SDA, MPU_SCL);
  Wire.setClock(100000);
  escanear("INICIO");

  uint8_t who = leer(MPU_ADDR, 0x75);
  Serial.printf("WHO_AM_I = 0x%02X -> %s\n", who,
                who == 0x71 ? "MPU-9250 (con magnetometro)" :
                who == 0x73 ? "MPU-9255 (con magnetometro)" :
                who == 0x70 ? "MPU-6500 (normalmente SIN magnetometro)" : "desconocido");

  iniciarMPU();
  activarBypass();

  // Intento 1: Bypass a 100 kHz
  escanear("BYPASS 100k");
  if (iniciarAK8963Bypass()) tipoMag = MAG_AK8963_BYPASS;

  // Intento 2: Bypass a 400 kHz
  if (tipoMag == MAG_NINGUNO) {
    Wire.setClock(400000);
    escanear("BYPASS 400k");
    if (iniciarAK8963Bypass()) tipoMag = MAG_AK8963_BYPASS;
    Wire.setClock(100000);
  }

  // Intento 3: I2C Master interno del MPU
  if (tipoMag == MAG_NINGUNO && probarAK8963Master()) tipoMag = MAG_AK8963_MASTER;

  // Intento 4: magnetometro externo en el mismo bus
  if (tipoMag == MAG_NINGUNO) {
    activarBypass();
    if (iniciarQMC())      tipoMag = MAG_QMC5883L;
    else if (iniciarHMC()) tipoMag = MAG_HMC5883L;
  }

  switch (tipoMag) {
    case MAG_AK8963_BYPASS: Serial.printf(">> AK8963 OK por Bypass. ASA: %.3f %.3f %.3f\n", asaX, asaY, asaZ); break;
    case MAG_AK8963_MASTER: Serial.println(">> AK8963 OK por I2C Master interno."); break;
    case MAG_QMC5883L:      Serial.println(">> Magnetometro externo QMC5883L OK (0x0D)."); break;
    case MAG_HMC5883L:      Serial.println(">> Magnetometro externo HMC5883L OK (0x1E)."); break;
    default:
      Serial.println(">> NO hay magnetometro: el chip no trae AK8963 (MPU-6500 remarcado).");
      Serial.println(">> Solucion: conectar un QMC5883L/HMC5883L a SDA 16 / SCL 17 y reiniciar.");
  }
  if (tipoMag != MAG_NINGUNO) Serial.println("Envia 'c' por el Monitor Serial para calibrar.\n");
}

void loop() {
  if (Serial.available()) {
    char c = Serial.read();
    if ((c == 'c' || c == 'C') && tipoMag != MAG_NINGUNO) calibrar();
  }

  float ax, ay, az;
  if (!leerAcel(ax, ay, az)) { Serial.println("Error leyendo acelerometro"); delay(500); return; }

  float roll  = atan2(ay, az);
  float pitch = atan2(-ax, sqrt(ay * ay + az * az));

  float mx, my, mz;
  if (tipoMag != MAG_NINGUNO && leerMag(mx, my, mz)) {
    mx = (mx - offX) * escX;
    my = (my - offY) * escY;
    mz = (mz - offZ) * escZ;

    // Compensacion de inclinacion
    float xh = mx * cos(pitch) + my * sin(roll) * sin(pitch) + mz * cos(roll) * sin(pitch);
    float yh = my * cos(roll) - mz * sin(roll);
    float rumbo = atan2(-yh, xh) * 180.0 / PI + DECLINACION;
    if (rumbo < 0) rumbo += 360.0;
    if (rumbo >= 360.0) rumbo -= 360.0;

    Serial.printf("Rumbo: %5.1f deg %-2s | Pitch: %5.1f | Roll: %5.1f | Mag(%.0f, %.0f, %.0f)\n",
                  rumbo, cardinal(rumbo), pitch * 180 / PI, roll * 180 / PI, mx, my, mz);
  } else {
    Serial.printf("Rumbo: ---  | Pitch: %5.1f | Roll: %5.1f\n", pitch * 180 / PI, roll * 180 / PI);
  }
  delay(250);
}
