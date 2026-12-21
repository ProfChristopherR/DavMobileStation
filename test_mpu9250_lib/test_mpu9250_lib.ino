#include <Wire.h>
#include "MPU9250.h"   // Libreria "MPU9250" de hideakitai (Gestor de Librerias de Arduino)

// Prueba con libreria hideakitai/MPU9250
// Pines: SDA = GPIO 16 | SCL = GPIO 17 | VCC = 5V | AD0 = GND | NCS = 3.3V

#define MPU_SDA  16
#define MPU_SCL  17

MPU9250 mpu;

void setup() {
  Serial.begin(115200);
  delay(600);
  Serial.println("\n=== TEST LIBRERIA hideakitai/MPU9250 (SDA 16 / SCL 17) ===");

  Wire.begin(MPU_SDA, MPU_SCL);
  Wire.setClock(400000);
  delay(200);

  mpu.verbose(true);   // Muestra los mensajes internos de la libreria
  MPU9250Setting cfg;  // Configuracion por defecto (igual al ejemplo oficial)

  bool ok = mpu.setup(0x68, cfg, Wire);

  Serial.printf("isConnectedMPU9250 : %s\n", mpu.isConnectedMPU9250() ? "SI" : "NO");
  Serial.printf("isConnectedAK8963  : %s\n", mpu.isConnectedAK8963()  ? "SI" : "NO");
  Serial.printf("setup()            : %s\n", ok ? "OK" : "FALLO");

  if (!ok) {
    Serial.println(">> La libreria tampoco encontro el magnetometro AK8963.");
    Serial.println(">> Confirmado: el chip es un MPU-6500 sin brujula.");
    while (true) delay(1000);
  }

  Serial.println(">> Magnetometro OK. Calibrando acelerometro/giroscopio (deja el sensor quieto 5 s)...");
  delay(2000);
  mpu.calibrateAccelGyro();
  Serial.println(">> Ahora gira el sensor en forma de 8 durante ~15 s para calibrar la brujula...");
  delay(2000);
  mpu.calibrateMag();
  Serial.println(">> Calibracion lista.\n");
}

void loop() {
  if (mpu.update()) {
    static unsigned long t = 0;
    if (millis() - t > 250) {
      t = millis();
      float yaw = mpu.getYaw();
      if (yaw < 0) yaw += 360.0;
      Serial.printf("Rumbo(Yaw): %6.1f | Pitch: %6.1f | Roll: %6.1f | Mag: %.1f %.1f %.1f\n",
                    yaw, mpu.getPitch(), mpu.getRoll(),
                    mpu.getMagX(), mpu.getMagY(), mpu.getMagZ());
    }
  }
}
