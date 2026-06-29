#include <Wire.h>
#include <Adafruit_GFX.h>
#include <Adafruit_SSD1306.h>
#include <DHT.h>
#include <WiFi.h>
#include <HTTPClient.h>
#include <WiFiClientSecure.h> // 

// --- Configuración Pantalla ---
#define SCREEN_WIDTH 128
#define SCREEN_HEIGHT 64
Adafruit_SSD1306 display(SCREEN_WIDTH, SCREEN_HEIGHT, &Wire, -1);

// --- Configuración Pines ---
#define DHTPIN 4       
#define LDRPIN 5       
#define DHTTYPE DHT11
DHT dht(DHTPIN, DHTTYPE);

// --- Datos de Conexión ---
const char* ssid = "";
const char* password = "";
const char* serverName = "";

String idDevice;
int idEvento = 0;

void setup() {
  Serial.begin(115200);
  dht.begin();
  pinMode(LDRPIN, INPUT);
  idDevice = WiFi.macAddress();

  if(!display.begin(SSD1306_SWITCHCAPVCC, 0x3C)) {
    for(;;);
  }

  display.clearDisplay();
  display.setTextColor(SSD1306_WHITE);
  display.setTextSize(1);
  display.setCursor(0, 10);
  display.println("SISTEMA ACTIVO");
  display.display();

  WiFi.begin(ssid, password);
  while (WiFi.status() != WL_CONNECTED) {
    delay(500);
    Serial.print(".");
  }
}

void loop() {
  unsigned long t_inicio_proceso = millis();
  
  float h = dht.readHumidity();
  float t = dht.readTemperature();
  if (isnan(h)) h = 0.0;
  if (isnan(t)) t = 0.0;

  int valorLuz = digitalRead(LDRPIN); 
  String luzEstado = (valorLuz == 0) ? "Luz" : "Oscuro";
  
  idEvento++;
  unsigned long uptime = millis() / 1000;

  // Actualizar OLED
  display.clearDisplay();
  display.setCursor(0, 0);
  display.setTextSize(1);
  display.print("ID: "); display.println(idDevice.substring(12));
  display.drawLine(0, 9, 128, 9, SSD1306_WHITE);
  display.setCursor(0, 15);
  display.print("Temp: "); display.setTextSize(2); display.print(t, 1); display.println(" C");
  display.setTextSize(1);
  display.setCursor(0, 35);
  display.print("Hum:  "); display.setTextSize(2); display.print(h, 0); display.println(" %");
  display.setTextSize(1);
  display.setCursor(0, 56);
  display.print("Ev:"); display.print(idEvento);
  display.print(" | "); display.print(luzEstado);
  display.display();

  // ENVÍO HTTP CORREGIDO
  if (WiFi.status() == WL_CONNECTED) {
    unsigned long latency = millis() - t_inicio_proceso;
    
    // Creamos un cliente seguro y le decimos que no verifique el certificado
    WiFiClientSecure *client = new WiFiClientSecure;
    if(client) {
      client->setInsecure(); // Esta es la forma correcta para el objeto WiFiClientSecure
      
      HTTPClient http;
      
      String url = String(serverName);
      url += "?idEvento=" + String(idEvento);
      url += "&idDevice=" + idDevice;
      url += "&temp=" + String(t, 1);
      url += "&hum=" + String(h, 1);
      url += "&luz=" + luzEstado;
      url += "&voltaje=3.3";
      url += "&uptime=" + String(uptime);
      url += "&tConex=" + String(latency);
      url.replace(" ", "%20");

      if (http.begin(*client, url)) { // Pasamos el cliente seguro aquí
        http.setFollowRedirects(HTTPC_STRICT_FOLLOW_REDIRECTS);
        int httpCode = http.GET();
        
        Serial.print("Evento #"); Serial.print(idEvento);
        Serial.print(" - Status: "); Serial.println(httpCode);
        
        display.setCursor(105, 0);
        display.print(httpCode);
        display.display();
        
        http.end();
      }
      delete client; // Liberamos memoria
    }
  }

  while (millis() - t_inicio_proceso < 10000) {
    delay(100);
  }
}