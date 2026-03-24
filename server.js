require('dotenv').config();
const mqtt = require('mqtt');
const { InfluxDB, Point } = require('@influxdata/influxdb-client');
const TelegramBot = require('node-telegram-bot-api');

//  --- 1. TELEGRAM BOT CONFIGURATIONS ---
const TELEGRAM_TOKEN = process.env.TELEGRAM_TOKEN; 
const TARGET_CHAT_ID = process.env.TARGET_CHAT_ID; 

const bot = new TelegramBot(TELEGRAM_TOKEN, { polling: false });

//  --- 2. INFLUXDB CONFIGURATIONS ---
const token = process.env.INFLUX_TOKEN;
const org = process.env.INFLUX_ORG;
const bucket = process.env.INFLUX_BUCKET;
const url = process.env.INFLUX_URL;

const influxDB = new InfluxDB({ url, token });
const writeApi = influxDB.getWriteApi(org, bucket);

//  --- 3. CLOUD MQTT CONFIGURATIONS ---
const cloudBrokerUrl = process.env.MQTT_BROKER_URL;
const mqttOptions = {
    username: process.env.MQTT_USERNAME,
    password: process.env.MQTT_PASSWORD,
    clientId: 'NodeServer_' + Math.random().toString(16).substring(2, 8) 
};

const topic = 'seismic_network/+/status';   

const mqttClient = mqtt.connect(cloudBrokerUrl, mqttOptions);

mqttClient.on('connect', () => {
    console.log('✅ Connected to HiveMQ Cloud (MQTT) server!');
    mqttClient.subscribe(topic, (err) => {
        if(!err) {
            console.log(`📡 Listening to topic: ${topic}`);
            bot.sendMessage(TARGET_CHAT_ID, "🟢 *Node Server Online!* Monitoring seismic network...", {parse_mode: 'Markdown'});
        } else {
            console.error('❌ MQTT Subscription Error:', err);
        }
    });
});

//  --- 4. MESSAGE CAPTURE & PROCESSING ---
mqttClient.on('message', (topic, message) => {
    const rawpayload = message.toString().trim();
    console.log(`\n--- New MESSAGE RECEIVED ---`);
    console.log(`Topic   : ${topic}`);
    console.log(`Payload : ${rawpayload}`);

    const parts = topic.split('/');
    const stationName = parts[1] || 'Unknown_station';

    let statusMessage = rawpayload;
    let latitude = 0.0;
    let longitude = 0.0;
    let intensity = 0.0;

    if(rawpayload.includes('|')) {
        const payloadParts = rawpayload.split('|');
        statusMessage = payloadParts[0].trim();

        if(payloadParts.length > 1) {
            const coords = payloadParts[1].split(',');
            if(coords.length === 2) {
                latitude = parseFloat(coords[0]);
                longitude = parseFloat(coords[1]);
            }
        }

        if(payloadParts.length > 2) {
            intensity = parseFloat(payloadParts[2]);
        }
    }

    let statusCode = 0; 
    if (statusMessage === 'EARTHQUAKE_ALARM') statusCode = 1; 
    else if (statusMessage === 'HEARTBEAT') statusCode = 2;   
    else if (statusMessage === 'SYSTEM_ONLINE') statusCode = 3;
    else if (statusMessage === 'DEVICE_DISPLACED') statusCode = 4;

    //  --- TELEGRAM ALERT LOGIC ---
    if (statusMessage === 'EARTHQUAKE_ALARM' || statusMessage === 'DEVICE_DISPLACED' || statusMessage === 'SYSTEM_ONLINE') {
        
        let alertMessage = "";
        
        if (statusMessage === 'EARTHQUAKE_ALARM') {
            alertMessage = `🚨 <b>URGENT: EARTHQUAKE DETECTED!</b> 🚨\n\n`;
            alertMessage += `📡 <b>Station:</b> ${stationName}\n`;
            alertMessage += `📈 <b>Intensity Ratio:</b> ${intensity}\n`;
            alertMessage += `⚠️ <b>Take Cover Immediately!</b>`;
        } else if (statusMessage === 'DEVICE_DISPLACED') {
            alertMessage = `❌ <b>CRITICAL: STATION COMPROMISED!</b> ❌\n\n`;
            alertMessage += `📡 <b>Station:</b> ${stationName}\n`;
            alertMessage += `⚠️ <b>Device has fallen or displaced from its calibration point!</b> Needs physical inspection.`;
        } else if (statusMessage === 'SYSTEM_ONLINE') {
            alertMessage = `✅ <b>STATION ONLINE & ARMED</b> ✅\n\n`;
            alertMessage += `📡 <b>Station:</b> ${stationName}\n`;
            alertMessage += `🌍 <b>Status:</b> Connected to Cloud. Calibrated and monitoring.\n`;
            
            if (latitude === 0.0 && longitude === 0.0) {
                alertMessage += `\n⏳ <i>Waiting for GPS satellite fix... (Location pin will not be sent until satellites are locked).</i>`;
            }
        }

        bot.sendMessage(TARGET_CHAT_ID, alertMessage, {parse_mode: 'HTML'})
            .then(() => {
                if (latitude !== 0.0 && longitude !== 0.0) {
                    bot.sendLocation(TARGET_CHAT_ID, latitude, longitude);
                }
            })
            .catch(err => {
                console.error("❌ Telegram API Error:", err.response ? err.response.body : err);
            });
    }

    //  --- INFLUXDB SAVE LOGIC ---
    const point = new Point('seismic_status')
        .tag('station', stationName)            
        .stringField('raw_message', statusMessage)    
        .intField('status_code', statusCode)   
        .floatField('latitude', latitude)
        .floatField('longitude', longitude)
        .floatField('intensity', intensity); 
    
    writeApi.writePoint(point);
    writeApi.flush()
        .then(() => {
            console.log(`💾 Saved to InfluxDB -> Station: [${stationName}] | Status: ${statusMessage}`);
        })
        .catch(err => {
            console.log('❌ InfluxDB Write Error:', err);
        });
});

process.on('SIGINT', () => {
    console.log('\nShutting down all the connections...');
    writeApi.close().then(() => {
        console.log('InfluxDB connection terminated.');
        process.exit(0);
    });
});

process.on('unhandledRejection', (reason, promise) => {
    console.log('\n⚠️ [Network Warning] Background connection dropped.');
    console.log('Reason:', reason.message || reason);
});