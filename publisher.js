const amqp = require('amqplib/callback_api');

const EXCHANGE_NAME = 'notifications';
const INTERVAL_MS = 3000;
const SENSOR_ID = 's01';
const HOST = 'amqp://localhost';

amqp.connect(HOST, (error0, connection) => {
    if (error0) {
        throw error0;
    }
    connection.createChannel((error1, channel) => {
        if (error1) {
            throw error1;
        }
        
        // Create a fanout exchange
        channel.assertExchange(EXCHANGE_NAME, 'fanout', { durable: false });

        console.log('Publisher started. Sending data every 3 seconds...');

        const sendMessage = () => {
            // Generate random temperature and ISO timestamp
            const temperature = (Math.random() * 5 + 35).toFixed(1); 
            const timestamp = new Date().toISOString();

            const msg = {
                sensor_id: SENSOR_ID,
                temperature: parseFloat(temperature),
                timestamp: timestamp
            };

            const buffer = Buffer.from(JSON.stringify(msg));

            // Publish to the exchange
            channel.publish(EXCHANGE_NAME, '', buffer);

            console.log(` [x] Sent: ${JSON.stringify(msg)}`);
        };

        // Send data periodically (1 message per 3 seconds)
        setInterval(sendMessage, INTERVAL_MS);
    });
});